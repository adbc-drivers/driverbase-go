// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlwrapper

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExecuteSchemaAdditionalExecParams(t *testing.T) {
	ctx := context.Background()
	d := &fakeDriver{}
	stmt := newFakeStatement(t, d)

	require.NoError(t, stmt.SetSqlQuery(ctx, "SELECT 1"))
	schema, err := stmt.(adbc.StatementExecuteSchema).ExecuteSchema(ctx)
	require.NoError(t, err)
	assert.Equal(t, arrow.PrimitiveTypes.Int64, schema.Field(0).Type)

	calls := d.Calls()
	require.Len(t, calls, 1)
	assert.Equal(t, "SELECT * FROM (SELECT 1) AS subquery LIMIT 0", calls[0].query)
	require.Len(t, calls[0].args, 1)
	assert.Equal(t, "param", calls[0].args[0].Name)
	assert.Equal(t, "value", calls[0].args[0].Value)
}

type testContextKey struct{}

func TestExecuteQueryContextValues(t *testing.T) {
	d := &fakeDriver{}
	stmt := newFakeStatement(t, d)

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), testContextKey{}, "value"))
	require.NoError(t, stmt.SetSqlQuery(ctx, "SELECT 1"))
	reader, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()
	cancel()
	calls := d.Calls()
	require.Len(t, calls, 1)
	// The query sees the values of the caller's context, but not its
	// cancellation.
	assert.Equal(t, "value", calls[0].ctx.Value(testContextKey{}))
	assert.NoError(t, calls[0].ctx.Err())
	var values []int64
	for reader.Next() {
		values = append(values, reader.RecordBatch().Column(0).(*array.Int64).Int64Values()...)
	}
	require.NoError(t, reader.Err())
	assert.Equal(t, []int64{1}, values)
}

func TestDefaultStatementCancel(t *testing.T) {
	stmt := newFakeStatement(t, &fakeDriver{})
	err := stmt.(driverbase.StatementCanceler).Cancel(context.Background())
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Equal(t, adbc.StatusInvalidState, adbcErr.Code)
}

func TestCancelQuery(t *testing.T) {
	ctx := context.Background()
	d := &fakeDriver{queryStarted: make(chan struct{})}
	st := newFakeStatement(t, d)
	cancel := st.(driverbase.StatementCanceler).Cancel
	require.Error(t, cancel(ctx))
	require.NoError(t, st.SetSqlQuery(ctx, "SELECT 1"))
	done := make(chan error, 1)
	go func() {
		_, _, err := st.ExecuteQuery(ctx)
		done <- err
	}()
	<-d.queryStarted
	require.NoError(t, cancel(ctx))
	var cancelled adbc.Error
	require.ErrorAs(t, <-done, &cancelled)
	require.Equal(t, adbc.StatusCancelled, cancelled.Code)
	d.queryStarted = nil
	reader, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()
	require.NoError(t, cancel(ctx))
	require.False(t, reader.Next())
	require.ErrorAs(t, reader.Err(), &cancelled)
	require.Equal(t, adbc.StatusCancelled, cancelled.Code)
	require.Error(t, cancel(ctx))
	stale, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	current, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer current.Release()
	stale.Release()
	require.NoError(t, cancel(ctx))
	require.False(t, current.Next())
	require.ErrorAs(t, current.Err(), &cancelled)
}

func TestReadCancellation(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"context", context.Canceled},
		{"wrapped context", fmt.Errorf("fetch rows: %w", context.Canceled)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := newFakeStatement(t, &fakeDriver{rowError: tc.err})
			require.NoError(t, stmt.SetSqlQuery(context.Background(), "SELECT 1"))
			reader, _, err := stmt.ExecuteQuery(context.Background())
			require.NoError(t, err)
			defer reader.Release()

			require.False(t, reader.Next())
			var cancelled adbc.Error
			require.ErrorAs(t, reader.Err(), &cancelled)
			assert.Equal(t, adbc.StatusCancelled, cancelled.Code)
			assert.Contains(t, cancelled.Msg, "query cancelled")
			assert.ErrorIs(t, reader.Err(), context.Canceled)
		})
	}

	t.Run("other errors", func(t *testing.T) {
		backendError := errors.New("backend read failed")
		stmt := newFakeStatement(t, &fakeDriver{rowError: backendError})
		require.NoError(t, stmt.SetSqlQuery(context.Background(), "SELECT 1"))
		reader, _, err := stmt.ExecuteQuery(context.Background())
		require.NoError(t, err)
		defer reader.Release()

		require.False(t, reader.Next())
		assert.ErrorIs(t, reader.Err(), backendError)
		var cancelled adbc.Error
		assert.False(t, errors.As(reader.Err(), &cancelled))
	})
}

type interruptStatement struct {
	*StatementImplBase
	interrupt func(context.Context, context.CancelFunc) error
}

func (s *interruptStatement) CreateStatement(base *StatementImplBase) (StatementImpl, error) {
	return &interruptStatement{base, s.interrupt}, nil
}

func (s *interruptStatement) InterruptQuery(ctx context.Context, cancelQuery context.CancelFunc) error {
	return s.interrupt(ctx, cancelQuery)
}

func TestQueryInterrupter(t *testing.T) {
	d := &fakeDriver{}
	cancelCtx := context.WithValue(context.Background(), testContextKey{}, "control")
	var captured context.CancelFunc
	stmt := newFakeStatementWithFactory(t, d, &interruptStatement{interrupt: func(ctx context.Context, cancelQuery context.CancelFunc) error {
		require.Equal(t, cancelCtx, ctx)
		captured = cancelQuery
		return nil
	}})
	ctx := context.Background()
	require.NoError(t, stmt.SetSqlQuery(ctx, "SELECT 1"))
	reader, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer reader.Release()
	require.NoError(t, stmt.(driverbase.StatementCanceler).Cancel(cancelCtx))
	require.NotNil(t, captured)
	calls := d.Calls()
	require.Len(t, calls, 1)
	require.NoError(t, calls[0].ctx.Err())
	captured()
	require.ErrorIs(t, calls[0].ctx.Err(), context.Canceled)
}

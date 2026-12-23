// Copyright (c) 2025 ADBC Drivers Contributors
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

package driverbase

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

var ErrOverflow = errors.New("driverbase: value overflow")

// RecordReaderImpl is a row-wise implementation of a record reader.  The
// driverbase can pivot this into an array.RecordReader.
type RecordReaderImpl interface {
	io.Closer
	// AppendRows adds one or more rows of the current result set to the
	// record builder. Return io.EOF if no more rows can be appended from
	// the current result set. Return the number of rows appended, and an
	// estimate of row size. If ErrOverflow is returned, end the current
	// batch immediately. It is assumed the reader can retry again on the
	// next call.
	AppendRows(builder *array.RecordBuilder) (int64, int64, error)
	// BeginAppending is called exactly once before the first call to
	// AppendRow. The implementation can do any necessary initialization
	// here. It will be called after the first call to NextResultSet.
	BeginAppending(builder *array.RecordBuilder) error
	// NextResultSet closes the current result set and opens the next
	// result set for the given parameters. If there are no parameters, it
	// will be called exactly once with rec == nil.
	NextResultSet(ctx context.Context, rec arrow.RecordBatch, rowIdx int) (*arrow.Schema, error)
}

// DataDependentMetadata is an extension for databases where some type
// metadata must be inferred from the data itself.  This allows updating the
// schema after scanning the first batch of data but before emitting it.
type DataDependentMetadata interface {
	// Called after BeginAppending. Return nil if no changes are needed.
	UpdateSchema(ctx context.Context, oldSchema *arrow.Schema, firstBatch arrow.RecordBatch) (*arrow.Schema, error)
}

type SynchronousCancel interface {
	// Cancel is called to cancel the current query. Note that other
	// methods may be called after, but Cancel will not be called
	// concurrently with other methods. If possible an implementation
	// should handle context cancellation itself.
	Cancel()
}

// BaseRecordReader is an array.RecordReader based on a row-wise interface.
// It manages ADBC requirements like re-issuing queries multiple times for
// each row of a bind parameter set.
type BaseRecordReader struct {
	refCount int64
	ctx      context.Context
	alloc    memory.Allocator
	logger   *slog.Logger
	// bind parameters or nil
	params  array.RecordReader
	options BaseRecordReaderOptions
	impl    RecordReaderImpl
	schema  *arrow.Schema
	builder *array.RecordBuilder

	// The next nextBatch to be yielded
	nextBatch arrow.RecordBatch
	// Cancellation may fail concurrently with Err or cleanup.
	err atomic.Pointer[error]
	// Current record containing bind parameters (if any)
	paramBatch arrow.RecordBatch
	// Current row index into paramRecord
	paramIndex int
	done       bool
	peek       bool

	keepReading chan struct{}
	hasBatch    chan bool
	// concurrent usage is not actually allowed, but try to prevent weird
	// things from happening
	mu sync.Mutex
}

// BaseRecordReaderOptions are options for BaseRecordReader.
type BaseRecordReaderOptions struct {
	// BatchByteLimit is a soft limit on the estimated memory size of
	// batches returned by Next. If 0, it is not enforced.
	BatchByteLimit int64
	// BatchRowLimit is a soft limit on the number of rows in batches
	// returned by Next. If 0, it defaults to DefaultBatchRowLimit.
	BatchRowLimit int64
}

const (
	DefaultBatchByteLimit int64 = 0
	DefaultBatchRowLimit  int64 = 65536
)

func (options *BaseRecordReaderOptions) validate() error {
	if options.BatchRowLimit < 0 {
		return errors.New("driverbase: BaseRecordReaderOptions: BatchRowLimit must be non-negative")
	} else if options.BatchRowLimit == 0 {
		options.BatchRowLimit = DefaultBatchRowLimit
	}
	return nil
}

// Init initializes the state for the record reader.
func (rr *BaseRecordReader) Init(ctx context.Context, alloc memory.Allocator, logger *slog.Logger, params array.RecordReader, options BaseRecordReaderOptions, impl RecordReaderImpl) (err error) {
	rr.refCount = 1

	if ctx == nil {
		return errors.New("driverbase: BaseRecordReader: must provide ctx")
	} else if alloc == nil {
		return errors.New("driverbase: BaseRecordReader: must provide alloc")
	} else if logger == nil {
		return errors.New("driverbase: BaseRecordReader: must provide logger")
	} else if impl == nil {
		return errors.New("driverbase: BaseRecordReader: must provide impl")
	} else if err := options.validate(); err != nil {
		return err
	}

	rr.ctx = ctx
	rr.alloc = alloc
	rr.logger = logger
	rr.params = params
	rr.options = options
	rr.impl = impl

	// Initialize the builder and get the first result set
	if rr.params != nil {
		if !rr.advanceParams() {
			rr.closeUnlocked()
			if err := rr.Err(); err != nil {
				return err
			}
			// Parameters given but stream is empty => this reader
			// is an empty stream with an empty schema.

			// TODO(lidavidm): in theory we could still infer the
			// result set schema
			rr.schema = arrow.NewSchema([]arrow.Field{}, nil)
			return nil
		}
	}
	rr.schema, err = rr.impl.NextResultSet(rr.ctx, rr.paramBatch, rr.paramIndex)
	if err != nil {
		rr.addError(err)
		rr.closeUnlocked()
		return err
	}

	rr.builder = array.NewRecordBuilder(rr.alloc, rr.schema)
	if err = rr.impl.BeginAppending(rr.builder); err != nil {
		return err
	}

	// PERF: when built as a shared library, it turns out there's a
	// performance footgun. When C code calls into the Go shared library,
	// Go will lock the goroutine to that thread. If AppendRows then
	// spawns goroutines, they can't run on the existing thread, so they
	// need to invoke the scheduler. If AppendRows spawns a lot of
	// goroutines, this thrashes the scheduler, and we start seeing a lot
	// of overhead there, causing us to lose performance. To guard against
	// that, we put the bulk of the work onto a background goroutine and
	// have Next talk to it via channels.
	keepReading := make(chan struct{}, 1)
	hasBatch := make(chan bool)
	rr.keepReading = keepReading
	rr.hasBatch = hasBatch
	go func() {
		defer close(hasBatch)
		defer func() {
			if v := recover(); v != nil {
				err := adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("driverbase: record reader panicked: %v", v)}
				rr.addError(err)
				rr.logger.Error(err.Msg, "stack", string(debug.Stack()))
			}
		}()
		for {
			select {
			case _, ok := <-keepReading:
				if !ok {
					return
				}

				next := rr.readBatch()
				hasBatch <- next
				if !next {
					return
				}
			case <-ctx.Done():
				if c, ok := rr.impl.(SynchronousCancel); ok {
					rr.logger.Debug("BaseRecordReader: cancel", "error", ctx.Err())
					c.Cancel()
				} else {
					rr.logger.Debug("BaseRecordReader: cancel (not implemented)", "error", ctx.Err())
				}
				return
			}
		}
	}()

	if ddm, ok := rr.impl.(DataDependentMetadata); ok {
		// append a batch
		// no need to lock since this is during initialization
		rr.keepReading <- struct{}{}
		hasBatch := <-rr.hasBatch
		rr.peek = hasBatch

		if hasBatch {
			DebugAssert(rr.nextBatch != nil, "BaseRecordReader: nextBatch is nil when updating schema")
			updatedSchema, err := ddm.UpdateSchema(rr.ctx, rr.schema, rr.nextBatch)
			if err != nil {
				return err
			}
			// N.B. now builder schema won't match reader schema, but they
			// should only mismatch in terms of metadata. We don't
			// validate that here, though...
			if updatedSchema != nil {
				// Schema.Equal does check metadata, contrary to documentation
				if !schemaEqualIgnoringMetadata(rr.schema, updatedSchema) {
					return errors.New("driverbase: BaseRecordReader: updated schema from DataDependentMetadata does not match original schema")
				}
				rr.schema = updatedSchema

				batch := rr.nextBatch
				defer batch.Release()
				rr.nextBatch = array.NewRecordBatch(updatedSchema, batch.Columns(), batch.NumRows())
				rr.builder.Release()
				rr.builder = array.NewRecordBuilder(rr.alloc, updatedSchema)
			}
		}
	}

	return nil
}

func fieldEqualIgnoringMetadata(a, b arrow.Field) bool {
	switch {
	case a.Name != b.Name:
		return false
	case a.Nullable != b.Nullable:
		return false
	case !arrow.TypeEqual(a.Type, b.Type):
		// default option for TypeEqual is to ignore metadata
		return false
	}
	return true
}

func schemaEqualIgnoringMetadata(a, b *arrow.Schema) bool {
	switch {
	case a == b:
		return true
	case a == nil || b == nil:
		return false
	case len(a.Fields()) != len(b.Fields()):
		return false
	case a.Endianness() != b.Endianness():
		return false
	}

	for i := range a.Fields() {
		if !fieldEqualIgnoringMetadata(a.Field(i), b.Field(i)) {
			return false
		}
	}
	return true
}

func (rr *BaseRecordReader) Close() {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	rr.closeUnlocked()
}

func (rr *BaseRecordReader) closeUnlocked() {
	// NOTE: we assume you hold the lock.

	if rr.nextBatch != nil {
		rr.nextBatch.Release()
		rr.nextBatch = nil
	}
	if rr.builder != nil {
		rr.builder.Release()
		rr.builder = nil
	}
	if rr.keepReading != nil {
		close(rr.keepReading)
		rr.keepReading = nil
	}
	if rr.impl != nil {
		if err := rr.impl.Close(); err != nil {
			rr.addError(err)
		}
		rr.impl = nil
	}
	if rr.params != nil {
		if err := rr.params.Err(); err != nil {
			rr.addError(err)
		}
		rr.params.Release()
		rr.params = nil
	}
}

func (rr *BaseRecordReader) readBatch() bool {
	rows := int64(0)
	batchSize := int64(0)
	for rows < rr.options.BatchRowLimit {
		deltaRows, size, err := rr.impl.AppendRows(rr.builder)
		if err == ErrOverflow {
			break
		} else if err == io.EOF {
			// No more rows in this result set, advance to the
			// next one (if possible, this only happens if we have
			// bind parameters)
			if !rr.advanceParams() {
				// We are done.  We want to clean up resources
				// eagerly even if Release() isn't called
				// until later. We can't Close() immediately
				// here since we still need the
				// resources. Instead, set this flag so that
				// the next call to Next (the first call to
				// return false) will close the reader.
				rr.done = true
				break
			}

			_, err = rr.impl.NextResultSet(rr.ctx, rr.paramBatch, rr.paramIndex)
			if err != nil {
				rr.addError(err)
				// TODO: close here?
				return false
			}
			// TODO(lidavidm): validate that the schema from
			// NextResultSet is consistent
			continue
		} else if err != nil {
			rr.addError(err)
			// TODO: close here?
			return false
		}
		DebugAssert(deltaRows > 0, "AppendRows returned 0 deltaRows without error")
		rows += deltaRows
		batchSize += size

		if rr.options.BatchByteLimit > 0 && batchSize >= rr.options.BatchByteLimit {
			break
		}
	}
	rr.nextBatch = rr.builder.NewRecordBatch()
	if rows == 0 && rr.done {
		// N.B. I believe rows == 0 implies rr.done here
		// Clean up eagerly since we will return false below
		rr.closeUnlocked()
	}
	return rows > 0
}

func (rr *BaseRecordReader) Next() bool {
	if rr.impl == nil || rr.Err() != nil {
		return false
	}

	rr.mu.Lock()
	defer rr.mu.Unlock()

	if rr.peek {
		DebugAssert(rr.nextBatch != nil, "BaseRecordReader: peek is true but nextBatch is nil")
		rr.peek = false
		return true
	}

	if rr.nextBatch != nil {
		rr.nextBatch.Release()
		rr.nextBatch = nil
	}
	if rr.done {
		rr.closeUnlocked()
		return false
	}

	rr.keepReading <- struct{}{}
	hasBatch := <-rr.hasBatch
	return hasBatch
}

// advanceParams gets the next row of bind parameters, or returns false if no
// more are available. If there are no bind parameters, it returns false
// immediately.
func (rr *BaseRecordReader) advanceParams() bool {
	// NOTE: we assume you hold the lock.

	if rr.params == nil {
		return false
	}

	rr.paramIndex++
	// Must loop in case params yields a 0-row record
	for rr.paramBatch == nil || rr.paramIndex >= int(rr.paramBatch.NumRows()) {
		if rr.params.Next() {
			rr.paramBatch = rr.params.RecordBatch()
			rr.paramIndex = 0
		} else {
			return false
		}
	}
	// Don't check rr.params.Err() here, that's checked in Close()
	return rr.paramBatch != nil && rr.paramIndex < int(rr.paramBatch.NumRows())
}

func (rr *BaseRecordReader) Release() {
	newCount := atomic.AddInt64(&rr.refCount, -1)
	if newCount == 0 {
		rr.mu.Lock()
		defer rr.mu.Unlock()
		rr.closeUnlocked()
	}
	DebugAssert(newCount >= 0, "refCount went negative in BaseRecordReader")
}

func (rr *BaseRecordReader) Retain() {
	atomic.AddInt64(&rr.refCount, 1)
}

func (rr *BaseRecordReader) Schema() *arrow.Schema {
	return rr.schema
}

func (rr *BaseRecordReader) Record() arrow.RecordBatch {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	return rr.nextBatch
}

func (rr *BaseRecordReader) RecordBatch() arrow.RecordBatch {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	return rr.nextBatch
}

// addError preserves cleanup errors even if the worker fails concurrently.
func (rr *BaseRecordReader) addError(err error) {
	for {
		prev := rr.err.Load()
		next := err
		if prev != nil {
			next = errors.Join(*prev, err)
		}
		if rr.err.CompareAndSwap(prev, &next) {
			return
		}
	}
}

func (rr *BaseRecordReader) Err() error {
	if err := rr.err.Load(); err != nil {
		return *err
	}
	return nil
}

var _ array.RecordReader = &BaseRecordReader{}

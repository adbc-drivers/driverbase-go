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
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestTimestampInserter(t *testing.T) {
	minTime := time.Unix(0, math.MinInt64).UTC()
	maxTime := time.Unix(0, math.MaxInt64).UTC()
	farFuture := time.Date(9999, 12, 31, 23, 59, 59, 999999900, time.UTC)
	offset := time.Date(1970, 1, 1, 1, 0, 0, 123, time.FixedZone("UTC+1", 3600))
	for _, tc := range []struct {
		name     string
		value    any
		unit     arrow.TimeUnit
		want     arrow.Timestamp
		overflow bool
	}{
		{"minimum", minTime, arrow.Nanosecond, math.MinInt64, false},
		{"maximum", maxTime, arrow.Nanosecond, math.MaxInt64, false},
		{"below minimum", minTime.Add(-time.Nanosecond), arrow.Nanosecond, 0, true},
		{"above maximum", maxTime.Add(time.Nanosecond), arrow.Nanosecond, 0, true},
		{"year 9999 ns", farFuture, arrow.Nanosecond, 0, true},
		{"year 9999 us", farFuture, arrow.Microsecond, arrow.Timestamp(farFuture.UnixMicro()), false},
		{"offset", offset, arrow.Nanosecond, 123, false},
		{"null", nil, arrow.Nanosecond, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			typ := &arrow.TimestampType{Unit: tc.unit, TimeZone: "UTC"}
			builder := array.NewTimestampBuilder(mem, typ)
			defer builder.Release()
			ins, err := DefaultTypeConverter{}.CreateInserter(&arrow.Field{Type: typ}, builder)
			require.NoError(t, err)
			err = ins.AppendValue(tc.value)
			if tc.overflow {
				var adbcErr adbc.Error
				require.ErrorAs(t, err, &adbcErr)
				require.Equal(t, adbc.StatusInvalidData, adbcErr.Code)
				require.Contains(t, adbcErr.Msg, "out of range")
				require.Zero(t, builder.Len())
				return
			}
			require.NoError(t, err)
			values := builder.NewTimestampArray()
			defer values.Release()
			require.Equal(t, 1, values.Len())
			require.Equal(t, tc.value == nil, values.IsNull(0))
			if tc.value != nil {
				require.Equal(t, tc.want, values.Value(0))
			}
		})
	}
}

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

package sqlwrapper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// BulkIngester interface allows drivers to implement database-specific bulk ingest functionality
type BulkIngester interface {
	ExecuteBulkIngest(ctx context.Context, stmt StatementImpl, conn *LoggingConn, options *driverbase.BulkIngestOptions, stream array.RecordReader) (int64, error)

	// QuoteIdentifiers quotes each identifier part and joins them into a single
	// qualified name (e.g. catalog.schema.table). The driver decides quoting
	// and the join separator. Empty parts must be pre-filtered by the caller.
	QuoteIdentifiers(parts []string) string

	// GetPlaceholder returns the SQL placeholder for a field at the given parameter index (0-based)
	// Examples: "?" for MySQL/Trino, "$1" for PostgreSQL (index+1), "CAST(? AS REAL)" for special types
	// For databases using positional placeholders (e.g., PostgreSQL $1, $2, ...), the index indicates
	// the parameter position in the overall statement
	GetPlaceholder(field *arrow.Field, index int) string
}

// Custom option keys for the sqlwrapper
const (
	// OptionKeyBatchSize controls how many Arrow records to accumulate in a record batch
	OptionKeyBatchSize = "adbc.statement.batch_size"
)

// StatementImpl implements the ADBC Statement interface on top of database/sql.
type StatementImpl interface {
	driverbase.StatementImpl

	// Inject driver-specific params into Exec, as many drivers implement special functionality in this way
	GetAdditionalExecParams() []any

	MakeTypeConverter(vendorName string) TypeConverter
}

type StatementImplBase struct {
	driverbase.StatementImplBase
	Derived StatementImpl
	Conn    *ConnectionImplBase

	query string
	// stmt holds the prepared statement, if Prepare() was called
	stmt *LoggingStmt
	// boundStream holds the bound Arrow record stream for bulk operations
	boundStream array.RecordReader
	// batchSize controls how many records to process at once during streaming execution
	batchSize int64

	bulkIngestOptions driverbase.BulkIngestOptions
	closed            bool
	executionMu       sync.Mutex
	activeExecution   *context.CancelFunc
}

// Base returns the embedded StatementImplBase for driverbase plumbing
func (s *StatementImplBase) Base() *driverbase.StatementImplBase {
	return &s.StatementImplBase
}

func (s *StatementImplBase) GetAdditionalExecParams() []any {
	return nil
}

func (s *StatementImplBase) MakeTypeConverter(vendorName string) TypeConverter {
	return &DefaultTypeConverter{VendorName: vendorName}
}

func (s *StatementImplBase) makeTypeConverter() TypeConverter {
	return s.Derived.MakeTypeConverter(s.Conn.Database.vendorName)
}

// newStatement constructs a new StatementImpl wrapped by driverbase
func newStatement(c *ConnectionImplBase) (adbc.StatementWithContext, error) {
	base := driverbase.NewStatementImplBase(&c.ConnectionImplBase, c.ErrorHelper)
	wrapper := &StatementImplBase{
		StatementImplBase: base,
		Conn:              c,
		batchSize:         1000, // Default batch size for streaming operations
		bulkIngestOptions: driverbase.NewBulkIngestOptions(),
	}

	var impl StatementImpl
	if c.Database.stmtFactory != nil {
		var err error
		impl, err = c.Database.stmtFactory.CreateStatement(wrapper)
		if err != nil {
			return nil, err
		}
	} else {
		impl = wrapper
	}
	wrapper.Derived = impl
	return driverbase.NewStatement(impl), nil
}

// SetSqlQuery stores the SQL text on the statement
func (s *StatementImplBase) SetSqlQuery(ctx context.Context, query string) error {
	if err := s.Conn.Derived.ClearPending(); err != nil {
		return err
	}

	// if someone resets the SQL after Prepare, clean up the old stmt
	if s.stmt != nil {
		if err := s.stmt.Close(); err != nil {
			return s.Base().ErrorHelper.WrapIO(err, "failed to close prepared statement")
		}
		s.stmt = nil
	}

	// Setting a SQL query switches out of bulk ingest mode
	s.bulkIngestOptions.Clear()

	s.query = query
	return nil
}

// SetOption sets a string option on this statement
func (s *StatementImplBase) SetOption(ctx context.Context, key, val string) error {
	// Let driverbase handle standard bulk ingest options first
	if handled, err := s.bulkIngestOptions.SetOption(&s.Base().ErrorHelper, key, val); err != nil {
		return err
	} else if handled {
		return nil
	}

	switch key {
	case OptionKeyBatchSize:
		size, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return s.Base().ErrorHelper.InvalidArgument("invalid batch size: %v", err)
		}
		return s.SetBatchSize(size)
	default:
		return s.StatementImplBase.SetOption(ctx, key, val)
	}
}

func (s *StatementImplBase) SetOptionInt(ctx context.Context, key string, val int64) error {
	switch key {
	case OptionKeyBatchSize:
		return s.SetBatchSize(val)
	default:
		return s.StatementImplBase.SetOptionInt(ctx, key, val)
	}
}

// Bind uses an arrow record batch to bind parameters to the query
func (s *StatementImplBase) Bind(ctx context.Context, record arrow.RecordBatch) error {
	if record == nil {
		return s.Base().ErrorHelper.InvalidArgument("record cannot be nil")
	}

	// Release any previous bound stream
	if s.boundStream != nil {
		s.boundStream.Release()
		s.boundStream = nil
	}

	// Convert single record to a RecordReader using Arrow's built-in function
	s.boundStream, _ = array.NewRecordReader(record.Schema(), []arrow.RecordBatch{record})
	return nil
}

// BindStream uses a record batch stream to bind parameters for bulk operations
func (s *StatementImplBase) BindStream(ctx context.Context, stream array.RecordReader) error {
	if stream == nil {
		return s.Base().ErrorHelper.InvalidArgument("stream cannot be nil")
	}

	// Release any previous bound stream
	if s.boundStream != nil {
		s.boundStream.Release()
		s.boundStream = nil
	}

	// Store the stream for lazy consumption during execution
	stream.Retain()
	s.boundStream = stream

	return nil
}

// ExecuteUpdate runs DML/DDL and returns rows affected
func (s *StatementImplBase) ExecuteUpdate(ctx context.Context) (int64, error) {
	if err := s.Conn.Derived.ClearPending(); err != nil {
		return -1, err
	}

	// Check if this is a bulk ingest operation
	if s.bulkIngestOptions.IsSet() {
		return s.executeBulkIngest(ctx)
	}

	// If we have a bound stream, execute it with bulk updates
	if s.boundStream != nil {
		return s.executeBulkUpdate(ctx)
	}

	// Nothing to execute if neither prepared stmt nor raw SQL is set
	if s.stmt == nil && s.query == "" {
		return -1, s.Base().ErrorHelper.Errorf(
			adbc.StatusInvalidArgument,
			"no SQL statement provided",
		)
	}

	// Regular execution without parameters
	var res sql.Result
	var err error

	params := s.Derived.GetAdditionalExecParams()
	if s.stmt != nil {
		res, err = s.stmt.ExecContext(ctx, params...)
	} else {
		res, err = s.Conn.Conn.ExecContext(ctx, s.query, params...)
	}
	if err != nil {
		return -1, s.Base().ErrorHelper.WrapIO(err, "failed to execute statement")
	}
	rowsAffected, err := res.RowsAffected()
	if err != nil {
		return rowsAffected, s.Base().ErrorHelper.WrapIO(err, "failed to get rows affected")
	}
	return rowsAffected, nil
}

// ExecuteSchema returns the Arrow schema by querying zero rows
func (s *StatementImplBase) ExecuteSchema(ctx context.Context) (schema *arrow.Schema, err error) {
	if s.query == "" {
		return nil, s.Base().ErrorHelper.InvalidState("no query set")
	}

	if err := s.Conn.Derived.ClearPending(); err != nil {
		return nil, err
	}

	// Execute query with LIMIT 0 to get schema without data
	limitQuery := fmt.Sprintf("SELECT * FROM (%s) AS subquery LIMIT 0", s.query)

	var rows *LoggingRows

	// Can't use prepared statement with modified query, fall back to direct execution
	rows, err = s.Conn.Conn.QueryContext(ctx, limitQuery, s.Derived.GetAdditionalExecParams()...)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, rows.Close())
	}()

	// Get column type information
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}

	// Convert SQL column types to Arrow schema
	return buildArrowSchemaFromColumnTypes(columnTypes, s.makeTypeConverter())
}

type closer struct {
	baseRecordReader *driverbase.BaseRecordReader
}

func (c closer) Close() error {
	if c.baseRecordReader != nil {
		c.baseRecordReader.Close()
	}
	return nil
}

// QueryInterrupter lets a statement control how to interrupt a query.
// ctx belongs to the Cancel call. cancelQuery cancels the query context.
type QueryInterrupter interface {
	InterruptQuery(ctx context.Context, cancelQuery context.CancelFunc) error
}

// Cancel interrupts the active query or result reader.
func (s *StatementImplBase) Cancel(ctx context.Context) error {
	s.executionMu.Lock()
	defer s.executionMu.Unlock()
	if s.activeExecution == nil {
		return s.Base().ErrorHelper.InvalidState("no active query to cancel")
	}
	if hook, ok := s.Derived.(QueryInterrupter); ok {
		if err := hook.InterruptQuery(ctx, *s.activeExecution); err != nil {
			return err
		}
	} else {
		(*s.activeExecution)()
	}
	s.activeExecution = nil
	return nil
}

// ExecuteQuery runs a SELECT and returns a RecordReader for streaming Arrow records
func (s *StatementImplBase) ExecuteQuery(ctx context.Context) (reader array.RecordReader, rowCount int64, err error) {
	if s.bulkIngestOptions.IsSet() {
		rowCount, err = s.executeBulkIngest(ctx)
		return
	}

	if s.query == "" {
		return nil, -1, s.Base().ErrorHelper.InvalidState("no query set")
	}

	if err := s.Conn.Derived.ClearPending(); err != nil {
		return nil, -1, err
	}

	// Create the record reader implementation with all the state
	impl := &sqlRecordReaderImpl{
		conn:             s.Conn.Conn,
		query:            s.query,
		stmt:             s.stmt,
		typeConverter:    s.makeTypeConverter(),
		additionalParams: s.Derived.GetAdditionalExecParams(),
	}

	// Let BaseRecordReader handle parameterized vs non-parameterized logic
	baseRecordReader := &driverbase.BaseRecordReader{}
	readerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.executionMu.Lock()
	impl.queryCtx = readerCtx
	impl.errorHelper = &s.Base().ErrorHelper
	s.activeExecution = &cancel
	if ctx.Err() != nil {
		cancel()
	}
	s.executionMu.Unlock()
	impl.finish = sync.OnceFunc(func() {
		s.executionMu.Lock()
		if s.activeExecution == &cancel {
			s.activeExecution = nil
		}
		s.executionMu.Unlock()
		cancel()
	})
	options := driverbase.BaseRecordReaderOptions{
		BatchRowLimit: s.batchSize,
	}
	if err := baseRecordReader.Init(context.WithoutCancel(ctx), memory.DefaultAllocator, s.Conn.Derived.Base().Logger, s.boundStream,
		options, impl); err != nil {
		baseRecordReader.Release()
		impl.finish()
		// Clear boundStream on error to prevent double-release in Close()
		s.boundStream = nil
		var adbcErr adbc.Error
		if errors.As(err, &adbcErr) && adbcErr.Code == adbc.StatusCancelled {
			return nil, -1, err
		}
		return nil, -1, s.Base().ErrorHelper.WrapIO(err, "failed to create record reader")
	}
	s.boundStream = nil

	if err := s.Conn.Derived.OfferPending(closer{baseRecordReader: baseRecordReader}); err != nil {
		baseRecordReader.Release()
		return nil, -1, err
	}

	return baseRecordReader, -1, nil
}

// Close shuts down the prepared stmt (if any) and releases bound resources
func (s *StatementImplBase) Close(ctx context.Context) error {
	// Check if already closed
	if s.closed {
		return s.Base().ErrorHelper.InvalidState("statement already closed")
	}
	s.closed = true
	s.Conn = nil

	// Release bound stream if any
	if s.boundStream != nil {
		s.boundStream.Release()
		s.boundStream = nil
	}

	// Close prepared statement
	if s.stmt != nil {
		if err := s.stmt.Close(); err != nil {
			return s.Base().ErrorHelper.WrapIO(err, "failed to close prepared statement")
		}
	}
	return s.StatementImplBase.Close(ctx)
}

func (s *StatementImplBase) Prepare(ctx context.Context) (err error) {
	if s.query == "" {
		return s.Base().ErrorHelper.InvalidArgument("no query to prepare")
	}

	if err := s.Conn.Derived.ClearPending(); err != nil {
		return err
	}

	// Close old statement if it exists
	if s.stmt != nil {
		if err = s.stmt.Close(); err != nil {
			return s.Base().ErrorHelper.WrapIO(err, "failed to close statement")
		}
		s.stmt = nil
	}

	s.stmt, err = s.Conn.Conn.PrepareContext(ctx, s.query)
	if err != nil {
		return s.Base().ErrorHelper.WrapIO(err, "failed to prepare statement")
	}
	return nil
}

// SetBatchSize configures the batch size for streaming operations
func (s *StatementImplBase) SetBatchSize(size int64) error {
	if size <= 0 {
		return s.Base().ErrorHelper.InvalidArgument("batch size must be positive")
	}
	s.batchSize = size
	return nil
}

// executeBulkUpdate executes bulk updates by iterating through the bound stream directly
func (s *StatementImplBase) executeBulkUpdate(ctx context.Context) (totalAffected int64, err error) {
	if s.query == "" {
		return -1, s.Base().ErrorHelper.InvalidArgument("no query set")
	}

	defer func() {
		s.boundStream.Release()
		s.boundStream = nil
	}()

	// Prepare statement if needed
	var stmt *LoggingStmt
	if s.stmt != nil {
		stmt = s.stmt
	} else {
		stmt, err = s.Conn.Conn.PrepareContext(ctx, s.query)
		if err != nil {
			return -1, s.Base().ErrorHelper.WrapIO(err, "failed to prepare statement for batch execution")
		}
		defer func() {
			err = errors.Join(err, stmt.Close())
		}()
	}

	params := make([]any, s.boundStream.Schema().NumFields())
	additionalParams := s.Derived.GetAdditionalExecParams()
	if len(additionalParams) > 0 {
		params = append(params, additionalParams...)
	}
	typeConverter := s.makeTypeConverter()
	for s.boundStream.Next() {
		record := s.boundStream.RecordBatch()
		for rowIdx := range int(record.NumRows()) {
			for colIdx := range int(record.NumCols()) {
				arr := record.Column(colIdx)
				field := record.Schema().Field(colIdx)
				value, err := typeConverter.ConvertArrowToGo(arr, rowIdx, &field)
				if err != nil {
					return totalAffected, s.Base().ErrorHelper.WrapIO(err, "failed to extract parameter value")
				}
				params[colIdx] = value
			}

			result, err := stmt.ExecContext(ctx, params...)
			if err != nil {
				return totalAffected, s.Base().ErrorHelper.WrapIO(err, "failed to execute statement")
			}

			affected, err := result.RowsAffected()
			if err != nil {
				return totalAffected, s.Base().ErrorHelper.WrapIO(err, "failed to get rows affected")
			}
			totalAffected += affected
		}
	}

	// Check for stream errors
	if err := s.boundStream.Err(); err != nil {
		return totalAffected, s.Base().ErrorHelper.WrapIO(err, "stream error during execution")
	}

	return totalAffected, nil
}

// executeBulkIngest executes bulk ingest using the connection's ExecuteBulkIngest method
func (s *StatementImplBase) executeBulkIngest(ctx context.Context) (int64, error) {
	// Check for proper bulk ingest setup
	if s.boundStream == nil {
		return -1, s.Base().ErrorHelper.InvalidState("bulk ingest options are set but no stream is bound - call BindStream() first")
	}

	// Type-assert to the BulkIngester interface for database-specific implementations
	if ingester, ok := s.Conn.Derived.(BulkIngester); ok {
		defer func() {
			s.boundStream.Release()
			s.boundStream = nil
		}()

		rowCount, err := ingester.ExecuteBulkIngest(ctx, s.Derived, s.Conn.Conn, &s.bulkIngestOptions, s.boundStream)
		if err != nil {
			return -1, err
		}
		return rowCount, nil
	}

	return -1, s.Base().ErrorHelper.NotImplemented("connection does not support bulk ingest")
}

// ExecuteBatchedBulkIngest provides a generic batched INSERT implementation for SQL databases.
// This is used by connections that don't have a database-specific bulk loading mechanism.
//
// It generates multi-row INSERT statements like: INSERT INTO table (col1, ..., colM) VALUES (row1), (row2), ..., (rowN)
//
// Parameters:
//   - ingester: provides QuoteIdentifiers and GetPlaceholder helpers
//
// Batching behavior:
//   - uses options.IngestBatchSize (defaults to 1000 if <= 0).
func ExecuteBatchedBulkIngest(
	ctx context.Context,
	stmtImpl StatementImpl,
	conn *LoggingConn,
	options *driverbase.BulkIngestOptions,
	stream array.RecordReader,
	typeConverter TypeConverter,
	ingester BulkIngester,
	errorHelper *driverbase.ErrorHelper,
) (totalRowsInserted int64, err error) {
	if errorHelper == nil {
		return -1, errors.New("errorHelper cannot be nil")
	} else if stream == nil {
		return -1, errorHelper.Internal("stream cannot be nil")
	} else if stmtImpl == nil {
		return -1, errorHelper.Internal("stmtImpl cannot be nil")
	} else if conn == nil {
		return -1, errorHelper.Internal("conn cannot be nil")
	} else if options == nil {
		return -1, errorHelper.Internal("options cannot be nil")
	} else if typeConverter == nil {
		return -1, errorHelper.Internal("typeConverter cannot be nil")
	} else if ingester == nil {
		return -1, errorHelper.Internal("ingester cannot be nil")
	}

	batchSize := options.IngestBatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	schema := stream.Schema()
	numCols := len(schema.Fields())
	if numCols == 0 {
		return 0, errorHelper.InvalidArgument("stream has no columns")
	}

	nameParts := make([]string, 0, 3)
	if options.CatalogName != "" {
		nameParts = append(nameParts, options.CatalogName)
	}
	if options.SchemaName != "" {
		nameParts = append(nameParts, options.SchemaName)
	}
	nameParts = append(nameParts, options.TableName)
	quotedTableName := ingester.QuoteIdentifiers(nameParts)
	params := stmtImpl.GetAdditionalExecParams()

	iterator, err := NewRowBufferIterator(stream, batchSize, typeConverter)
	if err != nil {
		return -1, errorHelper.WrapIO(err, "failed to create row buffer iterator")
	}

	insertSQL := buildMultiRowInsertSQL(quotedTableName, schema, batchSize, ingester)
	stmt, err := conn.PrepareContext(ctx, insertSQL)
	if err != nil {
		return -1, errorHelper.WrapIO(err, "failed to prepare batch insert statement")
	}
	defer func() {
		err = errors.Join(err, stmt.Close())
	}()

	for iterator.Next() {
		buffer, rowCount := iterator.CurrentBatch()
		if len(params) > 0 {
			buffer = append(buffer, params...)
		}

		if rowCount == batchSize {
			// Full batch: use pre-prepared statement
			result, execErr := stmt.ExecContext(ctx, buffer...)
			if execErr != nil {
				return totalRowsInserted, errorHelper.WrapIO(execErr,
					"failed to execute batch insert (inserted so far: %d)", totalRowsInserted)
			}
			rowsAffected, err := result.RowsAffected()
			if err != nil {
				return totalRowsInserted, errorHelper.WrapIO(err, "failed to get rows affected")
			}
			totalRowsInserted += rowsAffected
		} else {
			// Partial batch at end: handle with multi-row insertion
			partialInserted, partialErr := ExecutePartialBatch(
				ctx, conn, quotedTableName, schema,
				buffer, rowCount, ingester, errorHelper)
			if partialErr != nil {
				return totalRowsInserted, partialErr
			}
			totalRowsInserted += partialInserted
		}
	}

	// Check for iteration errors
	if iterErr := iterator.Err(); iterErr != nil {
		return totalRowsInserted, errorHelper.WrapIO(iterErr, "stream error during iteration")
	}

	return totalRowsInserted, nil
}

// buildMultiRowInsertSQL constructs an INSERT statement with placeholders for a fixed number of rows.
func buildMultiRowInsertSQL(quotedTableName string, schema *arrow.Schema, batchSize int, ingester BulkIngester) string {
	var queryBuilder strings.Builder
	numCols := len(schema.Fields())

	// Estimate capacity: "INSERT INTO table (a, b, c) VALUES " + batchSize * "(?, ?, ?), "
	singleRowLen := 1 + numCols*4 + 2 // "(" + placeholders (estimate 4 chars each) + ")"
	estimatedSize := 20 + len(quotedTableName) + numCols*16 + 8 + (batchSize * (singleRowLen + 2))
	queryBuilder.Grow(estimatedSize)

	queryBuilder.WriteString("INSERT INTO ")
	queryBuilder.WriteString(quotedTableName)
	// Name the columns so that values go to the columns of the same name, whatever the table's column order is.
	queryBuilder.WriteString(" (")
	for col, field := range schema.Fields() {
		if col > 0 {
			queryBuilder.WriteString(",")
		}
		queryBuilder.WriteString(ingester.QuoteIdentifiers([]string{field.Name}))
	}
	queryBuilder.WriteString(") VALUES ")

	// Build multi-row VALUES with proper parameter indices
	for row := range batchSize {
		if row > 0 {
			queryBuilder.WriteString(",")
		}
		queryBuilder.WriteString("(")
		for col := range numCols {
			if col > 0 {
				queryBuilder.WriteString(",")
			}
			field := schema.Field(col)
			paramIndex := row*numCols + col
			placeholder := ingester.GetPlaceholder(&field, paramIndex)
			queryBuilder.WriteString(placeholder)
		}
		queryBuilder.WriteString(")")
	}

	return queryBuilder.String()
}

// ExecutePartialBatch executes a multi-row INSERT with a dynamic number of rows.
// Builds a multi-row INSERT statement for the exact batch size and executes with parameters.
func ExecutePartialBatch(
	ctx context.Context,
	conn *LoggingConn,
	quotedTableName string,
	schema *arrow.Schema,
	buffer []any,
	rowCount int,
	ingester BulkIngester,
	errorHelper *driverbase.ErrorHelper,
) (rowsInserted int64, err error) {
	insertSQL := buildMultiRowInsertSQL(quotedTableName, schema, rowCount, ingester)
	stmt, err := conn.PrepareContext(ctx, insertSQL)
	if err != nil {
		return 0, errorHelper.WrapIO(err, "failed to prepare partial batch insert")
	}
	defer func() {
		err = errors.Join(err, stmt.Close())
	}()

	result, execErr := stmt.ExecContext(ctx, buffer...)
	if execErr != nil {
		return 0, errorHelper.WrapIO(execErr, "failed to insert partial batch (%d rows)", rowCount)
	}

	rowsInserted, err = result.RowsAffected()
	if err != nil {
		err = errorHelper.WrapIO(err, "failed to get rows affected")
	}
	return
}

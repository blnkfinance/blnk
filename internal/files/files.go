/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package files

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/shopspring/decimal"
	"github.com/sirupsen/logrus"
)

// StoreFunc defines the function signature for storing transactions.
type StoreFunc func(ctx context.Context, uploadID string, txn model.ExternalTransaction) error

// Configuration constants for performance tuning
const (
	DefaultBatchSize     = 500
	DefaultWorkerCount   = 4
	DefaultBufferSize    = 64 * 1024 // 64KB buffer
	DefaultChannelSize   = 1000
	ContextCheckInterval = 100
)

// UploadExternalData handles the process of uploading external data by detecting file type, parsing, and storing it.
// Parameters:
// - ctx: The context for controlling execution.
// - source: The source of the external data.
// - reader: An io.Reader for reading the data.
// - filename: The name of the file being uploaded.
// - store: The callback function to store processed transactions.
// Returns:
// - string: The ID of the upload.
// - int: The total number of records processed.
// - error: If any step of the process fails.
func UploadExternalData(ctx context.Context, source string, reader io.Reader, filename string, store StoreFunc) (string, int, error) {
	uploadID := model.GenerateUUIDWithSuffix("upload")

	// Use buffered reader for better I/O performance
	bufferedReader := bufio.NewReaderSize(reader, DefaultBufferSize)

	tempFile, err := createAndPopulateTempFile(filename, bufferedReader)
	if err != nil {
		return "", 0, err
	}
	defer cleanupTempFile(tempFile)

	fileType, err := detectFileTypeFromTempFile(tempFile, filename)
	if err != nil {
		return "", 0, err
	}

	total, err := parseAndStoreData(ctx, uploadID, source, tempFile, fileType, store)
	if err != nil {
		return "", 0, err
	}

	return uploadID, total, nil
}

func createAndPopulateTempFile(filename string, reader io.Reader) (*os.File, error) {
	tempFile, err := createTempFile(filename)
	if err != nil {
		return nil, fmt.Errorf("error creating temporary file: %w", err)
	}

	// Use buffered writer for faster writes
	writer := bufio.NewWriterSize(tempFile, DefaultBufferSize)
	if _, err := io.Copy(writer, reader); err != nil {
		return nil, fmt.Errorf("error copying upload data: %w", err)
	}

	if err := writer.Flush(); err != nil {
		return nil, fmt.Errorf("error flushing temporary file: %w", err)
	}

	if _, err := tempFile.Seek(0, 0); err != nil {
		return nil, fmt.Errorf("error seeking temporary file: %w", err)
	}

	return tempFile, nil
}

func detectFileTypeFromTempFile(tempFile *os.File, filename string) (string, error) {
	header := make([]byte, 8192)
	n, err := tempFile.Read(header)
	if err != nil && err != io.EOF {
		return "", fmt.Errorf("error reading file header: %w", err)
	}

	// Only sniff the bytes actually read: trailing zero padding breaks CSV/JSON detection on small files.
	fileType, err := DetectFileType(header[:n], filename)
	if err != nil {
		return "", fmt.Errorf("error detecting file type: %w", err)
	}

	if _, err := tempFile.Seek(0, 0); err != nil {
		return "", fmt.Errorf("error seeking temporary file: %w", err)
	}

	return fileType, nil
}

func parseAndStoreData(ctx context.Context, uploadID, source string, reader io.Reader, fileType string, store StoreFunc) (int, error) {
	switch fileType {
	case "text/csv", "text/csv; charset=utf-8":
		return ProcessCSV(ctx, uploadID, source, reader, store)
	case "application/json":
		return ProcessJSON(ctx, uploadID, source, reader, store)
	case Camt053FileType, "application/xml", "text/xml", "text/xml; charset=utf-8":
		// Generic XML is routed here too so a non-camt.053 document fails
		// with the parser's precise namespace/root error.
		return ProcessCamt053(ctx, uploadID, source, reader, store)
	default:
		return 0, fmt.Errorf("unsupported file type: %s", fileType)
	}
}

func createTempFile(originalFilename string) (*os.File, error) {
	tempDir := filepath.Join(os.TempDir(), "blnk_uploads")
	if err := os.MkdirAll(tempDir, 0o755); err != nil {
		return nil, fmt.Errorf("error creating temporary directory: %w", err)
	}

	prefix := fmt.Sprintf("%s_", filepath.Base(originalFilename))
	tempFile, err := os.CreateTemp(tempDir, prefix)
	if err != nil {
		return nil, fmt.Errorf("error creating temporary file: %w", err)
	}

	return tempFile, nil
}

func cleanupTempFile(file *os.File) {
	if file != nil {
		filename := file.Name()
		if err := file.Close(); err != nil {
			logrus.Errorf("Error closing temporary file %s: %v", filename, err)
		}
		if err := os.Remove(filename); err != nil {
			logrus.Errorf("Error removing temporary file %s: %v", filename, err)
		}
	}
}

func DetectFileType(data []byte, filename string) (string, error) {
	// Statement content wins over the filename: banks and users routinely
	// deliver camt.053 as .xml, .txt, or with no extension at all, and a
	// misnamed statement must not be fed to the CSV parser.
	if LooksLikeCamt053(data) {
		return Camt053FileType, nil
	}
	if mimeType := DetectByExtension(filename); mimeType != "" {
		return mimeType, nil
	}
	return DetectByContent(data)
}

func DetectByExtension(filename string) string {
	ext := strings.ToLower(filepath.Ext(filename))
	switch ext {
	case ".camt", ".camt053", ".053":
		return Camt053FileType
	}
	return mime.TypeByExtension(ext)
}

func DetectByContent(data []byte) (string, error) {
	mimeType := http.DetectContentType(data)

	// DetectContentType includes parameters (e.g. "text/plain; charset=utf-8"), so compare the media type only.
	mediaType := mimeType
	if parsed, _, err := mime.ParseMediaType(mimeType); err == nil {
		mediaType = parsed
	}

	switch mediaType {
	case "application/octet-stream", "text/plain":
		return AnalyzeTextContent(data)
	case "text/csv":
		return "text/csv", nil
	default:
		return mimeType, nil
	}
}

func AnalyzeTextContent(data []byte) (string, error) {
	if LooksLikeCamt053(data) {
		return Camt053FileType, nil
	}
	if LooksLikeCSV(data) {
		return "text/csv", nil
	}
	if json.Valid(data) {
		return "application/json", nil
	}
	return "text/plain", nil
}

func LooksLikeCSV(data []byte) bool {
	lines := bytes.Split(data, []byte("\n"))
	if len(lines) < 2 {
		return false
	}

	fields := bytes.Count(lines[0], []byte(",")) + 1
	// Only check first few lines for performance
	maxLinesToCheck := 5
	if len(lines) < maxLinesToCheck {
		maxLinesToCheck = len(lines)
	}

	for _, line := range lines[1:maxLinesToCheck] {
		if len(line) == 0 {
			continue
		}
		if bytes.Count(line, []byte(","))+1 != fields {
			return false
		}
	}

	return fields > 1
}

// ProcessCSV now uses parallel processing with workers
func ProcessCSV(ctx context.Context, uploadID, source string, reader io.Reader, store StoreFunc) (int, error) {
	bufferedReader := bufio.NewReaderSize(reader, DefaultBufferSize)
	csvReader := csv.NewReader(bufferedReader)
	csvReader.ReuseRecord = true // Reuse slice to reduce allocations

	headers, err := csvReader.Read()
	if err != nil {
		return 0, fmt.Errorf("error reading CSV headers: %w", err)
	}

	// Make a copy of headers since ReuseRecord is enabled
	headersCopy := make([]string, len(headers))
	copy(headersCopy, headers)

	columnMap, err := createColumnMap(headersCopy)
	if err != nil {
		return 0, err
	}

	return processCSVRowsParallel(ctx, uploadID, source, csvReader, columnMap, store)
}

// Parallel CSV processing with worker pool
func processCSVRowsParallel(ctx context.Context, uploadID, source string, csvReader *csv.Reader, columnMap map[string]int, store StoreFunc) (int, error) {
	workerCount := runtime.NumCPU()
	if workerCount > DefaultWorkerCount {
		workerCount = DefaultWorkerCount
	}

	rowChan := make(chan []string, DefaultChannelSize)
	errChan := make(chan error, workerCount)
	var wg sync.WaitGroup
	totalCount := int64(0)
	var countMu sync.Mutex

	// Start workers
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			processWorker(ctx, uploadID, source, rowChan, columnMap, store, &totalCount, &countMu, errChan)
		}()
	}

	// The reader also reports errors, so wait for it before closing errChan.
	wg.Go(func() {
		defer close(rowChan)
		for rowNum := 2; ctx.Err() == nil; rowNum++ {
			record, err := csvReader.Read()
			if err == io.EOF {
				return
			}
			if err != nil {
				errChan <- fmt.Errorf("error reading row %d: %w", rowNum, err)
				var parseErr *csv.ParseError
				if !errors.As(err, &parseErr) {
					return
				}
				continue
			}

			// Make a copy since csvReader.ReuseRecord is true
			recordCopy := make([]string, len(record))
			copy(recordCopy, record)

			select {
			case <-ctx.Done():
				return
			case rowChan <- recordCopy:
			}
		}
	})

	// Drain errors while producers run, even after reaching the sample limit.
	go func() {
		wg.Wait()
		close(errChan)
	}()

	const sampleLimit = 20
	errorCount := 0
	var errs []error
	for err := range errChan {
		errorCount++
		if len(errs) < sampleLimit {
			errs = append(errs, err)
		}
	}

	if err := ctx.Err(); err != nil {
		return int(totalCount), err
	}
	if errorCount > 0 {
		return int(totalCount), fmt.Errorf("encountered %d errors while processing CSV (showing %d): %v", errorCount, len(errs), errs)
	}

	return int(totalCount), nil
}

func processWorker(ctx context.Context, uploadID, source string, rowChan <-chan []string, columnMap map[string]int, store StoreFunc, totalCount *int64, countMu *sync.Mutex, errChan chan<- error) {
	batch := make([]model.ExternalTransaction, 0, DefaultBatchSize)
	processCount := 0

	for record := range rowChan {
		select {
		case <-ctx.Done():
			return
		default:
		}

		externalTxn, err := parseExternalTransaction(record, columnMap, source)
		if err != nil {
			errChan <- err
			continue
		}

		batch = append(batch, externalTxn)

		// Process batch when full
		if len(batch) >= DefaultBatchSize {
			if err := storeBatch(ctx, uploadID, batch, store); err != nil {
				errChan <- err
			} else {
				countMu.Lock()
				*totalCount += int64(len(batch))
				countMu.Unlock()
			}
			batch = batch[:0] // Reset batch
		}

		processCount++
		if processCount%ContextCheckInterval == 0 {
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}

	// Process remaining items in batch
	if len(batch) > 0 {
		if err := storeBatch(ctx, uploadID, batch, store); err != nil {
			errChan <- err
		} else {
			countMu.Lock()
			*totalCount += int64(len(batch))
			countMu.Unlock()
		}
	}
}

func storeBatch(ctx context.Context, uploadID string, batch []model.ExternalTransaction, store StoreFunc) error {
	for _, txn := range batch {
		if err := store(ctx, uploadID, txn); err != nil {
			return err
		}
	}
	return nil
}

func createColumnMap(headers []string) (map[string]int, error) {
	requiredColumns := []string{"ID", "Amount", "Date"}
	columnMap := make(map[string]int, len(headers))

	for i, header := range headers {
		normalized := strings.ToLower(strings.TrimSpace(header))
		columnMap[normalized] = i
	}

	for _, col := range requiredColumns {
		if _, exists := columnMap[strings.ToLower(col)]; !exists {
			return nil, fmt.Errorf("required column '%s' not found in CSV", col)
		}
	}

	return columnMap, nil
}

func parseExternalTransaction(record []string, columnMap map[string]int, source string) (model.ExternalTransaction, error) {
	if len(record) != len(columnMap) {
		return model.ExternalTransaction{}, fmt.Errorf("incorrect number of fields in record")
	}

	id, err := getRequiredField(record, columnMap, "id")
	if err != nil {
		return model.ExternalTransaction{}, err
	}

	amountStr, err := getRequiredField(record, columnMap, "amount")
	if err != nil {
		return model.ExternalTransaction{}, fmt.Errorf("record %q: %w", id, err)
	}
	amount, err := strconv.ParseFloat(amountStr, 64)
	if err != nil || math.IsNaN(amount) || math.IsInf(amount, 0) {
		return model.ExternalTransaction{}, fmt.Errorf("record %q: invalid amount %q", id, amountStr)
	}
	// ParseFloat can silently round a nonzero amount such as 1e-400 to zero.
	if amount == 0 {
		exact, err := decimal.NewFromString(amountStr)
		if err != nil || !exact.IsZero() {
			return model.ExternalTransaction{}, fmt.Errorf("record %q: invalid amount %q", id, amountStr)
		}
	}

	currency, err := getRequiredField(record, columnMap, "currency")
	if err != nil {
		return model.ExternalTransaction{}, err
	}

	reference, err := getRequiredField(record, columnMap, "reference")
	if err != nil {
		return model.ExternalTransaction{}, err
	}

	description, err := getRequiredField(record, columnMap, "description")
	if err != nil {
		return model.ExternalTransaction{}, err
	}

	dateStr, err := getRequiredField(record, columnMap, "date")
	if err != nil {
		return model.ExternalTransaction{}, fmt.Errorf("record %q: %w", id, err)
	}
	date, err := time.Parse(time.RFC3339, dateStr)
	if err != nil {
		return model.ExternalTransaction{}, fmt.Errorf("record %q: invalid date %q (expected RFC3339)", id, dateStr)
	}

	return model.ExternalTransaction{
		ID:          id,
		Amount:      amount,
		Currency:    currency,
		Reference:   reference,
		Description: description,
		Date:        date,
		Source:      source,
	}, nil
}

func getRequiredField(record []string, columnMap map[string]int, field string) (string, error) {
	if index, exists := columnMap[field]; exists && index < len(record) {
		value := strings.TrimSpace(record[index])
		if value == "" {
			return "", fmt.Errorf("required field '%s' is empty", field)
		}
		return value, nil
	}
	return "", fmt.Errorf("required field '%s' not found in record", field)
}

// ProcessJSON streams a JSON array of external transactions, decoding and
// storing one element at a time so memory use stays constant regardless of
// file size (the previous implementation decoded the entire array into a
// slice first, an unbounded allocation driven by the uploaded file).
func ProcessJSON(ctx context.Context, uploadID, source string, reader io.Reader, store StoreFunc) (int, error) {
	bufferedReader := bufio.NewReaderSize(reader, DefaultBufferSize)
	decoder := json.NewDecoder(bufferedReader)

	// Expect the payload to be a JSON array; read the opening '['.
	tok, err := decoder.Token()
	if err != nil {
		return 0, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '[' {
		return 0, fmt.Errorf("expected a JSON array of transactions")
	}

	total := 0
	for decoder.More() {
		var txn model.ExternalTransaction
		if err := decoder.Decode(&txn); err != nil {
			return total, err
		}
		txn.Source = source
		if err := store(ctx, uploadID, txn); err != nil {
			return total, err
		}
		total++

		// Check context periodically.
		if total%ContextCheckInterval == 0 {
			select {
			case <-ctx.Done():
				return total, ctx.Err()
			default:
			}
		}
	}

	return total, nil
}

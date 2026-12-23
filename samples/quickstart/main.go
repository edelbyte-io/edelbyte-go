// Command quickstart demonstrates the Go SDK end to end: create a table, ingest a few rows, ingest a
// batch that is already gzipped, query them back, query with a parameter, ingest without waiting for
// publication, show what a failed call tells you, and drop the table. The table has a new name on every
// run, so the sample touches no table of yours. Requires a running Edelbyte cluster; see samples/README.md.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/queryclient"

	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/ingestclient"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	clusterURL := requireEnv("EDELBYTE_CLUSTER_URL")
	token := os.Getenv("EDELBYTE_TOKEN")
	database := envOrDefault("EDELBYTE_DATABASE", "default")

	ctx := context.Background()

	queryOpts := []queryclient.ClientOption{}
	var ingestOpts []ingestclient.ClientOption
	if token != "" {
		queryOpts = append(queryOpts, queryclient.WithToken(token))
		ingestOpts = append(ingestOpts, ingestclient.WithToken(token))
	}

	qc, err := queryclient.New(clusterURL, queryOpts...)
	if err != nil {
		return fmt.Errorf("query client: %w", err)
	}
	defer qc.Close()

	table := "Quickstart_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := qc.ExecuteMgmt(ctx, database, fmt.Sprintf(
		".create table %s (Name: string, Score: long)", table), nil); err != nil {
		return fmt.Errorf("create table: %w", err)
	}
	// Clean up, also when a step below fails.
	defer func() {
		_, dropErr := qc.ExecuteMgmt(ctx, database, ".drop table "+table, nil)
		if dropErr != nil {
			dropErr = fmt.Errorf("drop table %s: %w", table, dropErr)
		}
		err = errors.Join(err, dropErr)
	}()

	ic, err := ingestclient.NewDirectIngestClient(clusterURL, ingestOpts...)
	if err != nil {
		return fmt.Errorf("ingest client: %w", err)
	}
	defer ic.Close()

	rows := strings.NewReader(`[{"Name":"alice","Score":10},{"Name":"bob","Score":20}]`)
	src := source.NewStreamSource(rows, source.IngestionFormatJSON, source.SourceOptions{})
	if _, err := ic.IngestStream(ctx, database, table, src, ingestclient.IngestOptions{}); err != nil {
		return fmt.Errorf("ingest: %w", err)
	}

	// The client gzips data by default. This batch is gzipped already, say by an upstream
	// producer, so declare it on the source: the client then sends it unchanged instead of
	// compressing it twice.
	gzipped, err := gzipJSON(`[{"Name":"carol","Score":30}]`)
	if err != nil {
		return fmt.Errorf("gzip: %w", err)
	}
	src = source.NewStreamSource(bytes.NewReader(gzipped), source.IngestionFormatJSON,
		source.SourceOptions{Compression: source.CompressionGZip})
	if _, err := ic.IngestStream(ctx, database, table, src, ingestclient.IngestOptions{}); err != nil {
		return fmt.Errorf("ingest gzipped: %w", err)
	}

	res, err := qc.ExecuteQuery(ctx, database, fmt.Sprintf("%s | order by Score desc", table), nil)
	if err != nil {
		return fmt.Errorf("query: %w", err)
	}

	// A getter returns nil for a null cell, so a missing value is not mistaken for 0 or "".
	type scored struct {
		Name  *string
		Score *int64
	}
	names := queryclient.MapRows(res.PrimaryResult(), func(r queryclient.Row) scored {
		name, _ := r.GetString("Name")
		score, _ := r.GetLong("Score")
		return scored{Name: name, Score: score}
	})
	for _, s := range names {
		fmt.Printf("%s: %s\n", orNull(s.Name), orNull(s.Score))
	}

	// A parameter: a value never becomes part of the query text.
	props := (&queryclient.ClientRequestProperties{}).SetParameter("minScore", 15)
	res, err = qc.ExecuteQuery(ctx, database, fmt.Sprintf(
		"declare query_parameters(minScore:long); %s | where Score >= minScore | count", table), props)
	if err != nil {
		return fmt.Errorf("query with a parameter: %w", err)
	}
	count, err := res.PrimaryResult().Row(0).GetLong("Count")
	if err != nil {
		return fmt.Errorf("read Count: %w", err)
	}
	fmt.Println("score >= 15:", orNull(count))

	// Early acknowledgement: answers queued once the data is committed, maybe before the rows are
	// visible. It matters for a table with a unique key.
	src = source.NewStreamSource(strings.NewReader(`[{"Name":"dave","Score":40}]`), source.IngestionFormatJSON,
		source.SourceOptions{})
	early, err := ic.IngestStream(ctx, database, table, src, ingestclient.IngestOptions{AckBeforePublication: true})
	if err != nil {
		return fmt.Errorf("ingest with early acknowledgement: %w", err)
	}
	fmt.Println("early acknowledgement:", early.SubmissionStatus)

	// A failed call says whether to send it again. A missing table will not appear on a retry.
	_, missing := qc.ExecuteQuery(ctx, database, "NoSuchTable_quickstart | take 1", nil)
	fmt.Println("missing table:", describe(missing))
	return nil
}

// describe says what a failed call tells you without reading its message: where it failed, the status
// of the answer that carried it (0 when none did) and whether sending it again can succeed. The same
// Error matches a failed query, management, streaming or ingest call.
func describe(err error) string {
	var f queryclient.Error
	if !errors.As(err, &f) {
		return fmt.Sprintf("not a failed call of the SDK (your cancellation, or your token provider): %v", err)
	}
	advice := "stop and fix the request"
	if !f.Permanent() {
		advice = "worth sending again later"
	}
	return fmt.Sprintf("%s origin, status %d, request %s: %s", f.Origin(), f.HTTPStatus(), f.ClientRequestID(), advice)
}

// gzipJSON stands in for data that arrives already compressed.
func gzipJSON(rows string) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(rows)); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func requireEnv(name string) string {
	v := os.Getenv(name)
	if v == "" {
		log.Fatalf("%s must be set", name)
	}
	return v
}

func envOrDefault(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// orNull formats a nullable cell value, or "null".
func orNull[T any](p *T) string {
	if p == nil {
		return "null"
	}
	return fmt.Sprint(*p)
}

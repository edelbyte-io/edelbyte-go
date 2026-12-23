package e2e

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/ingestclient"
	"go.edelbyte.io/sdk/queryclient"
)

// clusterURL returns the test cluster URL or skips the test when not configured.
func clusterURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("EDELBYTE_CLUSTER_URL")
	if u == "" {
		t.Skip("EDELBYTE_CLUSTER_URL not set — skipping integration tests")
	}
	return u
}

func testDB() string {
	if db := os.Getenv("EDELBYTE_DATABASE"); db != "" {
		return db
	}
	return "e2e"
}

// newClients builds an ingest client and a query client for testing.
func newClients(t *testing.T) (*ingestclient.DirectIngestClient, *queryclient.V2QueryClient) {
	t.Helper()
	url := clusterURL(t)
	token := os.Getenv("EDELBYTE_TOKEN")

	var ingestOpts []ingestclient.ClientOption
	if token != "" {
		ingestOpts = append(ingestOpts, ingestclient.WithToken(token))
	}
	directClient, err := ingestclient.NewDirectIngestClient(url, ingestOpts...)
	if err != nil {
		t.Fatalf("create ingest client: %v", err)
	}
	t.Cleanup(func() { _ = directClient.Close() })

	queryOpts := []queryclient.ClientOption{}
	if token != "" {
		queryOpts = append(queryOpts, queryclient.WithToken(token))
	}
	qc, err := queryclient.New(url, queryOpts...)
	if err != nil {
		t.Fatalf("create query client: %v", err)
	}
	t.Cleanup(func() { _ = qc.Close() })

	return directClient, qc
}

// uniqueTable returns a table name scoped to this test run.
func uniqueTable(t *testing.T, base string) string {
	return strings.ToLower(fmt.Sprintf("%s_%x", base, time.Now().UnixNano()))
}

type row struct {
	ID   int64
	Name string
}

// createTable runs .create table and registers cleanup to drop it.
func createTable(t *testing.T, ctx context.Context, qc *queryclient.V2QueryClient, name string) {
	t.Helper()
	if _, err := qc.ExecuteMgmt(ctx, testDB(), fmt.Sprintf(".create table %s (id: long, name: string)", name), nil); err != nil {
		t.Fatalf("create table %s: %v", name, err)
	}
	t.Cleanup(func() {
		qc.ExecuteMgmt(context.Background(), testDB(), fmt.Sprintf(".drop table %s ifexists", name), nil) //nolint:errcheck
	})
}

// queryRows fetches all rows from table ordered by id.
func queryRows(t *testing.T, ctx context.Context, qc *queryclient.V2QueryClient, table string) []row {
	t.Helper()
	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | order by id asc", table), nil)
	if err != nil {
		t.Fatalf("query %s: %v", table, err)
	}
	tbl := res.PrimaryResult()
	if tbl == nil {
		return nil
	}
	var rows []row
	for i := 0; i < tbl.RowCount(); i++ {
		qr := tbl.Row(i)
		var r row
		r.ID = val(qr.GetLong("id"))
		r.Name = val(qr.GetString("name"))
		rows = append(rows, r)
	}
	return rows
}

func rowCount(t *testing.T, ctx context.Context, qc *queryclient.V2QueryClient, table string) int64 {
	t.Helper()
	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | count", table), nil)
	if err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	tbl := res.PrimaryResult()
	if tbl == nil || tbl.RowCount() == 0 {
		return 0
	}
	cols := tbl.ColumnNames()
	if len(cols) == 0 {
		return 0
	}
	count := val(tbl.Row(0).GetLong(cols[0]))
	return count
}

// ── Happy-path tests ───────────────────────────────────────────────────────

func TestStreamIngest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		format            source.IngestionFormat
		data              string
		ignoreFirstRecord bool
		want              []row
	}{
		{
			name:   "json",
			format: source.IngestionFormatJSON,
			data:   `[{"id":1,"name":"alice"},{"id":2,"name":"bob"},{"id":3,"name":"charlie"}]`,
			want:   []row{{1, "alice"}, {2, "bob"}, {3, "charlie"}},
		},
		{
			name:   "csv",
			format: source.IngestionFormatCSV,
			data:   "1,alice\n2,bob\n3,charlie",
			want:   []row{{1, "alice"}, {2, "bob"}, {3, "charlie"}},
		},
		{
			name:              "csv_with_headers",
			format:            source.IngestionFormatCSV,
			data:              "id,name\n1,alice\n2,bob\n3,charlie",
			ignoreFirstRecord: true,
			want:              []row{{1, "alice"}, {2, "bob"}, {3, "charlie"}},
		},
		{
			name:   "tsv",
			format: source.IngestionFormatTSV,
			data:   "1\talice\n2\tbob\n3\tcharlie",
			want:   []row{{1, "alice"}, {2, "bob"}, {3, "charlie"}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			directClient, qc := newClients(t)
			tbl := uniqueTable(t, tc.name)
			createTable(t, ctx, qc, tbl)

			opts := ingestclient.IngestOptions{IgnoreFirstRecord: tc.ignoreFirstRecord}

			src := source.NewStreamSource(strings.NewReader(tc.data), tc.format, source.SourceOptions{})
			if _, err := directClient.IngestStream(ctx, testDB(), tbl, src, opts); err != nil {
				t.Fatalf("ingest: %v", err)
			}

			if rows := queryRows(t, ctx, qc, tbl); !rowsEqual(rows, tc.want) {
				t.Errorf("got %v, want %v", rows, tc.want)
			}
		})
	}
}

func TestFileSourceIngest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		format            source.IngestionFormat
		ext               string
		data              string
		compressed        bool
		ignoreFirstRecord bool
		want              []row
	}{
		{
			name:   "json",
			format: source.IngestionFormatJSON,
			ext:    ".json",
			data:   `[{"id":1,"name":"alice"},{"id":2,"name":"bob"}]`,
			want:   []row{{1, "alice"}, {2, "bob"}},
		},
		{
			name:       "json_compressed",
			format:     source.IngestionFormatJSON,
			ext:        ".json.gz",
			data:       `[{"id":1,"name":"alice"},{"id":2,"name":"bob"}]`,
			compressed: true,
			want:       []row{{1, "alice"}, {2, "bob"}},
		},
		{
			name:   "csv",
			format: source.IngestionFormatCSV,
			ext:    ".csv",
			data:   "1,alice\n2,bob\n3,charlie",
			want:   []row{{1, "alice"}, {2, "bob"}, {3, "charlie"}},
		},
		{
			name:       "csv_compressed",
			format:     source.IngestionFormatCSV,
			ext:        ".csv.gz",
			data:       "1,alice\n2,bob\n3,charlie",
			compressed: true,
			want:       []row{{1, "alice"}, {2, "bob"}, {3, "charlie"}},
		},
		{
			name:              "csv_headers_compressed",
			format:            source.IngestionFormatCSV,
			ext:               ".csv.gz",
			data:              "id,name\n1,alice\n2,bob\n3,charlie",
			compressed:        true,
			ignoreFirstRecord: true,
			want:              []row{{1, "alice"}, {2, "bob"}, {3, "charlie"}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			directClient, qc := newClients(t)
			tbl := uniqueTable(t, tc.name)
			createTable(t, ctx, qc, tbl)

			f, err := os.CreateTemp("", "ingest-*"+tc.ext)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Remove(f.Name()) })

			if tc.compressed {
				gzw := gzip.NewWriter(f)
				if _, err := gzw.Write([]byte(tc.data)); err != nil {
					t.Fatal(err)
				}
				if err := gzw.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := f.WriteString(tc.data); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}

			opts := ingestclient.IngestOptions{IgnoreFirstRecord: tc.ignoreFirstRecord}

			if _, err := directClient.IngestStream(ctx, testDB(), tbl, source.NewFileSource(f.Name(), tc.format, source.SourceOptions{}), opts); err != nil {
				t.Fatalf("ingest: %v", err)
			}

			if rows := queryRows(t, ctx, qc, tbl); !rowsEqual(rows, tc.want) {
				t.Errorf("got %v, want %v", rows, tc.want)
			}
		})
	}
}

// TestBSONIngest ingests the shared BSON fixture (two documents) as a file and reads the rows back.
// conformanceFile walks up from the package directory to the conformance/ folder, which sits at a different depth in
// this repository and in a checkout of the SDK alone.
func conformanceFile(t *testing.T, rel string) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "conformance", "manifest.json")); err == nil {
			return filepath.Join(dir, "conformance", filepath.FromSlash(rel))
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no conformance/manifest.json above the package directory")
		}
		dir = parent
	}
}

func TestBSONIngest(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	directClient, qc := newClients(t)
	tbl := uniqueTable(t, "bson")
	if _, err := qc.ExecuteMgmt(ctx, testDB(), fmt.Sprintf(".create table %s (Name: string, Age: long, Score: real)", tbl), nil); err != nil {
		t.Fatalf("create table %s: %v", tbl, err)
	}
	t.Cleanup(func() {
		qc.ExecuteMgmt(context.Background(), testDB(), fmt.Sprintf(".drop table %s ifexists", tbl), nil) //nolint:errcheck
	})

	src := source.NewFileSource(conformanceFile(t, "fixtures/ingest/sample.bson"), source.IngestionFormatBson, source.SourceOptions{})
	if _, err := directClient.IngestStream(ctx, testDB(), tbl, src, ingestclient.IngestOptions{}); err != nil {
		t.Fatalf("ingest: %v", err)
	}

	res, err := qc.ExecuteQuery(ctx, testDB(), fmt.Sprintf("%s | order by Name asc", tbl), nil)
	if err != nil {
		t.Fatalf("query %s: %v", tbl, err)
	}
	pr := res.PrimaryResult()
	if pr == nil {
		t.Fatal("no primary result")
	}
	type bsonRow struct {
		Name  string
		Age   int64
		Score float64
	}
	var got []bsonRow
	for i := 0; i < pr.RowCount(); i++ {
		qr := pr.Row(i)
		var r bsonRow
		r.Name = val(qr.GetString("Name"))
		r.Age = val(qr.GetLong("Age"))
		r.Score = val(qr.GetDouble("Score"))
		got = append(got, r)
	}
	want := []bsonRow{{"alpha", 30, 1.5}, {"bravo", 25, 2.75}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestSequentialIngests(t *testing.T) {
	ctx := context.Background()
	directClient, qc := newClients(t)
	tbl := uniqueTable(t, "accum")
	createTable(t, ctx, qc, tbl)

	batch := `[{"id":1,"name":"a"},{"id":2,"name":"b"},{"id":3,"name":"c"}]`
	if _, err := directClient.IngestStream(ctx, testDB(), tbl, source.NewStreamSource(strings.NewReader(batch), source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{}); err != nil {
		t.Fatalf("first ingest: %v", err)
	}
	if _, err := directClient.IngestStream(ctx, testDB(), tbl, source.NewStreamSource(strings.NewReader(batch), source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{}); err != nil {
		t.Fatalf("second ingest: %v", err)
	}

	if n := rowCount(t, ctx, qc, tbl); n != 6 {
		t.Errorf("expected 6 rows after two ingests, got %d", n)
	}
}

// ── Error cases ────────────────────────────────────────────────────────────

func TestIngestUnknownTable(t *testing.T) {
	ctx := context.Background()
	directClient, _ := newClients(t)

	_, err := directClient.IngestStream(ctx, testDB(), "NoSuchTable99999",
		source.NewStreamSource(strings.NewReader(`[{"id":1}]`), source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ie *ingestclient.IngestError
	if !errorAs(err, &ie) || ie.StatusCode != 404 {
		t.Errorf("expected IngestError with status 404, got %v", err)
	}
	// A missing table will not appear on a retry: the failure is the service's and permanent.
	if ie != nil && (!ie.Permanent() || ie.Origin() != ingestclient.OriginService || ie.ErrorCode() != "") {
		t.Errorf("permanent=%v origin=%s code=%q, want permanent, service, no code: %v", ie.Permanent(), ie.Origin(), ie.ErrorCode(), err)
	}
}

func TestIngestUnknownDatabase(t *testing.T) {
	ctx := context.Background()
	url := clusterURL(t)
	token := os.Getenv("EDELBYTE_TOKEN")

	var opts []ingestclient.ClientOption
	if token != "" {
		opts = append(opts, ingestclient.WithToken(token))
	}
	badDB, err := ingestclient.NewDirectIngestClient(url, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer badDB.Close()

	_, err = badDB.IngestStream(ctx, "NoSuchDatabase99999", "sometable",
		source.NewStreamSource(strings.NewReader(`[{"id":1}]`), source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ie *ingestclient.IngestError
	// Authorization is evaluated before the database is resolved: an identity without rights
	// on a nonexistent database gets 403 (does not disclose existence); privileged ones get 404.
	if !errorAs(err, &ie) || (ie.StatusCode != 404 && ie.StatusCode != 403) {
		t.Errorf("expected IngestError with status 403 or 404, got %v", err)
	}
}

func TestIngestEmptyPayload(t *testing.T) {
	ctx := context.Background()
	directClient, qc := newClients(t)
	tbl := uniqueTable(t, "empty")
	createTable(t, ctx, qc, tbl)

	_, err := directClient.IngestStream(ctx, testDB(), tbl,
		source.NewStreamSource(bytes.NewReader(nil), source.IngestionFormatJSON, source.SourceOptions{}), ingestclient.IngestOptions{})
	if err == nil {
		t.Fatal("expected error for empty payload, got nil")
	}
	// The SDK refuses an empty payload before sending: the client origin, no status, no request id.
	var ie *ingestclient.IngestError
	if !errorAs(err, &ie) || ie.StatusCode != 0 || ie.Origin() != ingestclient.OriginClient || !ie.Permanent() || ie.RequestID != "" {
		t.Errorf("expected a permanent client-origin refusal with no status, got %v", err)
	}
}

// ── Helpers ────────────────────────────────────────────────────────────────

func rowsEqual(got, want []row) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func errorAs(err error, target any) bool {
	switch t := target.(type) {
	case **ingestclient.IngestError:
		if ie, ok := err.(*ingestclient.IngestError); ok {
			*t = ie
			return true
		}
	}
	return false
}

// val returns the value of a getter call, panicking on an error or a null cell: these tests read
// columns that hold data.
func val[T any](p *T, err error) T {
	if err != nil {
		panic(err)
	}
	if p == nil {
		panic("unexpected null cell")
	}
	return *p
}

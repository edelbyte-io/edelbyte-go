package queryclient

// Conformance tests for QUERY-1 through QUERY-7.
// Each test loads the canonical fixture from conformance/fixtures/query/ and asserts
// the parsed result model equals the expected values in conformance/manifest.json.
// Only the HTTP transport is mocked; the real parser/result model is exercised.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

// findConformanceDir walks up from the directory of this test file until it finds
// a directory that contains conformance/manifest.json, then returns that
// conformance/ sub-path.
func findConformanceDir(t *testing.T) string {
	t.Helper()
	// Start at the directory of this source file (resolved at compile time via os.Getwd
	// won't work reliably; we walk up from the module root using go test's working dir,
	// which is set to the package directory).
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("findConformanceDir: getwd: %v", err)
	}
	for {
		candidate := filepath.Join(dir, "conformance", "manifest.json")
		if _, err := os.Stat(candidate); err == nil {
			return filepath.Join(dir, "conformance")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatalf("findConformanceDir: could not locate conformance/manifest.json by walking up from %q", dir)
	return ""
}

// conformanceManifest is the top-level shape of conformance/manifest.json.
type conformanceManifest struct {
	Query         map[string]queryScenario `json:"query"`
	Ingest        interface{}              `json:"ingest"`
	EngineBounded engineBounded            `json:"engineBounded"`
}

type engineBounded struct {
	FormatsAllowed         []string `json:"ingestionFormatsAllowed"`
	FormatsBlockedExamples []string `json:"ingestionFormatsBlockedExamples"`
	CompressionAllowed     []string `json:"compressionAllowed"`
	CompressionForbidden   []string `json:"compressionForbidden"`
}

type queryScenario struct {
	Fixture       string         `json:"fixture"`
	PrimaryResult *primaryResult `json:"primaryResult"`
	PrimaryTable  *primaryResult `json:"primaryTable"`
}

type primaryResult struct {
	TableName   string                       `json:"tableName"`
	TableKind   string                       `json:"tableKind"`
	RowCount    int                          `json:"rowCount"`
	ColumnNames []string                     `json:"columnNames"`
	ColumnTypes []string                     `json:"columnTypes"`
	Rows        []map[string]cellExpectation `json:"rows"`
}

type cellExpectation struct {
	Type        string      `json:"type"`
	Value       interface{} `json:"value"`
	Iso         string      `json:"iso"`
	EpochMillis *int64      `json:"epochMillis"`
	Raw         string      `json:"raw"`
	TotalMillis *int64      `json:"totalMillis"`
	JSON        interface{} `json:"json"`
}

// loadManifest loads and parses conformance/manifest.json.
func loadManifest(t *testing.T, conformanceDir string) conformanceManifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(conformanceDir, "manifest.json"))
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	var m conformanceManifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	return m
}

// loadFixture reads a fixture file relative to the conformance directory.
func loadFixture(t *testing.T, conformanceDir, relPath string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(conformanceDir, relPath))
	if err != nil {
		t.Fatalf("load fixture %q: %v", relPath, err)
	}
	return data
}

// mockClient builds a V2QueryClient backed by an http.Client whose transport
// always returns the given body bytes as a 200 JSON response.
func mockClient(t *testing.T, body []byte) *V2QueryClient {
	t.Helper()
	transport := &staticRoundTripper{body: body}
	hc := &http.Client{Transport: transport}
	c, err := New("http://localhost:8080", WithHTTPClient(hc))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

type staticRoundTripper struct{ body []byte }

func (f *staticRoundTripper) RoundTrip(_ *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(f.body)),
	}, nil
}

// capturingRoundTripper records each outgoing request body then returns a static response.
type capturingRoundTripper struct {
	body     []byte
	requests []*http.Request
	bodies   [][]byte
}

func (c *capturingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	var bodyBytes []byte
	if req.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		if err != nil {
			return nil, fmt.Errorf("capturingRoundTripper: read body: %w", err)
		}
		req.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	}
	c.requests = append(c.requests, req)
	c.bodies = append(c.bodies, bodyBytes)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(c.body)),
	}, nil
}

// mockClientCapturing builds a V2QueryClient whose outgoing requests are captured.
func mockClientCapturing(t *testing.T, body []byte, opts ...ClientOption) (*V2QueryClient, *capturingRoundTripper) {
	t.Helper()
	cap := &capturingRoundTripper{body: body}
	hc := &http.Client{Transport: cap}
	c, err := New("http://localhost:8080", append([]ClientOption{WithHTTPClient(hc)}, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c, cap
}

// assertRowAgainstManifest checks every cell of the given row against the manifest expectations.
func assertRowAgainstManifest(t *testing.T, row Row, expectations map[string]cellExpectation) {
	t.Helper()
	for col, exp := range expectations {
		switch exp.Type {
		case "string":
			got, err := row.GetString(col)
			if err != nil {
				t.Errorf("row.GetString(%q): %v", col, err)
				continue
			}
			want := ""
			if exp.Value != nil {
				want = fmt.Sprintf("%v", exp.Value)
			}
			if got == nil || *got != want {
				t.Errorf("col %q: GetString = %v, want %q", col, got, want)
			}
		case "long":
			got, err := row.GetLong(col)
			if err != nil {
				t.Errorf("row.GetLong(%q): %v", col, err)
				continue
			}
			var want int64
			switch v := exp.Value.(type) {
			case float64:
				want = int64(v)
			case int64:
				want = v
			}
			if got == nil || *got != want {
				t.Errorf("col %q: GetLong = %v, want %d", col, got, want)
			}
		case "real":
			got, err := row.GetDouble(col)
			if err != nil {
				t.Errorf("row.GetDouble(%q): %v", col, err)
				continue
			}
			var want float64
			if v, ok := exp.Value.(float64); ok {
				want = v
			}
			if got == nil || *got != want {
				t.Errorf("col %q: GetDouble = %v, want %f", col, got, want)
			}
		case "bool":
			got, err := row.GetBool(col)
			if err != nil {
				t.Errorf("row.GetBool(%q): %v", col, err)
				continue
			}
			want, _ := exp.Value.(bool)
			if got == nil || *got != want {
				t.Errorf("col %q: GetBool = %v, want %v", col, got, want)
			}
		case "datetime":
			got, err := row.GetInstant(col)
			if err != nil {
				t.Errorf("row.GetInstant(%q): %v", col, err)
				continue
			}
			if got == nil {
				t.Errorf("col %q: GetInstant = nil, want a value", col)
				continue
			}
			if exp.EpochMillis != nil {
				gotMillis := got.UnixMilli()
				if gotMillis != *exp.EpochMillis {
					t.Errorf("col %q: GetInstant().UnixMilli() = %d, want %d", col, gotMillis, *exp.EpochMillis)
				}
			}
		case "timespan":
			got, err := row.GetDuration(col)
			if err != nil {
				t.Errorf("row.GetDuration(%q): %v", col, err)
				continue
			}
			if got == nil {
				t.Errorf("col %q: GetDuration = nil, want a value", col)
				continue
			}
			if exp.TotalMillis != nil {
				gotMillis := got.Milliseconds()
				if gotMillis != *exp.TotalMillis {
					t.Errorf("col %q: GetDuration().Milliseconds() = %d, want %d", col, gotMillis, *exp.TotalMillis)
				}
			}
		case "guid":
			got, err := row.GetString(col)
			if err != nil {
				t.Errorf("row.GetString(%q) (guid): %v", col, err)
				continue
			}
			want := fmt.Sprintf("%v", exp.Value)
			if got == nil || *got != want {
				t.Errorf("col %q: GetString (guid) = %v, want %q", col, got, want)
			}
		case "dynamic":
			raw, err := row.GetRawJSON(col)
			if err != nil {
				t.Errorf("row.GetRawJSON(%q): %v", col, err)
				continue
			}
			// Compare by re-marshaling the expected JSON value.
			wantBytes, err := json.Marshal(exp.JSON)
			if err != nil {
				t.Errorf("col %q: marshal expected dynamic: %v", col, err)
				continue
			}
			var gotParsed, wantParsed interface{}
			_ = json.Unmarshal(raw, &gotParsed)
			_ = json.Unmarshal(wantBytes, &wantParsed)
			gotNorm, _ := json.Marshal(gotParsed)
			wantNorm, _ := json.Marshal(wantParsed)
			if string(gotNorm) != string(wantNorm) {
				t.Errorf("col %q: dynamic = %s, want %s", col, gotNorm, wantNorm)
			}
		case "null":
			isNull, err := row.IsNull(col)
			if err != nil {
				t.Errorf("row.IsNull(%q): %v", col, err)
				continue
			}
			if !isNull {
				t.Errorf("col %q: IsNull = false, want true", col)
			}
			// QUERY-3: the typed getter yields the language's null, not a default.
			if got, err := row.GetString(col); err != nil || got != nil {
				t.Errorf("col %q: GetString on a null cell = (%v, %v), want (nil, nil)", col, got, err)
			}
		default:
			t.Errorf("col %q: unknown manifest type %q", col, exp.Type)
		}
	}
}

// ---- QUERY-1 / QUERY-2 / QUERY-3 / QUERY-4 / QUERY-5 ----

// TestConformance_QUERY1_to_5 exercises the v2_primary_result fixture end-to-end:
// parse, TOC-aware primary result selection, typed accessors, null cell, datetime/timespan.
func TestConformance_QUERY1_to_5(t *testing.T) {
	conformanceDir := findConformanceDir(t)
	manifest := loadManifest(t, conformanceDir)

	scenario := manifest.Query["v2_primary_result"]
	if scenario.PrimaryResult == nil {
		t.Fatal("manifest v2_primary_result.primaryResult missing")
	}
	pr := scenario.PrimaryResult

	fixtureBytes := loadFixture(t, conformanceDir, scenario.Fixture)
	c := mockClient(t, fixtureBytes)

	result, err := c.ExecuteQuery(context.Background(), "Samples", "Events | take 2", nil)
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}

	// QUERY-1: 2 rows, 9 columns
	table := result.PrimaryResult()
	if table == nil {
		t.Fatal("PrimaryResult() returned nil")
	}

	// QUERY-5: correct table selected when multiple tables present (TOC / TableKind)
	if pr.TableName != "" && table.Name() != pr.TableName {
		t.Errorf("table name = %q, want %q", table.Name(), pr.TableName)
	}
	if table.RowCount() != pr.RowCount {
		t.Fatalf("RowCount = %d, want %d", table.RowCount(), pr.RowCount)
	}
	if len(pr.ColumnNames) > 0 {
		got := table.ColumnNames()
		if len(got) != len(pr.ColumnNames) {
			t.Fatalf("ColumnNames len = %d, want %d", len(got), len(pr.ColumnNames))
		}
		for i, name := range pr.ColumnNames {
			if got[i] != name {
				t.Errorf("column[%d] = %q, want %q", i, got[i], name)
			}
		}
	}

	// QUERY-2, QUERY-3, QUERY-4: typed getters for every cell in every row
	for rowIdx, rowExp := range pr.Rows {
		row := table.Row(rowIdx)
		t.Run(fmt.Sprintf("row%d", rowIdx), func(t *testing.T) {
			assertRowAgainstManifest(t, row, rowExp)
		})
	}
}

// ---- QUERY-6 ----

// TestConformance_QUERY6_Parameterized checks that the parameterized fixture parses
// to 1 row and that the outgoing request body carried properties.Parameters with the
// supplied query parameter (engine reads parameters from the request body).
func TestConformance_QUERY6_Parameterized(t *testing.T) {
	conformanceDir := findConformanceDir(t)
	manifest := loadManifest(t, conformanceDir)

	scenario := manifest.Query["v2_parameterized_result"]
	if scenario.PrimaryResult == nil {
		t.Fatal("manifest v2_parameterized_result.primaryResult missing")
	}
	pr := scenario.PrimaryResult

	fixtureBytes := loadFixture(t, conformanceDir, scenario.Fixture)
	c, cap := mockClientCapturing(t, fixtureBytes)

	result, err := c.ExecuteQuery(context.Background(), "Samples", scenario.Fixture,
		(&ClientRequestProperties{}).SetParameter("city", "ATLANTIC SOUTH"))
	if err != nil {
		t.Fatalf("ExecuteQuery (parameterized): %v", err)
	}

	// C3: assert the OUTGOING request body carried properties.Parameters.
	if len(cap.bodies) == 0 {
		t.Fatal("no outgoing request captured")
	}
	reqBody := cap.bodies[0]
	var reqEnvelope struct {
		Properties *struct {
			Parameters map[string]json.RawMessage `json:"Parameters"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(reqBody, &reqEnvelope); err != nil {
		t.Fatalf("unmarshal outgoing request body: %v (body: %s)", err, reqBody)
	}
	if reqEnvelope.Properties == nil {
		t.Fatal("outgoing request body missing 'properties' field")
	}
	if len(reqEnvelope.Properties.Parameters) == 0 {
		t.Fatal("outgoing request body properties.Parameters is empty; query parameter was not sent")
	}
	if _, ok := reqEnvelope.Properties.Parameters["city"]; !ok {
		t.Fatalf("outgoing request body properties.Parameters missing 'city' key; got keys: %v",
			func() []string {
				keys := make([]string, 0, len(reqEnvelope.Properties.Parameters))
				for k := range reqEnvelope.Properties.Parameters {
					keys = append(keys, k)
				}
				return keys
			}())
	}

	table := result.PrimaryResult()
	if table == nil {
		t.Fatal("PrimaryResult() returned nil")
	}
	if table.RowCount() != pr.RowCount {
		t.Fatalf("RowCount = %d, want %d", table.RowCount(), pr.RowCount)
	}
	for rowIdx, rowExp := range pr.Rows {
		row := table.Row(rowIdx)
		t.Run(fmt.Sprintf("row%d", rowIdx), func(t *testing.T) {
			assertRowAgainstManifest(t, row, rowExp)
		})
	}
}

// ---- QUERY-7 ----

// TestConformance_QUERY7_V1Mgmt checks that the v1 management fixture parses correctly:
// 2 rows, 4 columns, null DocString in row 1.
func TestConformance_QUERY7_V1Mgmt(t *testing.T) {
	conformanceDir := findConformanceDir(t)
	manifest := loadManifest(t, conformanceDir)

	scenario := manifest.Query["v1_mgmt_show_tables"]
	if scenario.PrimaryTable == nil {
		t.Fatal("manifest v1_mgmt_show_tables.primaryTable missing")
	}
	pt := scenario.PrimaryTable

	fixtureBytes := loadFixture(t, conformanceDir, scenario.Fixture)

	// The management endpoint returns v1 Tables response; mock it directly.
	c := mockClient(t, fixtureBytes)
	// ExecuteMgmt calls the management endpoint — but our mock returns the same body.
	// We directly parse the v1 fixture through ExecuteMgmt.
	result, err := c.ExecuteMgmt(context.Background(), "Samples", ".show tables", nil)
	if err != nil {
		t.Fatalf("ExecuteMgmt: %v", err)
	}

	table := result.PrimaryResult()
	if table == nil {
		t.Fatal("PrimaryResult() returned nil")
	}
	if table.RowCount() != pt.RowCount {
		t.Fatalf("RowCount = %d, want %d", table.RowCount(), pt.RowCount)
	}
	if len(pt.ColumnNames) > 0 {
		got := table.ColumnNames()
		if len(got) != len(pt.ColumnNames) {
			t.Fatalf("ColumnNames len = %d, want %d", len(got), len(pt.ColumnNames))
		}
		for i, name := range pt.ColumnNames {
			if got[i] != name {
				t.Errorf("column[%d] = %q, want %q", i, got[i], name)
			}
		}
	}
	for rowIdx, rowExp := range pt.Rows {
		row := table.Row(rowIdx)
		t.Run(fmt.Sprintf("row%d", rowIdx), func(t *testing.T) {
			assertRowAgainstManifest(t, row, rowExp)
		})
	}
}

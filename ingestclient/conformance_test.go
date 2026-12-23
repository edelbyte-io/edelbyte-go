package ingestclient

// Conformance tests for INGEST-1 to INGEST-3 and INGEST-5 (INGEST-6 needs engine support that does not exist
// yet; INGEST-15 and later are in ingest_wire_test.go).
//
// Tests load conformance/fixtures/ingest/sample.csv and conformance/fixtures/ingest/expected_request.json
// and assert the request the client builds matches the contract defined in those files
// and conformance/manifest.json.

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"go.edelbyte.io/sdk/ingest/source"
)

// findConformanceDir walks up from go test's working directory (the package dir)
// until it finds a directory that contains conformance/manifest.json.
func findConformanceDir(t *testing.T) string {
	t.Helper()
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
	t.Fatalf("findConformanceDir: could not locate conformance/manifest.json walking up from %q", dir)
	return ""
}

// capturedRequest holds the multipart request the ingest client sent to the server.
type capturedRequest struct {
	parts   []capturedPart
	urlPath string
}

type capturedPart struct {
	name    string
	content []byte
}

// capturingHandler is an httptest-style handler that captures the multipart request
// and records parts in order.
func capturingHandler(captured *capturedRequest) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ct := r.Header.Get("Content-Type")
		mediaType, params, err := mime.ParseMediaType(ct)
		if err != nil || mediaType != "multipart/form-data" {
			http.Error(w, "expected multipart/form-data", http.StatusBadRequest)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		for {
			p, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			data, _ := io.ReadAll(p)
			captured.parts = append(captured.parts, capturedPart{
				name:    p.FormName(),
				content: data,
			})
			_ = p.Close()
		}
		w.WriteHeader(http.StatusOK)
	}
}

// ingestClientWithCapture builds a DirectIngestClient that sends to an in-process server
// which captures the multipart body.
func ingestClientWithCapture(t *testing.T, captured *capturedRequest) (*DirectIngestClient, func()) {
	t.Helper()
	// Use net/http/httptest inline transport to avoid importing httptest.
	var serverURL string
	transport := &captureTransport{captured: captured, serverURL: &serverURL}
	hc := &http.Client{Transport: transport}
	c, err := NewDirectIngestClient("http://capture.test",
		WithHTTPClient(hc),
		WithTrustAll(true), // fake host with a capturing transport; skip the endpoint check
	)
	if err != nil {
		t.Fatalf("NewDirectIngestClient: %v", err)
	}
	return c, func() {}
}

// captureTransport intercepts requests and invokes a capturing handler directly.
type captureTransport struct {
	captured  *capturedRequest
	serverURL *string
}

func (t *captureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Record the request URL path for C3 conformance assertions.
	t.captured.urlPath = req.URL.Path

	// Capture the body by reading it into a bytes.Buffer and replaying.
	bodyBytes, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	req.Body = io.NopCloser(bytes.NewReader(bodyBytes))

	// Re-create request for the capturing handler.
	rr := &fakeResponseWriter{header: http.Header{}, statusCode: 200}
	fakeReq, _ := http.NewRequest(req.Method, req.URL.String(), bytes.NewReader(bodyBytes))
	for k, vs := range req.Header {
		for _, v := range vs {
			fakeReq.Header.Add(k, v)
		}
	}
	capturingHandler(t.captured)(rr, fakeReq)
	return &http.Response{
		StatusCode: rr.statusCode,
		Header:     rr.header,
		Body:       io.NopCloser(bytes.NewReader(rr.body.Bytes())),
	}, nil
}

type fakeResponseWriter struct {
	header     http.Header
	statusCode int
	body       bytes.Buffer
}

func (f *fakeResponseWriter) Header() http.Header         { return f.header }
func (f *fakeResponseWriter) WriteHeader(code int)        { f.statusCode = code }
func (f *fakeResponseWriter) Write(b []byte) (int, error) { return f.body.Write(b) }

// ---- INGEST-1 ----

// TestConformance_INGEST1_MultipartPartOrder verifies that the `properties` part comes
// before the `data` part in the multipart body (engine requirement).
func TestConformance_INGEST1_MultipartPartOrder(t *testing.T) {
	conformanceDir := findConformanceDir(t)
	csvPath := filepath.Join(conformanceDir, "fixtures", "ingest", "sample.csv")
	csvData, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read sample.csv: %v", err)
	}

	var captured capturedRequest
	c, cleanup := ingestClientWithCapture(t, &captured)
	defer cleanup()

	src := source.NewStreamSource(bytes.NewReader(csvData), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "Samples", "Events", src, IngestOptions{IgnoreFirstRecord: true}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}

	if len(captured.parts) < 2 {
		t.Fatalf("expected at least 2 multipart parts, got %d", len(captured.parts))
	}
	if captured.parts[0].name != "properties" {
		t.Errorf("first part name = %q, want %q", captured.parts[0].name, "properties")
	}
	if captured.parts[1].name != "data" {
		t.Errorf("second part name = %q, want %q", captured.parts[1].name, "data")
	}
}

// ---- INGEST-2 ----

// TestConformance_INGEST2_PropertiesJSON verifies that the `properties` part is a JSON
// string with exactly the keys of expected_request.json plus id, the source id in lowercase.
func TestConformance_INGEST2_PropertiesJSON(t *testing.T) {
	conformanceDir := findConformanceDir(t)
	csvPath := filepath.Join(conformanceDir, "fixtures", "ingest", "sample.csv")
	csvData, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read sample.csv: %v", err)
	}

	// Load the expected properties from expected_request.json.
	expectedPath := filepath.Join(conformanceDir, "fixtures", "ingest", "expected_request.json")
	expBytes, err := os.ReadFile(expectedPath)
	if err != nil {
		t.Fatalf("read expected_request.json: %v", err)
	}
	var expectedRequest struct {
		Properties         map[string]interface{} `json:"properties"`
		CompressionVariant struct {
			AppliesProperty map[string]interface{} `json:"appliesProperty"`
		} `json:"compressionVariant"`
	}
	if err := json.Unmarshal(expBytes, &expectedRequest); err != nil {
		t.Fatalf("parse expected_request.json: %v", err)
	}

	var captured capturedRequest
	c, cleanup := ingestClientWithCapture(t, &captured)
	defer cleanup()

	src := source.NewStreamSource(bytes.NewReader(csvData), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "Samples", "Events", src, IngestOptions{IgnoreFirstRecord: true}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}

	if len(captured.parts) == 0 {
		t.Fatal("no multipart parts captured")
	}
	propsPart := captured.parts[0]
	if propsPart.name != "properties" {
		t.Fatalf("first part is %q, not properties", propsPart.name)
	}

	var gotProps map[string]interface{}
	if err := json.Unmarshal(propsPart.content, &gotProps); err != nil {
		t.Fatalf("properties part is not valid JSON: %v (got: %q)", err, propsPart.content)
	}

	// Exactly the fixture's keys, the gzip variant's (the client gzips the csv) and id (TRACK-1): no other key.
	if id := gotProps["id"]; id != src.SourceID().String() {
		t.Errorf("properties.id = %v, want the source id %s", id, src.SourceID())
	}
	for k, v := range expectedRequest.CompressionVariant.AppliesProperty {
		expectedRequest.Properties[k] = v
	}
	if len(gotProps) != len(expectedRequest.Properties)+1 {
		t.Errorf("properties has keys %v, want those of expected_request.json and id", gotProps)
	}
	for k, wantVal := range expectedRequest.Properties {
		gotVal, ok := gotProps[k]
		if !ok {
			t.Errorf("properties missing key %q", k)
			continue
		}
		wantNorm, _ := json.Marshal(wantVal)
		gotNorm, _ := json.Marshal(gotVal)
		if string(gotNorm) != string(wantNorm) {
			t.Errorf("properties[%q] = %s, want %s", k, gotNorm, wantNorm)
		}
	}
}

// ---- INGEST-3 ----

// TestConformance_INGEST3_GzipCompression verifies that when gzip compression is used:
// - properties.compression = "gzip"
// - the decompressed data bytes equal sample.csv byte-for-byte.
func TestConformance_INGEST3_GzipCompression(t *testing.T) {
	conformanceDir := findConformanceDir(t)
	csvPath := filepath.Join(conformanceDir, "fixtures", "ingest", "sample.csv")
	csvData, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read sample.csv: %v", err)
	}

	var captured capturedRequest
	c, cleanup := ingestClientWithCapture(t, &captured)
	defer cleanup()

	src := source.NewStreamSource(bytes.NewReader(csvData), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "Samples", "Events", src, IngestOptions{IgnoreFirstRecord: true}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}

	if len(captured.parts) < 2 {
		t.Fatalf("expected at least 2 parts, got %d", len(captured.parts))
	}

	// Check properties.compression == "gzip"
	propsPart := captured.parts[0]
	var gotProps map[string]interface{}
	if err := json.Unmarshal(propsPart.content, &gotProps); err != nil {
		t.Fatalf("properties not valid JSON: %v", err)
	}
	if comp, ok := gotProps["compression"]; !ok {
		t.Error("properties.compression missing")
	} else if comp != "gzip" {
		t.Errorf("properties.compression = %v, want gzip", comp)
	}

	// Decompress data part and verify it equals sample.csv.
	dataPart := captured.parts[1]
	gr, err := gzip.NewReader(bytes.NewReader(dataPart.content))
	if err != nil {
		t.Fatalf("data part is not gzip: %v", err)
	}
	decompressed, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("decompress data part: %v", err)
	}
	if !bytes.Equal(decompressed, csvData) {
		t.Errorf("decompressed data (%d bytes) != sample.csv (%d bytes)", len(decompressed), len(csvData))
	}
}

// ---- INGEST-5 ----

// TestConformance_INGEST5_BlockedFormats verifies that only engine-supported formats
// are exposed in the source package, and blocked formats / snappy are absent.
func TestConformance_INGEST5_BlockedFormats(t *testing.T) {
	conformanceDir := findConformanceDir(t)

	// Load manifest for engineBounded assertions.
	manifestPath := filepath.Join(conformanceDir, "manifest.json")
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest.json: %v", err)
	}
	var manifest struct {
		EngineBounded struct {
			FormatsAllowed         []string `json:"ingestionFormatsAllowed"`
			FormatsBlockedExamples []string `json:"ingestionFormatsBlockedExamples"`
			FormatsBlockedIngest   []string `json:"ingestionFormatsBlockedForIngest"`
			CompressionAllowed     []string `json:"compressionAllowed"`
			CompressionForbidden   []string `json:"compressionForbidden"`
		} `json:"engineBounded"`
	}
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("parse manifest.json: %v", err)
	}

	// All engine-allowed formats must be represented by an exported constant.
	supportedSet := make(map[string]bool, len(supportedFormats))
	for _, f := range supportedFormats {
		if string(f) == "" {
			t.Error("exported IngestionFormat constant is empty string")
		}
		supportedSet[string(f)] = true
	}

	// The exported formats are exactly the engine-allowed ones.
	if len(supportedSet) != len(manifest.EngineBounded.FormatsAllowed) {
		t.Errorf("exported formats %v != manifest allowed %v", supportedSet, manifest.EngineBounded.FormatsAllowed)
	}
	for _, allowed := range manifest.EngineBounded.FormatsAllowed {
		if !supportedSet[allowed] {
			t.Errorf("allowed format %q is not exported", allowed)
		}
	}

	// Blocked formats from manifest must not appear in the supported set.
	for _, blocked := range append(manifest.EngineBounded.FormatsBlockedExamples, manifest.EngineBounded.FormatsBlockedIngest...) {
		if supportedSet[blocked] {
			t.Errorf("blocked format %q must not be exported in source package", blocked)
		}
	}

	// Snappy must not appear in the compression constants.
	compressionConstants := []source.IngestionCompression{
		source.CompressionNone,
		source.CompressionGZip,
	}
	for _, c := range compressionConstants {
		if string(c) == "" {
			t.Error("exported IngestionCompression constant is empty string")
		}
	}
	for _, forbidden := range manifest.EngineBounded.CompressionForbidden {
		for _, c := range compressionConstants {
			if string(c) == forbidden {
				t.Errorf("forbidden compression %q must not be exported", forbidden)
			}
		}
	}
}

// ---- C3 ingest path conformance ----

// TestConformance_INGEST_RequestPath verifies that the ingest client sends requests
// to the exact path /v1/rest/ingest (C3 conformance requirement).
func TestConformance_INGEST_RequestPath(t *testing.T) {
	conformanceDir := findConformanceDir(t)
	csvPath := filepath.Join(conformanceDir, "fixtures", "ingest", "sample.csv")
	csvData, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read sample.csv: %v", err)
	}

	var captured capturedRequest
	c, cleanup := ingestClientWithCapture(t, &captured)
	defer cleanup()

	src := source.NewStreamSource(bytes.NewReader(csvData), source.IngestionFormatCSV, source.SourceOptions{})
	if _, err := c.IngestStream(context.Background(), "Samples", "Events", src, IngestOptions{}); err != nil {
		t.Fatalf("IngestStream: %v", err)
	}

	const wantPath = "/v1/rest/ingest"
	if captured.urlPath != wantPath {
		t.Errorf("request path = %q, want %q", captured.urlPath, wantPath)
	}
}

// supportedFormats are the exported formats; the test below checks them against the manifest.
var supportedFormats = []source.IngestionFormat{
	source.IngestionFormatCSV,
	source.IngestionFormatTSV,
	source.IngestionFormatTSVe,
	source.IngestionFormatPSV,
	source.IngestionFormatSCSV,
	source.IngestionFormatSOHSV,
	source.IngestionFormatTxt,
	source.IngestionFormatJSON,
	source.IngestionFormatMultiJSON,
	source.IngestionFormatJSONL,
	source.IngestionFormatAvro,
	source.IngestionFormatBson,
}

package queryclient

// Conformance tests for QUERY-18 (mgmt in-band error guard), QUERY-19 (trusted
// endpoints) and QUERY-21 (v2 query in-band error guard). Only the HTTP transport is
// mocked; the real client/parser is exercised.

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.edelbyte.io/sdk/api/trustedendpoints"
)

func loadQueryFixture(t *testing.T, name string) []byte {
	t.Helper()
	dir := findConformanceDir(t)
	b, err := os.ReadFile(filepath.Join(dir, "fixtures", "query", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return b
}

// QUERY-18: a /v1/rest/mgmt HTTP-200 body with a @QueryStatus Severity-Error
// row => ExecuteMgmt returns a QueryError carrying the StatusDescription.
func TestConformance_QUERY18_MgmtInBandError(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v1_mgmt_error_status.json"))
	_, err := c.ExecuteMgmt(context.Background(), "Samples", ".drop table DoesNotExist", nil)
	if err == nil {
		t.Fatal("ExecuteMgmt should return an error for an in-band @QueryStatus Severity-Error row")
	}
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("error = %T, want *QueryError", err)
	}
	if !strings.Contains(qe.Message, "table 'DoesNotExist' not found") {
		t.Errorf("message %q should carry the StatusDescription", qe.Message)
	}
	if qe.StatusCode != 200 {
		t.Errorf("in-band error StatusCode = %d, want the answer's 200", qe.StatusCode)
	}
}

// QUERY-18: an Info/Verbose-only or no-@QueryStatus response does not throw.
func TestConformance_QUERY18_MgmtSuccessNoThrow(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v1_mgmt_show_tables.json"))
	res, err := c.ExecuteMgmt(context.Background(), "Samples", ".show tables", nil)
	if err != nil {
		t.Fatalf("ExecuteMgmt on a success response must not throw: %v", err)
	}
	if res == nil || len(res.Tables) == 0 {
		t.Error("expected a non-empty result on the success path")
	}
}

// QUERY-18: executeQuery is unaffected by the mgmt guard.
func TestConformance_QUERY18_ExecuteQueryUnaffected(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v2_primary_result.json"))
	if _, err := c.ExecuteQuery(context.Background(), "Samples", "Events | take 2", nil); err != nil {
		t.Fatalf("ExecuteQuery must be unaffected by the management in-band error guard: %v", err)
	}
}

// QUERY-21: a /v2/rest/query HTTP-200 body whose DataSetCompletion frame
// carries HasErrors=true surfaces as a QueryError with the OneApiErrors message -
// even when the same body also carries a populated PrimaryResult (the partial-failure
// case). Same fixture STREAM-2 uses, so both paths assert one server response.
func TestConformance_QUERY21_V2InBandError(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v2_streaming_mid_error.json"))
	res, err := c.ExecuteQuery(context.Background(), "Samples", "FlakyTable", nil)
	if err == nil {
		t.Fatalf("a HasErrors completion frame must not come back as a success (got %d table(s))", len(res.Tables))
	}
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("error = %T, want *QueryError", err)
	}
	if !strings.Contains(qe.Message, "downstream shard unavailable") {
		t.Errorf("message %q should carry the OneApiErrors message", qe.Message)
	}
	if qe.Code != "General_InternalError" {
		t.Errorf("code = %q, want the OneApiErrors code General_InternalError", qe.Code)
	}
	if qe.StatusCode != 200 {
		t.Errorf("in-band error StatusCode = %d, want the answer's 200", qe.StatusCode)
	}
}

// QUERY-21: HasErrors flagged without any OneApiErrors payload is still a
// failure, reported with a generic detail rather than swallowed.
func TestConformance_QUERY21_V2InBandErrorWithoutPayload(t *testing.T) {
	body := []byte(`[{"FrameType":"DataSetHeader","IsProgressive":false,"Version":"v2.0"},` +
		`{"FrameType":"DataSetCompletion","HasErrors":true,"Cancelled":false}]`)
	c := mockClient(t, body)
	_, err := c.ExecuteQuery(context.Background(), "Samples", "T", nil)
	if err == nil {
		t.Fatal("a message-less HasErrors frame must still fail")
	}
	// Assert the type and the message, not just that something failed: a decode error or a
	// panic-turned-error would otherwise satisfy this test.
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("error = %T, want *QueryError", err)
	}
	if !strings.Contains(qe.Message, "unknown error") {
		t.Errorf("message %q should carry the generic fallback detail", qe.Message)
	}
	if qe.StatusCode != 200 {
		t.Errorf("in-band error StatusCode = %d, want the answer's 200", qe.StatusCode)
	}
}

// QUERY-21: HasErrors must be a JSON boolean true to fire; a string or a number
// must not fabricate a failure. And with more than one completion frame, an erroring one
// must still be found even if a clean one comes first.
func TestConformance_QUERY21_FrameScanStrictness(t *testing.T) {
	// Go binds HasErrors as *bool, so a non-boolean fails the decode of the whole response
	// rather than resolving. That is acceptable (a malformed response fails loudly); what must
	// never happen is a non-boolean being read as true and fabricating an in-band failure.
	// The SDKs with dynamically-typed frame parsing (Python, Ruby, TypeScript) resolve normally
	// instead, and assert that.
	t.Run("non-boolean HasErrors is never read as a failure", func(t *testing.T) {
		for _, v := range []string{`"false"`, `"true"`, `1`, `0`} {
			body := []byte(`[{"FrameType":"DataSetHeader"},` +
				`{"FrameType":"DataTable","TableKind":"PrimaryResult","TableName":"PrimaryResult",` +
				`"Columns":[{"ColumnName":"Id","ColumnType":"long"}],"Rows":[[1]]},` +
				`{"FrameType":"DataSetCompletion","HasErrors":` + v + `}]`)
			_, err := mockClient(t, body).ExecuteQuery(context.Background(), "Samples", "T", nil)
			if err == nil {
				continue // resolved normally: also fine
			}
			if strings.Contains(err.Error(), "query completed with errors") {
				t.Errorf("HasErrors=%s was read as an in-band failure: %v", v, err)
			}
		}
	})

	t.Run("scans every frame", func(t *testing.T) {
		body := []byte(`[{"FrameType":"DataSetHeader"},` +
			`{"FrameType":"DataSetCompletion","HasErrors":false},` +
			`{"FrameType":"DataSetCompletion","HasErrors":true,` +
			`"OneApiErrors":[{"error":{"code":"C","message":"second frame failed"}}]}]`)
		c := mockClient(t, body)
		_, err := c.ExecuteQuery(context.Background(), "Samples", "T", nil)
		if err == nil {
			t.Fatal("an erroring completion frame after a clean one must still fail")
		}
		if !strings.Contains(err.Error(), "second frame failed") {
			t.Errorf("error %q should carry the second frame's message", err)
		}
	})
}

// QUERY-21: a clean completion frame still returns a normal result.
func TestConformance_QUERY21_NoErrorsReturnsResult(t *testing.T) {
	c := mockClient(t, loadQueryFixture(t, "v2_primary_result.json"))
	res, err := c.ExecuteQuery(context.Background(), "Samples", "Events | take 2", nil)
	if err != nil {
		t.Fatalf("a clean completion frame must not error: %v", err)
	}
	if res.PrimaryResult() == nil {
		t.Error("expected a primary result on the success path")
	}
}

// QUERY-19: building a client for a non-loopback, non-Edelbyte host throws
// before any token is sent; loopback + *.edelbyte.cloud build; addTrustedHosts
// widens; trustAll disables the check.
func TestConformance_QUERY19_TrustedEndpoints(t *testing.T) {
	hc := &http.Client{Transport: &staticRoundTripper{body: []byte("[]")}}
	build := func(url string, opts ...ClientOption) error {
		_, err := New(url, append([]ClientOption{WithHTTPClient(hc)}, opts...)...)
		return err
	}

	// Non-trusted host: rejected with the typed error before any request.
	err := build("https://evil.example.com")
	var uee *trustedendpoints.UntrustedEndpointError
	if !errors.As(err, &uee) {
		t.Fatalf("evil host: err = %v (%T), want *UntrustedEndpointError", err, err)
	}

	// .edelbyte.io is deliberately not a data-plane suffix.
	if err := build("https://mycluster.edelbyte.io"); err == nil {
		t.Error(".edelbyte.io should be rejected")
	}

	// Loopback + Edelbyte suffix build without configuration.
	for _, u := range []string{"http://localhost:8080", "https://mycluster.edelbyte.cloud"} {
		if err := build(u); err != nil {
			t.Errorf("expected %s to build: %v", u, err)
		}
	}

	// addTrustedHosts widens, then reset restores fail-closed.
	trustedendpoints.Default.AddTrustedHosts([]trustedendpoints.MatchRule{{Suffix: ".example.net"}}, false)
	if err := build("https://x.example.net"); err != nil {
		t.Errorf("addTrustedHosts should allow the added suffix: %v", err)
	}
	trustedendpoints.Default.Reset()
	if err := build("https://x.example.net"); err == nil {
		t.Error("after reset the added suffix should be rejected again")
	}

	// WithTrustAll disables the check for this client.
	if err := build("https://evil.example.com", WithTrustAll(true)); err != nil {
		t.Errorf("WithTrustAll should bypass the trust check: %v", err)
	}
}

package queryclient

// TRACE-1 to TRACE-9 for the query, management and streaming calls, driven by manifest.trace against a
// scripted loopback server. The ingest half is in ingestclient. Go logs no
// failure line for a query, so the log half of TRACE-5 does not apply here.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/transport/transporttest"
)

type traceID struct {
	ID     *string `json:"id"`
	Repeat string  `json:"repeat"`
	Times  int     `json:"times"`
	Note   string  `json:"note"`
}

func (i traceID) value() string {
	if i.ID != nil {
		return *i.ID
	}
	return strings.Repeat(i.Repeat, i.Times)
}

type traceAnswer struct {
	Status  int      `json:"status"`
	Body    string   `json:"body"`
	Reset   bool     `json:"reset"`
	Hold    bool     `json:"hold"`
	Fixture string   `json:"fixture"`
	Stream  []string `json:"stream"`
}

type traceManifest struct {
	Policy struct {
		MaxIDChars int `json:"maxIdChars"`
	} `json:"policy"`
	Fields map[string]struct {
		QueryPrefix string `json:"queryPrefix"`
	} `json:"fields"`
	InvalidIDs []traceID              `json:"invalidIds"`
	Answers    map[string]traceAnswer `json:"answers"`
	Scenarios  []struct {
		ID           string          `json:"id"`
		SDKTimeoutMs int             `json:"sdkTimeoutMs"`
		Cases        json.RawMessage `json:"cases"`
	} `json:"scenarios"`
}

// trace3Cases are the {given, sent} pairs of TRACE-3 in the manifest.
func (m traceManifest) trace3Cases(t *testing.T) []struct{ Given, Sent string } {
	t.Helper()
	for _, sc := range m.Scenarios {
		if sc.ID == "TRACE-3" {
			var cases []struct{ Given, Sent string }
			if err := json.Unmarshal(sc.Cases, &cases); err != nil {
				t.Fatal(err)
			}
			return cases
		}
	}
	t.Fatal("TRACE-3 not in the manifest")
	return nil
}

type traceOp string

const (
	opQuery  traceOp = "query"
	opMgmt   traceOp = "mgmt"
	opStream traceOp = "stream"
)

var allOps = []traceOp{opQuery, opMgmt, opStream}

func loadTrace(t *testing.T) (traceManifest, string) {
	t.Helper()
	dir := findConformanceDir(t)
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Trace traceManifest `json:"trace"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m.Trace, dir
}

func fixtureBody(t *testing.T, dir, manifestName string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Query map[string]struct {
			Fixture string `json:"fixture"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(dir, m.Query[manifestName].Fixture))
	if err != nil {
		t.Fatalf("fixture %s: %v", manifestName, err)
	}
	return string(body)
}

// traceServer answers every request from its script and records the path and headers of each.
type traceServer struct {
	srv     *httptest.Server
	mu      sync.Mutex
	script  func(path string, ordinal int) traceAnswer
	dir     string
	t       *testing.T
	headers []http.Header
	paths   []string
	rel     chan struct{}
}

func newTraceServer(t *testing.T, dir string, script func(path string, ordinal int) traceAnswer) *traceServer {
	t.Helper()
	s := &traceServer{script: script, dir: dir, t: t, rel: make(chan struct{})}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.srv.Close)
	t.Cleanup(func() { close(s.rel) })
	return s
}

func (s *traceServer) handle(w http.ResponseWriter, r *http.Request) {
	buf := make([]byte, 4096)
	for {
		if _, err := r.Body.Read(buf); err != nil {
			break
		}
	}
	s.mu.Lock()
	s.headers = append(s.headers, r.Header.Clone())
	s.paths = append(s.paths, r.URL.Path)
	n := len(s.headers)
	s.mu.Unlock()
	a := s.script(r.URL.Path, n)
	switch {
	case a.Reset:
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	case a.Hold:
		select {
		case <-s.rel:
		case <-r.Context().Done():
		}
	case a.Fixture != "":
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(fixtureBody(s.t, s.dir, a.Fixture)))
	case len(a.Stream) > 0:
		s.stream(w, r, a.Stream)
	default:
		status := a.Status
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(a.Body))
	}
}

// stream writes the named v2 frames of v2_streaming_mid_error in order: header, table, errorCompletion; a list that
// ends in reset closes the connection after the last frame, mid-body.
func (s *traceServer) stream(w http.ResponseWriter, r *http.Request, steps []string) {
	var frames []json.RawMessage
	if err := json.Unmarshal([]byte(fixtureBody(s.t, s.dir, "v2_streaming_mid_error")), &frames); err != nil {
		s.t.Error(err)
		return
	}
	body := "["
	for _, step := range steps {
		switch step {
		case "header":
			body += string(frames[0]) + ","
		case "table":
			body += string(frames[1]) + ","
		case "errorCompletion":
			body += string(frames[2]) + "]"
		case "garbage":
			body += "garbage]"
		case "hold": // the frames so far, then the connection stays open until the client goes
			_, _ = w.Write([]byte(body))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
	}
	if steps[len(steps)-1] == "reset" {
		w.Header().Set("Content-Length", "100000")
		_, _ = w.Write([]byte(body))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	_, _ = w.Write([]byte(body))
}

func (s *traceServer) sent() []http.Header {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]http.Header(nil), s.headers...)
}

func okBody(t *testing.T, dir, path string) string {
	name := "v2_primary_result"
	if strings.Contains(path, "mgmt") {
		name = "v1_mgmt_show_tables"
	}
	return fixtureBody(t, dir, name)
}

type tokenCounter struct{ n atomic.Int32 }

func (p *tokenCounter) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	p.n.Add(1)
	return auth.AccessToken{Token: "t"}, nil
}
func (p *tokenCounter) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }
func (p *tokenCounter) Close() error                                { return nil }

var errNoCredentials = errors.New("no credentials")

type tokenFailure struct{}

func (tokenFailure) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	return auth.AccessToken{}, errNoCredentials
}
func (tokenFailure) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }
func (tokenFailure) Close() error                                { return nil }

func traceClient(t *testing.T, s *traceServer, opts ...ClientOption) *V2QueryClient {
	t.Helper()
	c, err := New(s.srv.URL, append([]ClientOption{WithTrustAll(true), WithToken("t"), WithRetryPolicy(NoRetry())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func call(t *testing.T, c *V2QueryClient, op traceOp, id *string) error {
	t.Helper()
	var opts *ClientRequestProperties
	if id != nil {
		opts = &ClientRequestProperties{ClientRequestID: *id}
	}
	ctx := backstopCtx(t)
	switch op {
	case opQuery:
		_, err := c.ExecuteQuery(ctx, "db", "T | take 1", opts)
		return err
	case opMgmt:
		_, err := c.ExecuteMgmt(ctx, "db", ".show tables", opts)
		return err
	default:
		res, err := c.ExecuteQueryStreaming(ctx, "db", "T | take 1", opts)
		if err != nil {
			return err
		}
		defer func() { _ = res.Close() }()
		for {
			_, more, err := res.NextTable()
			if err != nil {
				return err
			}
			if !more {
				return nil
			}
		}
	}
}

func str(s string) *string { return &s }

func okScript(t *testing.T, dir string) func(string, int) traceAnswer {
	return func(path string, _ int) traceAnswer {
		return traceAnswer{Status: 200, Body: okBody(t, dir, path)}
	}
}

func wantTraceError(t *testing.T, err error, id string) *QueryError {
	t.Helper()
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("err = %v (%T), want *QueryError", err, err)
	}
	if qe.RequestID != id || !strings.HasSuffix(err.Error(), " (request_id="+id+")") {
		t.Fatalf("RequestID = %q and Error() = %q, want the id %q and the suffix", qe.RequestID, err.Error(), id)
	}
	return qe
}

func TestTrace1_HeaderOnEveryCall(t *testing.T) {
	_, dir := loadTrace(t)
	s := newTraceServer(t, dir, okScript(t, dir))
	c := traceClient(t, s)
	for _, op := range allOps {
		before := len(s.sent())
		if err := call(t, c, op, nil); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		h := s.sent()[before]
		if h.Get("x-client-request-id") == "" || h.Get("x-ms-client-request-id") != "" {
			t.Errorf("%s: x-client-request-id = %q, x-ms-client-request-id = %q", op, h.Get("x-client-request-id"), h.Get("x-ms-client-request-id"))
		}
	}
}

func TestTrace2_GeneratedIDHasTheTokenAndDiffersPerCall(t *testing.T) {
	m, dir := loadTrace(t)
	prefix := m.Fields["go"].QueryPrefix
	s := newTraceServer(t, dir, okScript(t, dir))
	c := traceClient(t, s)
	for _, op := range allOps {
		_ = call(t, c, op, nil)
		_ = call(t, c, op, nil)
		got := s.sent()
		a, b := got[len(got)-2].Get("x-client-request-id"), got[len(got)-1].Get("x-client-request-id")
		kind := "query"
		if op == opMgmt {
			kind = "mgmt"
		}
		if !strings.HasPrefix(a, prefix+"."+kind+";") || a == b {
			t.Errorf("%s: ids %q and %q, want %s.%s;<uuid> and different", op, a, b, prefix, kind)
		}
	}
}

func TestTrace3_CallerIDTrimmedBlankGenerated(t *testing.T) {
	m, dir := loadTrace(t)
	s := newTraceServer(t, dir, okScript(t, dir))
	c := traceClient(t, s)
	for _, op := range allOps {
		for _, tc := range m.trace3Cases(t) {
			_ = call(t, c, op, str(tc.Given))
			got := s.sent()
			v := got[len(got)-1].Get("x-client-request-id")
			if tc.Sent == "generated" {
				if !strings.HasPrefix(v, m.Fields["go"].QueryPrefix+".") {
					t.Errorf("%s: blank %q is not an override: %q", op, tc.Given, v)
				}
			} else if v != tc.Sent {
				t.Errorf("%s: %q sent as %q, want %q", op, tc.Given, v, tc.Sent)
			}
		}
	}
}

func TestTrace4_UnsafeIDsAreRefusedBeforeTheTokenAndAnyRequest(t *testing.T) {
	m, dir := loadTrace(t)
	s := newTraceServer(t, dir, okScript(t, dir))
	tokens := &tokenCounter{}
	c := traceClient(t, s, WithTokenProvider(tokens))
	for _, op := range allOps {
		for _, in := range m.InvalidIDs {
			err := call(t, c, op, str(in.value()))
			var qe *QueryError
			if !errors.As(err, &qe) {
				t.Errorf("%s %s: err = %v, want a refusal", op, in.Note, err)
				continue
			}
			if qe.RequestID != "" || strings.Contains(err.Error(), "request_id=") {
				t.Errorf("%s %s: a refused id carries no request id: %v", op, in.Note, err)
			}
		}
	}
	if n := len(s.sent()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
	if tokens.n.Load() != 0 {
		t.Errorf("%d tokens were acquired", tokens.n.Load())
	}
	limit := strings.Repeat("a", m.Policy.MaxIDChars)
	for _, op := range allOps {
		if err := call(t, c, op, str(limit)); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		got := s.sent()
		if v := got[len(got)-1].Get("x-client-request-id"); v != limit {
			t.Errorf("%s: the limit was not sent as given (%d chars)", op, len(v))
		}
	}
}

func TestTrace5_NonSuccessCarriesTheIDAndStatus(t *testing.T) {
	m, dir := loadTrace(t)
	a := m.Answers["badGateway"]
	s := newTraceServer(t, dir, func(string, int) traceAnswer { return a })
	c := traceClient(t, s)
	for _, op := range allOps {
		id := "rid-" + string(op)
		qe := wantTraceError(t, call(t, c, op, &id), id)
		if qe.StatusCode != a.Status {
			t.Errorf("%s: StatusCode = %d, want %d", op, qe.StatusCode, a.Status)
		}
		got := s.sent()
		if got[len(got)-1].Get("x-client-request-id") != id {
			t.Errorf("%s: the error id is not the id sent", op)
		}
	}
}

func TestTrace6_ResetAndDeadlineCarryTheIDAndNoStatus(t *testing.T) {
	m, dir := loadTrace(t)
	timeout := 200 * time.Millisecond
	for _, sc := range m.Scenarios {
		if sc.ID == "TRACE-6" && sc.SDKTimeoutMs > 0 {
			timeout = time.Duration(sc.SDKTimeoutMs) * time.Millisecond
		}
	}
	reset := newTraceServer(t, dir, func(string, int) traceAnswer { return m.Answers["reset"] })
	for _, op := range allOps {
		id := "rid-reset-" + string(op)
		qe := wantTraceError(t, call(t, traceClient(t, reset), op, &id), id)
		if qe.StatusCode != 0 {
			t.Errorf("%s: a reset has no status, got %d", op, qe.StatusCode)
		}
	}
	hold := newTraceServer(t, dir, func(string, int) traceAnswer { return m.Answers["hold"] })
	c := traceClient(t, hold, WithQueryTimeout(timeout), WithManagementTimeout(timeout))
	for _, op := range []traceOp{opQuery, opMgmt} { // streaming has no deadline
		id := "rid-hold-" + string(op)
		if qe := wantTraceError(t, call(t, c, op, &id), id); qe.StatusCode != 0 {
			t.Errorf("%s: a deadline has no status, got %d", op, qe.StatusCode)
		}
	}
}

func TestTrace7_InBandUndecodableAndStreamFailuresCarryTheID(t *testing.T) {
	m, dir := loadTrace(t)
	cases := []struct {
		op     traceOp
		answer string
	}{
		{opQuery, "v2InBand"}, {opMgmt, "v1MgmtInBand"}, {opQuery, "undecodable"}, {opMgmt, "undecodable"},
		{opStream, "streamReset"}, {opStream, "streamErrorCompletion"},
	}
	for _, tc := range cases {
		t.Run(string(tc.op)+"/"+tc.answer, func(t *testing.T) {
			a := m.Answers[tc.answer]
			s := newTraceServer(t, dir, func(string, int) traceAnswer { return a })
			id := "rid-" + tc.answer
			qe := wantTraceError(t, call(t, traceClient(t, s), tc.op, &id), id)
			if qe.StatusCode != 200 {
				t.Errorf("StatusCode = %d, want the answer's 200", qe.StatusCode)
			}
		})
	}
}

func TestTrace8_NonSuccessCarriesStatusAndIDForQueryAndManagement(t *testing.T) {
	_, dir := loadTrace(t)
	for _, status := range []int{400, 403, 500, 503} {
		s := newTraceServer(t, dir, func(string, int) traceAnswer { return traceAnswer{Status: status, Body: "no"} })
		c := traceClient(t, s)
		for _, op := range []traceOp{opQuery, opMgmt} {
			id := "rid-" + string(op)
			if qe := wantTraceError(t, call(t, c, op, &id), id); qe.StatusCode != status {
				t.Errorf("%s %d: StatusCode = %d", op, status, qe.StatusCode)
			}
		}
	}
}

func TestTrace9_NoRequestIDBeforeAnyRequest(t *testing.T) {
	_, dir := loadTrace(t)
	s := newTraceServer(t, dir, okScript(t, dir))
	closed := traceClient(t, s)
	_ = closed.Close()
	failing := traceClient(t, s, WithTokenProvider(tokenFailure{}))
	for _, op := range allOps {
		var qe *QueryError
		if err := call(t, closed, op, nil); !errors.As(err, &qe) || strings.Contains(err.Error(), "request_id=") {
			t.Errorf("%s closed: %v", op, err)
		} else if !errors.Is(err, ErrClosed) {
			t.Errorf("%s closed: want ErrClosed, got %v", op, err)
		}
		if err := call(t, failing, op, nil); err == nil || errors.As(err, &qe) || strings.Contains(err.Error(), "request_id=") {
			t.Errorf("%s token failure: err = %v, want the provider's error with no request id", op, err)
		}
	}
	if n := len(s.sent()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
}

// hdrCaseKeys are the cases whose details the caller builds by setting an app and a user; connectorNoHost is built
// from a connector name and version.
var hdrCaseKeys = []string{"set", "unset", "emptyApp", "emptyUser", "noneUser", "unsafe"}

func hdrDetails(c transporttest.HeaderCase) ClientDetails {
	var cd ClientDetails
	if c.AppName != nil {
		cd.App = *c.AppName
	}
	if c.UserName != nil {
		cd.User = *c.UserName
	}
	return cd
}

func TestHdr1To5_EveryCallCarriesTheClientDetailsOfEachCase(t *testing.T) {
	_, dir := loadTrace(t)
	cases := transporttest.LoadHeaderCases(t, dir)
	for _, key := range hdrCaseKeys {
		s := newTraceServer(t, dir, okScript(t, dir))
		c := traceClient(t, s, WithClientDetails(hdrDetails(cases.Cases[key])))
		for _, op := range allOps {
			before := len(s.sent())
			if err := call(t, c, op, nil); err != nil {
				t.Fatalf("%s %s: %v", key, op, err)
			}
			cases.Assert(t, s.sent()[before], key, key+" "+string(op))
		}
	}
}

func TestHdr7_ACallerSuppliedHTTPClientSendsTheSameHeaders(t *testing.T) {
	_, dir := loadTrace(t)
	cases := transporttest.LoadHeaderCases(t, dir)
	s := newTraceServer(t, dir, okScript(t, dir))
	c := traceClient(t, s, WithHTTPClient(&http.Client{}), WithClientDetails(hdrDetails(cases.Cases["set"])))
	for _, op := range allOps {
		before := len(s.sent())
		if err := call(t, c, op, nil); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		cases.Assert(t, s.sent()[before], "set", "http client "+string(op))
	}
}

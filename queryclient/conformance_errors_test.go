package queryclient

// ERR-1 to ERR-10 for the query, management and streaming calls, driven by manifest.errors against the
// scripted loopback server (the trace harness of
// conformance_trace_test.go). The ingest half is in ingestclient.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/wire"
)

type errAnswer struct {
	Status  int      `json:"status"`
	Body    string   `json:"body"`
	Fixture string   `json:"fixture"`
	Stream  []string `json:"stream"`
	Hold    bool     `json:"hold"`
	TLS     string   `json:"tls"`
	Host    string   `json:"host"`
}

type errCase struct {
	Ops                    []string                   `json:"ops"`
	Answer                 string                     `json:"answer"`
	SDKTimeoutMs           int                        `json:"sdkTimeoutMs"`
	CloseClientAfterAnswer bool                       `json:"closeClientAfterAnswer"`
	Expect                 map[string]json.RawMessage `json:"expect"`
}

type errScenario struct {
	ID      string                     `json:"id"`
	Ops     []string                   `json:"ops"`
	Cases   []errCase                  `json:"cases"`
	Answers []string                   `json:"answers"`
	Expect  map[string]json.RawMessage `json:"expect"`
	// FalseIsVerdict replaces the expect of one answer for the SDKs that read @permanent: false as the verdict.
	FalseIsVerdict struct {
		Ported []string                   `json:"ported"`
		Answer string                     `json:"answer"`
		Expect map[string]json.RawMessage `json:"expect"`
	} `json:"falseIsVerdict"`
}

type errManifest struct {
	Ported    []string             `json:"ported"`
	Answers   map[string]errAnswer `json:"answers"`
	Scenarios []errScenario        `json:"scenarios"`
}

func loadErrors(t *testing.T) (errManifest, string) {
	t.Helper()
	dir := findConformanceDir(t)
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Errors errManifest `json:"errors"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(m.Errors.Ported, "go") {
		t.Fatal("go must be in manifest.errors.ported: the refusal and in-band statuses these tests expect are its branch")
	}
	return m.Errors, dir
}

func (m errManifest) scenario(t *testing.T, id string) errScenario {
	t.Helper()
	for _, s := range m.Scenarios {
		if s.ID == id {
			return s
		}
	}
	t.Fatalf("%s is not in manifest.errors", id)
	return errScenario{}
}

// scripted is the answer of the manifest as the trace server plays it: an errors answer reads its fixture file
// (relative to fixtures/), a trace answer is the trace server's own.
func (m errManifest) scripted(t *testing.T, dir, name string) traceAnswer {
	t.Helper()
	if a, ok := m.Answers[name]; ok {
		body := a.Body
		if a.Fixture != "" {
			raw, err := os.ReadFile(filepath.Join(dir, "fixtures", a.Fixture))
			if err != nil {
				t.Fatal(err)
			}
			body = string(raw)
		}
		return traceAnswer{Status: a.Status, Body: body, Stream: a.Stream, Hold: a.Hold}
	}
	tm, _ := loadTrace(t)
	a, ok := tm.Answers[name]
	if !ok {
		t.Fatalf("answer %q is in neither manifest.errors nor manifest.trace", name)
	}
	return a
}

// failureOf is the error as the base: what a caller gets with one errors.As, whatever the call kind.
func failureOf(t *testing.T, err error) Error {
	t.Helper()
	var f Error
	if !errors.As(err, &f) {
		t.Fatalf("err = %v (%T), want an Error", err, err)
	}
	// The invariants of every failure the SDK raises.
	switch f.Origin() {
	case OriginService:
		if f.HTTPStatus() == 0 {
			t.Errorf("service origin without a status: %v", err)
		}
	case OriginClient:
		if f.HTTPStatus() != 0 || f.ClientRequestID() != "" {
			t.Errorf("client origin with status %d and request id %q: %v", f.HTTPStatus(), f.ClientRequestID(), err)
		}
	}
	return f
}

// checkExpect compares the fields an expect block names; a missing key is not checked.
func checkExpect(t *testing.T, err error, expect map[string]json.RawMessage) {
	t.Helper()
	f := failureOf(t, err)
	for key, raw := range expect {
		var want any
		_ = json.Unmarshal(raw, &want)
		switch key {
		case "permanent":
			if f.Permanent() != want.(bool) {
				t.Errorf("Permanent() = %v, want %v: %v", f.Permanent(), want, err)
			}
		case "statusCode":
			wantStatus := 0
			if n, ok := want.(float64); ok {
				wantStatus = int(n)
			}
			if f.HTTPStatus() != wantStatus {
				t.Errorf("HTTPStatus() = %d, want %d: %v", f.HTTPStatus(), wantStatus, err)
			}
		case "errorCode":
			wantCode, _ := want.(string)
			if f.ErrorCode() != wantCode {
				t.Errorf("ErrorCode() = %q, want %q: %v", f.ErrorCode(), wantCode, err)
			}
		case "origin":
			if !strings.EqualFold(string(f.Origin()), want.(string)) {
				t.Errorf("Origin() = %s, want %s: %v", f.Origin(), want, err)
			}
		case "requestId":
			if want == nil && f.ClientRequestID() != "" {
				t.Errorf("ClientRequestID() = %q, want none: %v", f.ClientRequestID(), err)
			}
		case "messageContains":
			if !strings.Contains(err.Error(), want.(string)) {
				t.Errorf("message %q does not contain %q", err.Error(), want)
			}
		case "authorizationReceived", "requests": // checked where the scenario has a server to ask
		default:
			t.Errorf("expect key %q is not handled by this test", key)
		}
	}
}

func hasOp(ops []string, op traceOp) bool { return slices.Contains(ops, string(op)) }

// opsOf is the query-side ops of a case, falling back to the scenario's.
func opsOf(s errScenario, c errCase) []traceOp {
	ops := c.Ops
	if len(ops) == 0 {
		ops = s.Ops
	}
	var out []traceOp
	for _, op := range allOps {
		if hasOp(ops, op) {
			out = append(out, op)
		}
	}
	return out
}

// runCases plays every case of a scenario for the ops this module has, each on a fresh server and client.
func runCases(t *testing.T, id string, play func(t *testing.T, m errManifest, dir string, op traceOp, c errCase) error) {
	t.Helper()
	m, dir := loadErrors(t)
	s := m.scenario(t, id)
	for _, c := range s.Cases {
		for _, op := range opsOf(s, c) {
			t.Run(c.Answer+"/"+string(op), func(t *testing.T) {
				checkExpect(t, play(t, m, dir, op, c), c.Expect)
			})
		}
	}
}

// answered plays one scripted answer on one call.
func answered(t *testing.T, m errManifest, dir string, op traceOp, c errCase, opts ...ClientOption) error {
	t.Helper()
	a := m.scripted(t, dir, c.Answer)
	s := newTraceServer(t, dir, func(string, int) traceAnswer { return a })
	if c.SDKTimeoutMs > 0 {
		d := time.Duration(c.SDKTimeoutMs) * time.Millisecond
		opts = append(opts, WithQueryTimeout(d), WithManagementTimeout(d))
	}
	id := "rid-" + c.Answer
	err := call(t, traceClient(t, s, opts...), op, &id)
	// Every failure after a send names the request it was sent with, an .ingest into error included.
	if f := failureOf(t, err); f.ClientRequestID() != id {
		t.Errorf("ClientRequestID() = %q, want %q: %v", f.ClientRequestID(), id, err)
	}
	return err
}

func TestERR1_EveryFailingCallRaisesTheBase(t *testing.T) {
	m, dir := loadErrors(t)
	for _, name := range m.scenario(t, "ERR-1").Answers {
		for _, op := range allOps {
			t.Run(name+"/"+string(op), func(t *testing.T) {
				err := answered(t, m, dir, op, errCase{Answer: name})
				failureOf(t, err)
				var qe *QueryError // the existing type still matches
				if !errors.As(err, &qe) {
					t.Fatalf("err = %v, want it to match *QueryError as before", err)
				}
			})
		}
	}
}

func TestERR1_ACallersCancellationIsNotTheBase(t *testing.T) {
	m, dir := loadErrors(t)
	for _, op := range allOps {
		t.Run(string(op), func(t *testing.T) {
			// Before the token and any request.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			hold := newTraceServer(t, dir, func(string, int) traceAnswer { return m.scripted(t, dir, "hold") })
			c := traceClient(t, hold)
			err := callCtx(ctx, c, op)
			var f Error
			if errors.As(err, &f) || !errors.Is(err, context.Canceled) {
				t.Errorf("before sending: err = %v, want a plain cancellation", err)
			}
			// While the request is sent: the server holds it.
			ctx, cancel = context.WithCancel(context.Background())
			time.AfterFunc(100*time.Millisecond, cancel)
			err = callCtx(ctx, c, op)
			if errors.As(err, &f) || !errors.Is(err, context.Canceled) {
				t.Errorf("while sending: err = %v, want a plain cancellation", err)
			}
		})
	}
}

// callCtx is call with the caller's own context.
func callCtx(ctx context.Context, c *V2QueryClient, op traceOp) error {
	switch op {
	case opQuery:
		_, err := c.ExecuteQuery(ctx, "db", "T | take 1", nil)
		return err
	case opMgmt:
		_, err := c.ExecuteMgmt(ctx, "db", ".show tables", nil)
		return err
	}
	res, err := c.ExecuteQueryStreaming(ctx, "db", "T | take 1", nil)
	if err != nil {
		return err
	}
	defer func() { _ = res.Close() }()
	for {
		if _, more, err := res.NextTable(); err != nil || !more {
			return err
		}
	}
}

func TestERR2_TransportFailures(t *testing.T) {
	m, dir := loadErrors(t)
	s := m.scenario(t, "ERR-2")
	for _, c := range s.Cases {
		for _, op := range opsOf(s, c) {
			t.Run(c.Answer+"/"+string(op), func(t *testing.T) {
				var err error
				switch {
				case strings.HasPrefix(c.Answer, "tls"):
					tlsFailure(t, m.Answers[c.Answer].TLS, c, op)
					return
				case c.Answer == "dnsFailure":
					// No proxy: one in the environment answers a name that does not resolve, and that is not this case.
					direct := &http.Client{Transport: &http.Transport{Proxy: nil}}
					cl, e := New("http://"+m.Answers[c.Answer].Host+":1", WithTrustAll(true), WithRetryPolicy(NoRetry()), WithToken("t"),
						WithHTTPClient(direct))
					if e != nil {
						t.Fatal(e)
					}
					t.Cleanup(func() { _ = cl.Close() })
					err = call(t, cl, op, nil)
				case c.Answer == "closedDuringCall":
					err = closedWhileHeld(t, dir, m, op)
				case c.CloseClientAfterAnswer:
					err = closedAfterAnswer(t, dir, m, c, op)
				default:
					if c.Answer == "hold" && op == opStream {
						t.Skip("streaming has no deadline")
					}
					err = answered(t, m, dir, op, c)
				}
				checkExpect(t, err, c.Expect)
			})
		}
	}
}

// tlsFailure plays a TLS case. The server must never see a request: no Authorization header reaches it.
func tlsFailure(t *testing.T, kind string, c errCase, op traceOp) {
	t.Helper()
	var requests atomic.Int32
	var url string
	hc := &http.Client{}
	switch kind {
	case "selfSigned", "otherHost":
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1) }))
		t.Cleanup(srv.Close)
		url = srv.URL
		if kind == "otherHost" {
			// The client trusts the certificate, so only the host name check rejects it: it is valid for 127.0.0.1.
			hc = srv.Client()
			url = strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
		}
	case "handshakeReset":
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		go func() {
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				_, _ = conn.Read(make([]byte, 1))
				_ = conn.Close()
			}
		}()
		url = "https://" + l.Addr().String()
	}
	cl, err := New(url, WithTrustAll(true), WithRetryPolicy(NoRetry()), WithToken("t"), WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	got := call(t, cl, op, nil)
	checkExpect(t, got, c.Expect)
	if requests.Load() != 0 {
		t.Errorf("the server received %d requests: the token must not leave on a failed handshake", requests.Load())
	}
}

// closedWhileHeld closes the client while the server holds the request.
func closedWhileHeld(t *testing.T, dir string, m errManifest, op traceOp) error {
	t.Helper()
	a := m.scripted(t, dir, "closedDuringCall")
	s := newTraceServer(t, dir, func(string, int) traceAnswer { return a })
	c := traceClient(t, s)
	go func() {
		for deadline := time.Now().Add(10 * time.Second); len(s.sent()) == 0 && time.Now().Before(deadline); {
			time.Sleep(5 * time.Millisecond)
		}
		_ = c.Close()
	}()
	id := "rid-closed"
	err := call(t, c, op, &id)
	if f := failureOf(t, err); f.ClientRequestID() != id {
		t.Errorf("ClientRequestID() = %q, want the id the call was sent with, %q", f.ClientRequestID(), id)
	}
	return err
}

// completeThenClose returns each answer whole, then closes the client: the call has a complete answer to classify.
type completeThenClose struct {
	next http.RoundTripper
	c    **V2QueryClient
}

func (r completeThenClose) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(strings.NewReader(string(body)))
	_ = (*r.c).Close()
	return resp, nil
}

// closedAfterAnswer closes the client once the answer is whole: the failure keeps the engine's classification.
func closedAfterAnswer(t *testing.T, dir string, m errManifest, c errCase, op traceOp) error {
	t.Helper()
	a := m.scripted(t, dir, c.Answer)
	s := newTraceServer(t, dir, func(string, int) traceAnswer { return a })
	var cl *V2QueryClient
	hc := &http.Client{Transport: completeThenClose{next: http.DefaultTransport, c: &cl}}
	cl = traceClient(t, s, WithHTTPClient(hc))
	return call(t, cl, op, nil)
}

func TestERR3_EveryStatusOfTheRule(t *testing.T) {
	runCases(t, "ERR-3", func(t *testing.T, m errManifest, dir string, op traceOp, c errCase) error {
		return answered(t, m, dir, op, c)
	})
}

func TestERR4_ThePermanentMissingTableProbe(t *testing.T) {
	runCases(t, "ERR-4", func(t *testing.T, m errManifest, dir string, op traceOp, c errCase) error {
		return answered(t, m, dir, op, c)
	})
}

func TestERR5_InBandManagementError(t *testing.T) {
	runCases(t, "ERR-5", func(t *testing.T, m errManifest, dir string, op traceOp, c errCase) error {
		return answered(t, m, dir, op, c)
	})
}

func TestERR6_IngestIntoThatCommittedNothing(t *testing.T) {
	runCases(t, "ERR-6", func(t *testing.T, m errManifest, dir string, op traceOp, c errCase) error {
		return answered(t, m, dir, op, c)
	})
}

func TestERR7_V2InBandVerdicts(t *testing.T) {
	m, dir := loadErrors(t)
	s := m.scenario(t, "ERR-7")
	if !slices.Contains(s.FalseIsVerdict.Ported, "go") {
		t.Fatal("go must be in falseIsVerdict.ported")
	}
	for _, c := range s.Cases {
		if c.Answer == s.FalseIsVerdict.Answer {
			c.Expect = s.FalseIsVerdict.Expect
		}
		for _, op := range []traceOp{opQuery, opStream} {
			t.Run(c.Answer+"/"+string(op), func(t *testing.T) {
				checkExpect(t, answered(t, m, dir, op, c), c.Expect)
			})
		}
	}
}

// The engine's flag is the verdict as sent, and it beats the code Throttled.
func TestERR7_TheFlagIsTheVerdictAsSent(t *testing.T) {
	for _, tc := range []struct {
		code      string
		permanent *bool
		want      *bool
	}{
		{"General_BadRequest", new(true), new(true)},
		{"General_BadRequest", new(false), new(false)},
		{"General_BadRequest", nil, nil},
		{"Throttled", nil, new(false)},
		{"Throttled", new(true), new(true)},
	} {
		if got := inBandVerdict(tc.code, tc.permanent); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("inBandVerdict(%q, %v) = %v, want %v", tc.code, tc.permanent, got, tc.want)
		}
	}
}

// The verdict is the first error's flag, with a code or not.
func TestERR7_TheFirstErrorDecides(t *testing.T) {
	envs := []wire.ErrorEnvelope{{Error: &wire.ErrorDetail{Message: "x", Permanent: new(true)}}, {Error: &wire.ErrorDetail{Code: "Throttled"}}}
	if qe := inBandV2Error("", envs, "rid", true); !qe.Permanent() || qe.ErrorCode() != "Throttled" {
		t.Errorf("permanent = %v, code = %q, want the first error's flag and the first code", qe.Permanent(), qe.ErrorCode())
	}
	envs = []wire.ErrorEnvelope{{Error: &wire.ErrorDetail{Message: "x", Permanent: new(false)}}}
	if inBandV2Error("", envs, "rid", true).Permanent() {
		t.Error("a false flag without a code was dropped")
	}
}

func TestERR8_RefusalsBeforeSending(t *testing.T) {
	m, dir := loadErrors(t)
	expect := m.scenario(t, "ERR-8").Expect
	s := newTraceServer(t, dir, okScript(t, dir))
	tm, _ := loadTrace(t)
	closed := traceClient(t, s)
	_ = closed.Close()
	for _, op := range allOps {
		t.Run("closedClientQuery/"+string(op), func(t *testing.T) { checkExpect(t, call(t, closed, op, nil), expect) })
		t.Run("invalidRequestId/"+string(op), func(t *testing.T) {
			id := tm.InvalidIDs[0].value()
			checkExpect(t, call(t, traceClient(t, s), op, &id), expect)
		})
	}
	for name, url := range map[string]string{
		"untrustedHost": "https://untrusted.example.com",
		"plaintextHttp": "http://cluster.edelbyte.cloud",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(url, WithToken("t"))
			checkExpect(t, err, expect)
		})
	}
	if n := len(s.sent()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
}

// ERR-9 (messages and logged lines unchanged) is held by the trace tests, TRACE-5 to TRACE-9, which run with go in
// manifest.errors.ported: they pin every message and suffix, and no query failure is logged.

func TestERR10_ATokenProviderFailureIsTheProvidersOwn(t *testing.T) {
	m, _ := loadErrors(t)
	var unwrapped map[string]json.RawMessage
	_ = json.Unmarshal(m.scenario(t, "ERR-10").Expect["unwrapped"], &unwrapped)
	if string(unwrapped["go"]) != "true" {
		t.Fatalf("manifest.errors says go %s: this test expects the provider's own error on every call kind", unwrapped["go"])
	}
	_, dir := loadTrace(t)
	s := newTraceServer(t, dir, okScript(t, dir))
	c := traceClient(t, s, WithTokenProvider(tokenFailure{}))
	for _, op := range allOps {
		var f Error
		if err := call(t, c, op, nil); err == nil || errors.As(err, &f) || !errors.Is(err, errNoCredentials) {
			t.Errorf("%s: err = %v, want the provider's own error, not the base", op, err)
		}
	}
	if n := len(s.sent()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
}

// ERR-9: no message gained a status or a code. An in-band error has status 200 and keeps its text; the streaming
// error never carried the engine's code in Code, and still does not.
func TestERR9_MessagesStayAsTheyWere(t *testing.T) {
	m, dir := loadErrors(t)
	for _, tc := range []struct {
		op       traceOp
		answer   string
		contains string
		absent   string
	}{
		{opQuery, "v2PermanentFalse", "(code=General_BadRequest)", "status="},
		{opStream, "v2PermanentFalse", "streaming query completed with errors", "code="},
		{opMgmt, "probeP2", "Table not found", "status="},
		{opQuery, "status500", "status=500)", "(status=200)"},
	} {
		t.Run(tc.answer+"/"+string(tc.op), func(t *testing.T) {
			err := answered(t, m, dir, tc.op, errCase{Answer: tc.answer})
			if !strings.Contains(err.Error(), tc.contains) || strings.Contains(err.Error(), tc.absent) {
				t.Errorf("message %q, want it to contain %q and not %q", err.Error(), tc.contains, tc.absent)
			}
			if qe := (*QueryError)(nil); tc.op == opStream && errors.As(err, &qe) && qe.Code != "" {
				t.Errorf("QueryError.Code = %q, want it empty on a streamed error", qe.Code)
			}
		})
	}
}

// A stream read while the client is closed, cancelled or its result closed. The status line arrived, so a cut by
// Close is the transport's, with status 200, and permanent; a caller's own cancellation is not a failure of the SDK.
func openStream(t *testing.T, ctx context.Context, dir string) (*V2QueryClient, *StreamingQueryResult, chan error) {
	t.Helper()
	s := newTraceServer(t, dir, func(string, int) traceAnswer {
		return traceAnswer{Stream: []string{"header", "table", "hold"}}
	})
	c := traceClient(t, s)
	res, err := c.ExecuteQueryStreaming(ctx, "db", "T | take 1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, more, err := res.NextTable(); err != nil || !more {
		t.Fatalf("first table: more=%v err=%v", more, err)
	}
	next := make(chan error, 1)
	go func() { // blocks: the server holds the connection after the first table
		_, _, err := res.NextTable()
		next <- err
	}()
	time.Sleep(100 * time.Millisecond)
	return c, res, next
}

func TestERR2_StreamCutByClose(t *testing.T) {
	_, dir := loadTrace(t)
	for name, cut := range map[string]func(*V2QueryClient, *StreamingQueryResult){
		"the client closed": func(c *V2QueryClient, _ *StreamingQueryResult) { _ = c.Close() },
		"the result closed": func(_ *V2QueryClient, r *StreamingQueryResult) { _ = r.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			c, res, next := openStream(t, backstopCtx(t), dir)
			cut(c, res)
			err := <-next
			f := failureOf(t, err)
			if f.ClientRequestID() == "" {
				t.Errorf("a failure after a send names its request: %v", err)
			}
			if f.Origin() != OriginTransport || f.HTTPStatus() != 200 || !f.Permanent() || !errors.Is(err, ErrClosed) {
				t.Errorf("origin=%s status=%d permanent=%v: %v, want a permanent transport failure with status 200 and ErrClosed",
					f.Origin(), f.HTTPStatus(), f.Permanent(), err)
			}
		})
	}
}

func TestERR1_StreamCancelledMidBodyIsNotTheBase(t *testing.T) {
	_, dir := loadTrace(t)
	ctx, cancel := context.WithCancel(backstopCtx(t))
	_, _, next := openStream(t, ctx, dir)
	cancel()
	var f Error
	if err := <-next; errors.As(err, &f) || !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want a plain cancellation", err)
	}
}

// roundTrip lets a test answer by hand, and close the client in the middle of the answer.
type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// cutBody gives its text, then fails as a connection cut mid-body does.
type cutBody struct{ text string }

func (b *cutBody) Read(p []byte) (int, error) {
	if b.text == "" {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, b.text)
	b.text = b.text[n:]
	return n, nil
}

// A failure that carries an answer keeps it when Close ran before the failure was raised: a status line with its error
// body cut, and a 200 body that cannot be decoded.
func TestERR2_AnswerKeepsItsClassificationWhenTheClientClosed(t *testing.T) {
	for name, tc := range map[string]struct {
		resp       func(*http.Request) *http.Response
		status     int
		permanent  bool
		wantOrigin Origin
	}{
		"a cut 503 body": {func(r *http.Request) *http.Response {
			return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(&cutBody{"partial"}), Request: r}
		}, 503, false, OriginService},
		"an undecodable 200 body": {func(r *http.Request) *http.Response {
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("not json")), Request: r}
		}, 200, true, OriginService},
	} {
		t.Run(name, func(t *testing.T) {
			var cl *V2QueryClient
			hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				_ = cl.Close()       // the answer has arrived; the client closes before the body is read
				<-r.Context().Done() // Close ends the call's context in a goroutine of its own: wait for it
				return tc.resp(r), nil
			})}
			cl, err := New("http://127.0.0.1:1", WithTrustAll(true), WithRetryPolicy(NoRetry()), WithToken("t"), WithHTTPClient(hc))
			if err != nil {
				t.Fatal(err)
			}
			_, err = cl.ExecuteQuery(backstopCtx(t), "db", "T | take 1", nil)
			f := failureOf(t, err)
			if f.Origin() != tc.wantOrigin || f.HTTPStatus() != tc.status || f.Permanent() != tc.permanent {
				t.Errorf("origin=%s status=%d permanent=%v: %v, want %s %d permanent=%v", f.Origin(), f.HTTPStatus(), f.Permanent(),
					err, tc.wantOrigin, tc.status, tc.permanent)
			}
		})
	}
}

// blockingProvider waits for its context to end: Close ends it while the token is fetched.
type blockingProvider struct{ started chan struct{} }

func (p *blockingProvider) GetToken(ctx context.Context, _ auth.TokenRequest) (auth.AccessToken, error) {
	select {
	case p.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return auth.AccessToken{}, ctx.Err()
}
func (p *blockingProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }
func (p *blockingProvider) Close() error                                { return nil }

// A client closed while the token is fetched cuts the call: transport, permanent, with the request id, and nothing sent.
func TestERR2_ClosedDuringTokenFetch(t *testing.T) {
	_, dir := loadTrace(t)
	for _, op := range allOps {
		t.Run(string(op), func(t *testing.T) {
			s := newTraceServer(t, dir, okScript(t, dir))
			p := &blockingProvider{started: make(chan struct{}, 1)}
			c := traceClient(t, s, WithTokenProvider(p))
			go func() {
				<-p.started
				_ = c.Close()
			}()
			id := "rid-token"
			err := call(t, c, op, &id)
			f := failureOf(t, err)
			if f.Origin() != OriginTransport || !f.Permanent() || !errors.Is(err, ErrClosed) || f.ClientRequestID() != id {
				t.Errorf("origin=%s permanent=%v id=%q: %v, want a permanent transport failure with id %q and ErrClosed",
					f.Origin(), f.Permanent(), f.ClientRequestID(), err, id)
			}
			if n := len(s.sent()); n != 0 {
				t.Errorf("%d requests were sent", n)
			}
		})
	}
}

// An unreadable .ingest into answer, through ExecuteMgmt, names the call's request id.
func TestERR5_UnreadableIngestAnswerCarriesTheRequestID(t *testing.T) {
	_, dir := loadTrace(t)
	body, err := os.ReadFile(filepath.Join(dir, "fixtures/query/v1_mgmt_ingest_partial_failure__failures_set_missing.json"))
	if err != nil {
		t.Fatal(err)
	}
	s := newTraceServer(t, dir, func(string, int) traceAnswer { return traceAnswer{Status: 200, Body: string(body)} })
	id := "rid-unreadable"
	err = call(t, traceClient(t, s), opMgmt, &id)
	var parse *IngestCommandParseError
	if !errors.As(err, &parse) {
		t.Fatalf("err = %v (%T), want *IngestCommandParseError", err, err)
	}
	f := failureOf(t, err)
	if f.ClientRequestID() != id || f.Origin() != OriginService || f.HTTPStatus() != 200 || !f.Permanent() {
		t.Errorf("id=%q origin=%s status=%d permanent=%v, want %q, service, 200, permanent", f.ClientRequestID(), f.Origin(),
			f.HTTPStatus(), f.Permanent(), id)
	}
}

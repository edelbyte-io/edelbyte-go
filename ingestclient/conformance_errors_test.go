package ingestclient

// ERR-1 to ERR-10 for ingest, the status lookup and the wait, driven by manifest.errors against the scripted
// loopback server (the trace harness of conformance_trace_test.go). The query half is in queryclient.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
)

type errAnswer struct {
	Status  int    `json:"status"`
	Body    string `json:"body"`
	Fixture string `json:"fixture"`
	TLS     string `json:"tls"`
	Host    string `json:"host"`
	Hold    bool   `json:"hold"`
}

type errCase struct {
	Ops          []string                   `json:"ops"`
	Answer       string                     `json:"answer"`
	SDKTimeoutMs int                        `json:"sdkTimeoutMs"`
	Expect       map[string]json.RawMessage `json:"expect"`
}

type errScenario struct {
	ID      string                     `json:"id"`
	Ops     []string                   `json:"ops"`
	Cases   []errCase                  `json:"cases"`
	Answers []string                   `json:"answers"`
	Expect  map[string]json.RawMessage `json:"expect"`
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

// scripted is the manifest answer as the trace server plays it: an errors answer reads its fixture file (relative
// to fixtures/), a trace answer is the trace server's own.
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
		return traceAnswer{Status: a.Status, Body: body, Hold: a.Hold}
	}
	tm, _ := loadTrace(t)
	a, ok := tm.Answers[name]
	if !ok {
		t.Fatalf("answer %q is in neither manifest.errors nor manifest.trace", name)
	}
	return a
}

// failureOf is the error as the base, with the invariants of every failure the SDK raises checked.
func failureOf(t *testing.T, err error) Error {
	t.Helper()
	var f Error
	if !errors.As(err, &f) {
		t.Fatalf("err = %v (%T), want an Error", err, err)
	}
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

// ingestOps are the ops this module has.
var ingestOps = []string{"ingest", "lookup", "wait"}

func opsOf(s errScenario, c errCase) []string {
	ops := c.Ops
	if len(ops) == 0 {
		ops = s.Ops
	}
	return slices.DeleteFunc(slices.Clone(ops), func(op string) bool { return !slices.Contains(ingestOps, op) })
}

// run is one call of op, with the caller's context.
func run(ctx context.Context, c *DirectIngestClient, op string) error {
	switch op {
	case "ingest":
		_, err := c.IngestStream(ctx, "db", "Tbl", source.NewStreamSource(strings.NewReader("a,b\n"), source.IngestionFormatCSV,
			source.SourceOptions{}), IngestOptions{})
		return err
	case "lookup":
		_, err := c.QueryIngestionStatus(ctx, IngestionStatusFilter{Database: "db", Table: "T", IDs: []uuid.UUID{uuid.New()}}, 0)
		return err
	case "waitShort": // a wait that ends before one poll's deadline: every poll is cut by the wait's timeout
		_, err := c.WaitForIngestionStatus(ctx, StatusFiltersOf([]IngestionResult{localResult(TrackingFull, IngestSubmissionStatusQueued, "")}), IngestionWaitOptions{Timeout: 2 * time.Second, LookupTimeout: 3 * time.Second})
		return err
	default:
		_, err := c.WaitForIngestionStatus(ctx, StatusFiltersOf([]IngestionResult{localResult(TrackingFull, IngestSubmissionStatusQueued, "")}), IngestionWaitOptions{Timeout: 5 * time.Second, FastInterval: time.Second, LookupTimeout: 3 * time.Second})
		return err
	}
}

// answered plays one scripted answer on one call.
func answered(t *testing.T, m errManifest, dir, op string, c errCase, opts ...ClientOption) error {
	t.Helper()
	a := m.scripted(t, dir, c.Answer)
	s := newTraceServer(t, func(int) traceAnswer { return a })
	if c.SDKTimeoutMs > 0 {
		opts = append(opts, WithIngestTimeout(time.Duration(c.SDKTimeoutMs)*time.Millisecond))
	}
	err := run(ctx5(t), traceClient(t, s, nil, opts...), op)
	// Every failure after a send names the request it was sent with.
	if f := failureOf(t, err); f.Origin() != OriginClient && f.ClientRequestID() == "" {
		t.Errorf("no request id: %v", err)
	}
	return err
}

func runCases(t *testing.T, id string, play func(t *testing.T, m errManifest, dir, op string, c errCase) error) {
	t.Helper()
	m, dir := loadErrors(t)
	s := m.scenario(t, id)
	for _, c := range s.Cases {
		for _, op := range opsOf(s, c) {
			t.Run(c.Answer+"/"+op, func(t *testing.T) { checkExpect(t, play(t, m, dir, op, c), c.Expect) })
		}
	}
}

func TestERR1_EveryFailingCallRaisesTheBase(t *testing.T) {
	m, dir := loadErrors(t)
	s := m.scenario(t, "ERR-1")
	for _, name := range s.Answers {
		for _, op := range ingestOps {
			t.Run(name+"/"+op, func(t *testing.T) {
				err := answered(t, m, dir, op, errCase{Answer: name})
				failureOf(t, err)
				var ie *IngestError // the existing type still matches
				if !errors.As(err, &ie) {
					t.Fatalf("err = %v, want it to match *IngestError as before", err)
				}
			})
		}
	}
}

func TestERR1_ACallersCancellationIsNotTheBase(t *testing.T) {
	m, dir := loadErrors(t)
	for _, op := range ingestOps {
		t.Run(op, func(t *testing.T) {
			hold := newTraceServer(t, func(int) traceAnswer { return m.scripted(t, dir, "hold") })
			c := traceClient(t, hold, nil)
			var f Error
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if err := run(ctx, c, op); errors.As(err, &f) || !errors.Is(err, context.Canceled) {
				t.Errorf("before sending: err = %v, want a plain cancellation", err)
			}
			ctx, cancel = context.WithCancel(context.Background())
			time.AfterFunc(100*time.Millisecond, cancel)
			if err := run(ctx, c, op); errors.As(err, &f) || !errors.Is(err, context.Canceled) {
				t.Errorf("while sending: err = %v, want a plain cancellation", err)
			}
		})
	}
}

func TestERR2_TransportFailures(t *testing.T) {
	m, dir := loadErrors(t)
	s := m.scenario(t, "ERR-2")
	for _, c := range s.Cases {
		for _, op := range opsOf(s, c) {
			t.Run(c.Answer+"/"+op, func(t *testing.T) {
				var err error
				switch {
				case strings.HasPrefix(c.Answer, "tls"):
					tlsFailure(t, m.Answers[c.Answer].TLS, c, op)
					return
				case c.Answer == "dnsFailure":
					// No proxy: one in the environment answers a name that does not resolve, and that is not this case.
					direct := &http.Client{Transport: &http.Transport{Proxy: nil}}
					cl, e := NewDirectIngestClient("http://"+m.Answers[c.Answer].Host+":1", WithTrustAll(true), WithRetryPolicy(NoRetry()), WithToken("t"),
						WithHTTPClient(direct))
					if e != nil {
						t.Fatal(e)
					}
					t.Cleanup(func() { _ = cl.Close() })
					err = run(ctx5(t), cl, op)
				case c.Answer == "closedDuringCall":
					err = closedWhileHeld(t, m, dir, op)
				default:
					err = answered(t, m, dir, op, c)
				}
				checkExpect(t, err, c.Expect)
			})
		}
	}
}

// tlsFailure plays a TLS case. The server must never see a request: no Authorization header reaches it.
func tlsFailure(t *testing.T, kind string, c errCase, op string) {
	t.Helper()
	var requests atomic.Int32
	var url string
	hc := &http.Client{}
	switch kind {
	case "selfSigned", "otherHost":
		srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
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
	cl, err := NewDirectIngestClient(url, WithTrustAll(true), WithRetryPolicy(NoRetry()), WithToken("t"), WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	checkExpect(t, run(ctx5(t), cl, op), c.Expect)
	if requests.Load() != 0 {
		t.Errorf("the server received %d requests: the token must not leave on a failed handshake", requests.Load())
	}
}

// closedWhileHeld closes the client while the server holds the request.
func closedWhileHeld(t *testing.T, m errManifest, dir, op string) error {
	t.Helper()
	a := m.scripted(t, dir, "closedDuringCall")
	s := newTraceServer(t, func(int) traceAnswer { return a })
	c := traceClient(t, s, nil)
	go func() {
		for deadline := time.Now().Add(10 * time.Second); len(s.sent()) == 0 && time.Now().Before(deadline); {
			time.Sleep(5 * time.Millisecond)
		}
		_ = c.Close()
	}()
	return run(ctx5(t), c, op)
}

// A lookup or a wait cut by Close is a transport failure that names the request it cut, as an ingest does.
func TestERR2_ClosedDuringLookupAndWaitCarriesTheRequestID(t *testing.T) {
	m, dir := loadErrors(t)
	for _, op := range []string{"lookup", "wait"} {
		t.Run(op, func(t *testing.T) {
			f := failureOf(t, closedWhileHeld(t, m, dir, op))
			if f.Origin() != OriginTransport || !f.Permanent() || f.HTTPStatus() != 0 || !strings.HasPrefix(f.ClientRequestID(), "EBGO.mgmt;") {
				t.Errorf("origin=%s permanent=%v status=%d id=%q, want a permanent transport failure with the lookup's id",
					f.Origin(), f.Permanent(), f.HTTPStatus(), f.ClientRequestID())
			}
		})
	}
}

func TestERR3_EveryStatusOfTheRule(t *testing.T) {
	runCases(t, "ERR-3", func(t *testing.T, m errManifest, dir, op string, c errCase) error {
		return answered(t, m, dir, op, c)
	})
}

func TestERR4_ThePermanentMissingTableProbe(t *testing.T) {
	runCases(t, "ERR-4", func(t *testing.T, m errManifest, dir, op string, c errCase) error {
		return answered(t, m, dir, op, c)
	})
}

// TestERR5_UnreadableLookupAnswer: a 200 answer the lookup cannot read is the service's, permanent, status 200.
func TestERR5_UnreadableLookupAnswer(t *testing.T) {
	runCases(t, "ERR-5", func(t *testing.T, m errManifest, dir, op string, c errCase) error {
		return answered(t, m, dir, op, c)
	})
}

func TestERR8_RefusalsBeforeSending(t *testing.T) {
	m, _ := loadErrors(t)
	expect := m.scenario(t, "ERR-8").Expect
	s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
	ctx := ctx5(t)
	open := traceClient(t, s, nil)
	closed := traceClient(t, s, nil)
	_ = closed.Close()
	refusals := map[string]func() error{
		"emptySource": func() error {
			_, err := open.IngestStream(ctx, "db", "T", source.NewStreamSource(strings.NewReader(""), source.IngestionFormatCSV,
				source.SourceOptions{}), IngestOptions{})
			return err
		},
		"unreadableSource": func() error {
			_, err := open.IngestFile(ctx, "db", "T", filepath.Join(t.TempDir(), "nope.csv"), source.IngestionFormatCSV, IngestOptions{})
			return err
		},
		"closedClientIngest": func() error { return run(ctx, closed, "ingest") },
		"closedClientLookup": func() error { return run(ctx, closed, "lookup") },
		"closedClientWait":   func() error { return run(ctx, closed, "wait") },
		"untrustedHost": func() error {
			_, err := NewDirectIngestClient("https://untrusted.example.com", WithToken("t"))
			return err
		},
		"plaintextHttp": func() error {
			_, err := NewDirectIngestClient("http://cluster.edelbyte.cloud", WithToken("t"))
			return err
		},
		"waitWithoutTracking": func() error {
			_, err := open.WaitForIngestionStatus(ctx, StatusFiltersOf([]IngestionResult{{SourceID: uuid.New(), Database: "db", Table: "T"}}), IngestionWaitOptions{})
			return err
		},
	}
	for name, refuse := range refusals {
		t.Run(name, func(t *testing.T) {
			checkExpect(t, refuse(), expect)
		})
	}
	if n := len(s.sent()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
}

// ERR-9 (messages and logged lines unchanged) is held by the trace and tracking tests, which run with go in
// manifest.errors.ported.

func TestERR10_ATokenProviderFailureIsTheProvidersOwn(t *testing.T) {
	m, _ := loadErrors(t)
	var unwrapped map[string]json.RawMessage
	_ = json.Unmarshal(m.scenario(t, "ERR-10").Expect["unwrapped"], &unwrapped)
	if string(unwrapped["go"]) != "true" {
		t.Fatalf("manifest.errors says go %s: this test expects the provider's own error on every call kind", unwrapped["go"])
	}
	s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
	c := traceClient(t, s, traceFailingProvider{})
	for _, op := range ingestOps {
		var f Error
		if err := run(ctx5(t), c, op); err == nil || errors.As(err, &f) || !errors.Is(err, errNoCredentials) {
			t.Errorf("%s: err = %v, want the provider's own error, not the base", op, err)
		}
	}
	if n := len(s.sent()); n != 0 {
		t.Errorf("%d requests were sent", n)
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

// A failure that carries an answer keeps it when Close ran before the failure was raised: an ingest answered 503 whose
// error body is cut, and a status lookup whose answer carries an error.
func TestERR2_AnswerKeepsItsClassificationWhenTheClientClosed(t *testing.T) {
	m, dir := loadErrors(t)
	inBand := m.scripted(t, dir, "probeP2").Body
	for _, tc := range []struct {
		name      string
		op        string
		resp      func(*http.Request) *http.Response
		status    int
		permanent bool
	}{
		{"ingest, a cut 503 body", "ingest", func(r *http.Request) *http.Response {
			return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(&cutBody{"partial"}), Request: r}
		}, 503, false},
		{"lookup, an error inside the 200 answer", "lookup", func(r *http.Request) *http.Response {
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(inBand)), Request: r}
		}, 200, true},
		{"wait, an error inside the 200 answer", "wait", inBandResp(inBand), 200, true},
		{"short wait, an error inside the 200 answer", "waitShort", inBandResp(inBand), 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cl *DirectIngestClient
			hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				_ = cl.Close()       // the answer has arrived; the client closes before the body is read
				<-r.Context().Done() // Close ends the call's context in a goroutine of its own: wait for it
				return tc.resp(r), nil
			})}
			cl, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true), WithRetryPolicy(NoRetry()), WithToken("t"), WithHTTPClient(hc))
			if err != nil {
				t.Fatal(err)
			}
			f := failureOf(t, run(ctx5(t), cl, tc.op))
			if f.Origin() != OriginService || f.HTTPStatus() != tc.status || f.Permanent() != tc.permanent {
				t.Errorf("origin=%s status=%d permanent=%v, want service %d permanent=%v", f.Origin(), f.HTTPStatus(), f.Permanent(),
					tc.status, tc.permanent)
			}
		})
	}
}

func inBandResp(body string) func(*http.Request) *http.Response {
	return func(r *http.Request) *http.Response {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}
	}
}

// A lookup's own failure is kept when Close or the deadline comes after it, one with no status too.
func TestIsLookupFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"in-band, status 200":     {&IngestError{StatusCode: 200, Message: "x"}, true},
		"non-2xx":                 {fmt.Errorf("wrapped: %w", &IngestError{StatusCode: 503}), true},
		"transport, no status":    {&IngestError{Message: "transport failure", Cause: io.ErrUnexpectedEOF}, true},
		"a refusal":               {&IngestError{local: true}, false},
		"not an ingest error":     {io.ErrUnexpectedEOF, false},
		"the closed client's own": {closedError("rid"), false},
	} {
		if got := isLookupFailure(tc.err); got != tc.want {
			t.Errorf("%s: isLookupFailure = %v, want %v", name, got, tc.want)
		}
	}
}

// ERR-9: no message gained a status or a code. An error inside a 200 answer keeps its text; a refusal no longer names
// status=400 and an answer's status is still named.
func TestERR9_MessagesStayAsTheyWere(t *testing.T) {
	m, dir := loadErrors(t)
	for _, tc := range []struct{ op, answer, contains, absent string }{
		{"lookup", "probeP2", "Ingest status lookup failed: Table not found", "status="},
		{"ingest", "status500", "status=500)", "(status=200)"},
	} {
		t.Run(tc.op+"/"+tc.answer, func(t *testing.T) {
			err := answered(t, m, dir, tc.op, errCase{Answer: tc.answer})
			if !strings.Contains(err.Error(), tc.contains) || strings.Contains(err.Error(), tc.absent) {
				t.Errorf("message %q, want it to contain %q and not %q", err.Error(), tc.contains, tc.absent)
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

// A client closed while the token is fetched cuts the call: transport, permanent, with a request id, and nothing sent.
func TestERR2_ClosedDuringTokenFetch(t *testing.T) {
	for _, op := range ingestOps {
		t.Run(op, func(t *testing.T) {
			s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
			p := &blockingProvider{started: make(chan struct{}, 1)}
			c := traceClient(t, s, p)
			go func() {
				<-p.started
				_ = c.Close()
			}()
			err := run(ctx5(t), c, op)
			f := failureOf(t, err)
			if f.Origin() != OriginTransport || !f.Permanent() || !errors.Is(err, ErrClosed) || f.ClientRequestID() == "" {
				t.Errorf("origin=%s permanent=%v id=%q: %v, want a permanent transport failure with a request id and ErrClosed",
					f.Origin(), f.Permanent(), f.ClientRequestID(), err)
			}
			if n := len(s.sent()); n != 0 {
				t.Errorf("%d requests were sent", n)
			}
		})
	}
}

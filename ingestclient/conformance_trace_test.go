package ingestclient

// The ingest half of TRACE-1 to TRACE-9 and SRC-1 to SRC-3, driven by manifest.trace against a scripted
// loopback server. The query half is in queryclient.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/internal/transport/transporttest"
)

type traceAnswer struct {
	Status int    `json:"status"`
	Body   string `json:"body"`
	Reset  bool   `json:"reset"`
	Hold   bool   `json:"hold"`
}

// traceID is an entry of trace.invalidIds or trace.validIds: its text is ID, Given or Repeat repeated Times.
type traceID struct {
	ID     string `json:"id"`
	Given  string `json:"given"`
	Sent   string `json:"sent"`
	Repeat string `json:"repeat"`
	Times  int    `json:"times"`
}

func (e traceID) text() string {
	switch {
	case e.ID != "":
		return e.ID
	case e.Given != "":
		return e.Given
	}
	return strings.Repeat(e.Repeat, e.Times)
}

type traceManifest struct {
	InvalidIDs []traceID              `json:"invalidIds"`
	ValidIDs   []traceID              `json:"validIds"`
	Answers    map[string]traceAnswer `json:"answers"`
	Scenarios  []struct {
		ID           string `json:"id"`
		SDKTimeoutMs int    `json:"sdkTimeoutMs"`
	} `json:"scenarios"`
}

func loadTrace(t *testing.T) (traceManifest, string) {
	t.Helper()
	dir := findConformanceDir(t)
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Trace      traceManifest `json:"trace"`
		IngestWire struct {
			Policy struct {
				Prefixes map[string]string `json:"requestIdPrefixes"`
			} `json:"policy"`
		} `json:"ingestWire"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m.Trace, m.IngestWire.Policy.Prefixes["go"]
}

// traceServer answers every request from its script and records the headers of each.
type traceServer struct {
	srv     *httptest.Server
	mu      sync.Mutex
	script  func(ordinal int) traceAnswer
	headers []http.Header
	bodies  [][]byte
	rel     chan struct{}
}

func newTraceServer(t *testing.T, script func(ordinal int) traceAnswer) *traceServer {
	t.Helper()
	s := &traceServer{script: script, rel: make(chan struct{})}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := readAll(r)
		s.mu.Lock()
		s.bodies = append(s.bodies, body)
		s.headers = append(s.headers, r.Header.Clone())
		n := len(s.headers)
		s.mu.Unlock()
		a := s.script(n)
		switch {
		case a.Reset:
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		case a.Hold:
			select {
			case <-s.rel:
			case <-r.Context().Done():
			}
		default:
			status := a.Status
			if status == 0 {
				status = http.StatusOK
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(a.Body))
		}
	}))
	t.Cleanup(s.srv.Close)
	t.Cleanup(func() { close(s.rel) })
	return s
}

func readAll(r *http.Request) ([]byte, error) {
	var b []byte
	buf := make([]byte, 4096)
	for {
		n, err := r.Body.Read(buf)
		b = append(b, buf[:n]...)
		if err != nil {
			return b, nil
		}
	}
}

func (s *traceServer) sent() []http.Header {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]http.Header(nil), s.headers...)
}

func (s *traceServer) bodiesSent() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]byte(nil), s.bodies...)
}

// traceCountingProvider counts the tokens it hands out.
type traceCountingProvider struct{ n atomic.Int32 }

func (p *traceCountingProvider) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	p.n.Add(1)
	return auth.AccessToken{Token: "t"}, nil
}
func (p *traceCountingProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }
func (p *traceCountingProvider) Close() error                                { return nil }

var errNoCredentials = errors.New("no credentials")

type traceFailingProvider struct{}

func (traceFailingProvider) GetToken(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
	return auth.AccessToken{}, errNoCredentials
}
func (traceFailingProvider) CacheKeyFor(auth.TokenRequest) auth.CacheKey { return auth.CacheKey{} }
func (traceFailingProvider) Close() error                                { return nil }

// idSource is a source of the caller's own that reports id, a UUID in its text form, as its SourceID.
type idSource struct {
	source.IngestionSource
	id string
}

func (s idSource) SourceID() uuid.UUID {
	if s.id == "" {
		return uuid.Nil
	}
	return uuid.MustParse(s.id)
}

func srcWithID(id string) source.IngestionSource {
	return source.NewStreamSource(strings.NewReader("id\n1\n"), source.IngestionFormatCSV,
		source.SourceOptions{SourceID: uuid.MustParse(id)})
}

func traceClient(t *testing.T, s *traceServer, p auth.TokenProvider, opts ...ClientOption) *DirectIngestClient {
	t.Helper()
	if p == nil {
		p = &traceCountingProvider{}
	}
	c, err := NewDirectIngestClient(s.srv.URL, append([]ClientOption{WithTrustAll(true), WithTokenProvider(p), WithRetryPolicy(NoRetry())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func ctx5(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func wantSuffix(t *testing.T, err error, ie *IngestError) {
	t.Helper()
	if !strings.HasSuffix(err.Error(), " (request_id="+ie.RequestID+")") {
		t.Fatalf("Error() = %q, want it to end with (request_id=%s)", err.Error(), ie.RequestID)
	}
}

func asIngestError(t *testing.T, err error) *IngestError {
	t.Helper()
	var ie *IngestError
	if !errors.As(err, &ie) {
		t.Fatalf("err = %v (%T), want *IngestError", err, err)
	}
	return ie
}

func TestTrace1_2_HeaderAndGeneratedID(t *testing.T) {
	_, prefix := loadTrace(t)
	s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
	c := traceClient(t, s, nil)
	a, b := srcWithID("11111111-1111-1111-1111-111111111111"), srcWithID("22222222-2222-2222-2222-222222222222")
	for _, src := range []source.IngestionSource{a, b} {
		if _, err := c.IngestStream(ctx5(t), "db", "T", src, IngestOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	got := s.sent()
	for i, src := range []source.IngestionSource{a, b} {
		if got[i].Get("x-ms-client-request-id") != "" {
			t.Errorf("request %d carries the old header", i+1)
		}
		// a fresh UUID per request, not the source id
		tail, ok := strings.CutPrefix(got[i].Get("x-client-request-id"), prefix+";")
		if id, err := uuid.Parse(tail); !ok || err != nil || id == src.SourceID() {
			t.Errorf("request %d id = %q, want %s;<fresh uuid>", i+1, got[i].Get("x-client-request-id"), prefix)
		}
	}
	if got[0].Get("x-client-request-id") == got[1].Get("x-client-request-id") {
		t.Error("two requests sent one request id")
	}
}

func TestTrace5_NonSuccessCarriesIDStatusAndSourceID(t *testing.T) {
	m, prefix := loadTrace(t)
	a := m.Answers["badGateway"]
	s := newTraceServer(t, func(int) traceAnswer { return a })
	c := traceClient(t, s, nil)
	id := "33333333-3333-3333-3333-333333333333"

	_, err := c.IngestStream(ctx5(t), "db", "T", srcWithID(id), IngestOptions{})

	ie := asIngestError(t, err)
	if sent := s.sent()[0].Get("x-client-request-id"); ie.RequestID != sent || !strings.HasPrefix(sent, prefix+";") {
		t.Fatalf("RequestID = %q, want the id sent %q", ie.RequestID, sent)
	}
	if ie.StatusCode != a.Status || ie.SourceID != id {
		t.Fatalf("got status %d source %q, want %d %q", ie.StatusCode, ie.SourceID, a.Status, id)
	}
	wantSuffix(t, err, ie)
}

func TestTrace6_ResetAndDeadlineCarryIDsAndNoStatus(t *testing.T) {
	m, _ := loadTrace(t)
	timeout := 300 * time.Millisecond
	for _, sc := range m.Scenarios {
		if sc.ID == "TRACE-6" && sc.SDKTimeoutMs > 0 {
			timeout = time.Duration(sc.SDKTimeoutMs) * time.Millisecond
		}
	}
	for _, name := range []string{"reset", "hold"} {
		a := m.Answers[name]
		s := newTraceServer(t, func(int) traceAnswer { return a })
		c := traceClient(t, s, nil, WithIngestTimeout(timeout))
		id := "44444444-4444-4444-4444-444444444444"

		_, err := c.IngestStream(ctx5(t), "db", "T", srcWithID(id), IngestOptions{})

		ie := asIngestError(t, err)
		if ie.RequestID != s.sent()[0].Get("x-client-request-id") || ie.SourceID != id || ie.StatusCode != 0 {
			t.Errorf("%s: got %+v", name, ie)
		}
		wantSuffix(t, err, ie)
	}
}

func TestTrace9_NoRequestIDBeforeAnyRequest(t *testing.T) {
	s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
	c := traceClient(t, s, nil)
	id := "55555555-5555-5555-5555-555555555555"

	// an empty source: the exact text pinned by INGEST-19 is unchanged
	_, err := c.IngestStream(ctx5(t), "db", "T", idSource{IngestionSource: source.NewStreamSource(strings.NewReader(""), source.IngestionFormatCSV, source.SourceOptions{}), id: id}, IngestOptions{})
	ie := asIngestError(t, err)
	if ie.RequestID != "" || ie.SourceID != id || ie.Message != "Ingest rejected: data payload is empty" {
		t.Errorf("empty source: got %+v, error %q", ie, err.Error())
	}
	// an unreadable source
	_, err = c.IngestStream(ctx5(t), "db", "T", idSource{IngestionSource: source.NewFileSource(filepath.Join(t.TempDir(), "missing.csv"), source.IngestionFormatCSV, source.SourceOptions{}), id: id}, IngestOptions{})
	if ie = asIngestError(t, err); ie.RequestID != "" || ie.SourceID != id {
		t.Errorf("unreadable source: got %+v", ie)
	}
	// a token provider failure is the provider's own error, no request id
	c2 := traceClient(t, s, traceFailingProvider{})
	_, err = c2.IngestStream(ctx5(t), "db", "T", srcWithID(id), IngestOptions{})
	var ie2 *IngestError
	if err == nil || errors.As(err, &ie2) {
		t.Errorf("token failure: err = %v, want the provider's error, not an *IngestError", err)
	}
	// a closed client
	c3 := traceClient(t, s, nil)
	_ = c3.Close()
	if ie = asIngestError(t, errOf(c3.IngestStream(ctx5(t), "db", "T", srcWithID(id), IngestOptions{}))); ie.RequestID != "" {
		t.Errorf("closed client: got %+v", ie)
	}
	if n := len(s.sent()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
}

func TestSrc1_EverySourceHasAUniqueID(t *testing.T) {
	a, b := csvStream("x"), csvStream("x")
	if a.SourceID() == uuid.Nil || a.SourceID() == b.SourceID() {
		t.Errorf("generated ids %s and %s must be set and different", a.SourceID(), b.SourceID())
	}
	id := uuid.New()
	if got := source.NewStreamSource(strings.NewReader("x"), source.IngestionFormatCSV,
		source.SourceOptions{SourceID: id}).SourceID(); got != id {
		t.Errorf("a caller id = %s, want %s", got, id)
	}
}

// A source of the caller's own without an id (uuid.Nil) gets a generated UUID, sent as id and used in the error.
func TestSrc1_OwnSourceWithoutIDGetsAUUID(t *testing.T) {
	m, prefix := loadTrace(t)
	s := newTraceServer(t, func(int) traceAnswer { return m.Answers["badGateway"] })
	_, err := traceClient(t, s, nil).IngestStream(ctx5(t), "db", "T", idSource{IngestionSource: csvStream("id\n1\n")},
		IngestOptions{})

	ie := asIngestError(t, err)
	if id, perr := uuid.Parse(ie.SourceID); perr != nil || id == uuid.Nil || !strings.HasPrefix(ie.RequestID, prefix+";") {
		t.Fatalf("SourceID %q, RequestID %q: want a generated UUID and a %s request id", ie.SourceID, ie.RequestID, prefix)
	}
}

func TestSrc2_OfThreeSourcesTheSecondFailsAndOnlyItErrors(t *testing.T) {
	m, prefix := loadTrace(t)
	s := newTraceServer(t, func(n int) traceAnswer {
		if n == 2 {
			return m.Answers["badGateway"]
		}
		return traceAnswer{}
	})
	c := traceClient(t, s, nil)
	ids := []string{"aaaaaaaa-0000-0000-0000-000000000001", "aaaaaaaa-0000-0000-0000-000000000002", "aaaaaaaa-0000-0000-0000-000000000003"}
	var errs []*IngestError
	for _, id := range ids {
		if _, err := c.IngestStream(ctx5(t), "db", "T", srcWithID(id), IngestOptions{}); err != nil {
			errs = append(errs, asIngestError(t, err))
		}
	}
	if len(errs) != 1 || errs[0].SourceID != ids[1] || !strings.HasPrefix(errs[0].RequestID, prefix+";") {
		t.Fatalf("errors = %+v, want one, for %s", errs, ids[1])
	}
	seen := map[string]bool{}
	for _, h := range s.sent() {
		seen[h.Get("x-client-request-id")] = true
	}
	if len(seen) != 3 {
		t.Errorf("%d distinct request ids, want 3", len(seen))
	}
}

func TestSrc3_EveryFailureNamesTheSourceAndItsErrorLine(t *testing.T) {
	m, _ := loadTrace(t)
	type tc struct {
		name    string
		answer  traceAnswer
		timeout time.Duration
		src     func(id string) source.IngestionSource
		sent    bool
	}
	csv := func(id string) source.IngestionSource { return srcWithID(id) }
	cases := []tc{
		{"http502", m.Answers["badGateway"], 0, csv, true},
		{"reset", m.Answers["reset"], 0, csv, true},
		{"timeout", m.Answers["hold"], 300 * time.Millisecond, csv, true},
		{"emptySource", traceAnswer{}, 0, func(id string) source.IngestionSource {
			return idSource{IngestionSource: source.NewStreamSource(strings.NewReader(""), source.IngestionFormatCSV, source.SourceOptions{}), id: id}
		}, false},
		{"unreadableSource", traceAnswer{}, 0, func(id string) source.IngestionSource {
			return idSource{IngestionSource: source.NewFileSource(filepath.Join(t.TempDir(), "missing.csv"), source.IngestionFormatCSV, source.SourceOptions{}), id: id}
		}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newTraceServer(t, func(int) traceAnswer { return c.answer })
			var opts []ClientOption
			if c.timeout > 0 {
				opts = append(opts, WithIngestTimeout(c.timeout))
			}
			cl := traceClient(t, s, nil, opts...)
			id := "66666666-6666-6666-6666-666666666666"

			ie := asIngestError(t, errOf(cl.IngestStream(ctx5(t), "db", "T", c.src(id), IngestOptions{})))

			if ie.SourceID != id {
				t.Errorf("SourceID = %q, want %q", ie.SourceID, id)
			}
			if (ie.RequestID != "") != c.sent {
				t.Errorf("RequestID = %q, want present = %v", ie.RequestID, c.sent)
			}
		})
	}
}

// A caller's request id: REQID-1 to REQID-4 and REQID-6, driven by manifest.ingestRequestId.

type reqIDManifest struct {
	Ported []string `json:"ported"`
	Policy struct {
		GeneratedPattern string `json:"generatedPattern"`
		Texts            struct {
			BadRequestID string `json:"badRequestId"`
		} `json:"texts"`
	} `json:"policy"`
	Cases struct {
		Sent  struct{ IDs []string }  `json:"sent"`
		Unset struct{ IDs []*string } `json:"unset"`
		Fails struct {
			ID      string
			Answers []string
		} `json:"failures"`
		Success struct {
			ID      string
			Answers []struct{ Status int }
		} `json:"success"`
		Reused struct {
			ID    string
			Calls int
		} `json:"reused"`
	} `json:"cases"`
}

// loadReqID reads manifest.ingestRequestId and skips the test unless this SDK is listed in its ported.
func loadReqID(t *testing.T) (reqIDManifest, traceManifest) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(findConformanceDir(t), "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Req   reqIDManifest `json:"ingestRequestId"`
		Trace traceManifest `json:"trace"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, name := range m.Req.Ported {
		if name == "go" {
			return m.Req, m.Trace
		}
	}
	t.Skip("go is not in manifest.ingestRequestId.ported")
	return m.Req, m.Trace
}

func withID(id string) IngestOptions { return IngestOptions{ClientRequestID: id} }

func TestReqID1_ACallersIDIsSentInTheHeaderOnly(t *testing.T) {
	req, trace := loadReqID(t)
	type pair struct{ given, sent string }
	var cases []pair
	for _, id := range req.Cases.Sent.IDs {
		cases = append(cases, pair{id, id})
	}
	for _, e := range trace.ValidIDs {
		sent := e.Sent
		if sent == "same" {
			sent = e.text()
		}
		cases = append(cases, pair{e.text(), sent})
	}
	s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
	c := traceClient(t, s, nil)
	if _, err := c.IngestStream(ctx5(t), "db", "T", srcWithID("11111111-1111-1111-1111-111111111111"), IngestOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, k := range cases {
		if _, err := c.IngestStream(ctx5(t), "db", "T", srcWithID("11111111-1111-1111-1111-111111111111"), withID(k.given)); err != nil {
			t.Fatalf("%q: %v", k.given, err)
		}
	}
	headers, bodies := s.sent(), s.bodiesSent()
	others := func(h http.Header) []string {
		var names []string
		for name := range h {
			if !strings.EqualFold(name, "x-client-request-id") && !strings.EqualFold(name, "content-length") {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		return names
	}
	for i, k := range cases {
		h := headers[i+1]
		if got := h.Get("x-client-request-id"); got != k.sent {
			t.Errorf("%q: header = %q, want %q", k.given, got, k.sent)
		}
		if h.Get("x-request-id") != "" {
			t.Errorf("%q: x-request-id was sent", k.given)
		}
		if !slices.Equal(others(h), others(headers[0])) {
			t.Errorf("%q: headers differ from an unset id: %v vs %v", k.given, others(h), others(headers[0]))
		}
		if strings.Contains(string(bodies[i+1]), k.sent) {
			t.Errorf("%q: the id is in the request body", k.given)
		}
	}
}

func TestReqID2_ANullOrBlankIDKeepsTheGeneratedOne(t *testing.T) {
	req, _ := loadReqID(t)
	pattern := regexp.MustCompile(req.Policy.GeneratedPattern)
	for _, given := range req.Cases.Unset.IDs {
		id := ""
		if given != nil {
			id = *given
		}
		s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
		c := traceClient(t, s, nil)
		for range 2 {
			if _, err := c.IngestStream(ctx5(t), "db", "T", srcWithID("22222222-2222-2222-2222-222222222222"), withID(id)); err != nil {
				t.Fatal(err)
			}
		}
		got := s.sent()
		a, b := got[0].Get("x-client-request-id"), got[1].Get("x-client-request-id")
		if !pattern.MatchString(a) || !pattern.MatchString(b) || a == b {
			t.Errorf("%q: ids %q and %q, want two different generated ids", id, a, b)
		}
	}
}

func TestReqID3_AnUnsafeIDIsRefusedBeforeAnythingIsSent(t *testing.T) {
	req, trace := loadReqID(t)
	s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
	tokens := &traceCountingProvider{}
	c := traceClient(t, s, tokens)
	sourceID := "33333333-3333-3333-3333-333333333333"
	for _, e := range trace.InvalidIDs {
		_, err := c.IngestStream(ctx5(t), "db", "T", srcWithID(sourceID), withID(e.text()))
		ie := asIngestError(t, err)
		if ie.Message != req.Policy.Texts.BadRequestID || ie.RequestID != "" || ie.StatusCode != 0 || ie.SourceID != sourceID {
			t.Errorf("%q: got %+v, want %q with the source id and no request id or status", e.text(), ie, req.Policy.Texts.BadRequestID)
		}
	}
	if n := len(s.sent()); n != 0 || tokens.n.Load() != 0 {
		t.Errorf("%d requests and %d tokens, want none", n, tokens.n.Load())
	}
}

func TestReqID4_ACallersIDIsOnTheResultAndTheError(t *testing.T) {
	req, _ := loadReqID(t)
	m, _ := loadTrace(t)
	for _, name := range req.Cases.Fails.Answers {
		a := m.Answers[name]
		s := newTraceServer(t, func(int) traceAnswer { return a })
		c := traceClient(t, s, nil)
		_, err := c.IngestStream(ctx5(t), "db", "T", srcWithID("44444444-4444-4444-4444-444444444444"), withID(req.Cases.Fails.ID))
		ie := asIngestError(t, err)
		if ie.RequestID != req.Cases.Fails.ID {
			t.Errorf("%s: RequestID = %q", name, ie.RequestID)
		}
		wantSuffix(t, err, ie)
	}
	for _, a := range req.Cases.Success.Answers {
		s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{Status: a.Status} })
		c := traceClient(t, s, nil)
		res, err := c.IngestStream(ctx5(t), "db", "T", srcWithID("55555555-5555-5555-5555-555555555555"), withID(req.Cases.Success.ID))
		if err != nil || res.RequestID != req.Cases.Success.ID {
			t.Errorf("status %d: result %+v, err %v, want request id %q", a.Status, res, err, req.Cases.Success.ID)
		}
	}
}

func TestReqID6_OneOptionsValueUsedTwiceSendsItsIDTwice(t *testing.T) {
	req, _ := loadReqID(t)
	s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
	c := traceClient(t, s, nil)
	opts := withID(req.Cases.Reused.ID)
	for range req.Cases.Reused.Calls {
		if _, err := c.IngestStream(ctx5(t), "db", "T", srcWithID("66666666-6666-6666-6666-666666666666"), opts); err != nil {
			t.Fatal(err)
		}
	}
	got := s.sent()
	if len(got) != 2 || got[0].Get("x-client-request-id") != req.Cases.Reused.ID || got[1].Get("x-client-request-id") != req.Cases.Reused.ID {
		t.Errorf("sent %d requests, want 2 carrying %q", len(got), req.Cases.Reused.ID)
	}
}

func TestHdr1To5And7_AnIngestCarriesTheClientDetailsOfEachCase(t *testing.T) {
	cases := transporttest.LoadHeaderCases(t, findConformanceDir(t))
	for _, key := range []string{"set", "unset", "emptyApp", "emptyUser", "noneUser", "unsafe"} {
		for _, own := range []bool{false, true} {
			var cd ClientDetails
			if v := cases.Cases[key].AppName; v != nil {
				cd.App = *v
			}
			if v := cases.Cases[key].UserName; v != nil {
				cd.User = *v
			}
			opts := []ClientOption{WithClientDetails(cd)}
			if own {
				// HDR-7: a caller-supplied HTTP client.
				opts = append(opts, WithHTTPClient(&http.Client{}))
			}
			s := newTraceServer(t, func(int) traceAnswer { return traceAnswer{} })
			c := traceClient(t, s, nil, opts...)
			if _, err := c.IngestStream(ctx5(t), "db", "T", srcWithID("11111111-1111-1111-1111-111111111111"), IngestOptions{}); err != nil {
				t.Fatalf("%s: %v", key, err)
			}
			cases.Assert(t, s.sent()[0], key, key)
		}
	}
}

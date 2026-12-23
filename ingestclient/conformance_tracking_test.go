package ingestclient

// TRACK-1 to TRACK-24 (manifest.tracking): the tracking properties, the result, the status
// lookup and the wait, against an in-memory transport. The wait cases run in a synctest bubble, on virtual time.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/internal/wire"
)

const trackPrefix = "EBGO"

// builtTag is a tag the manifest builds: its pieces, each repeated.
type builtTag struct {
	Build struct {
		Repeat [][]any `json:"repeat"`
	} `json:"build"`
}

func (b builtTag) String() string {
	var sb strings.Builder
	for _, piece := range b.Build.Repeat {
		sb.WriteString(strings.Repeat(piece[0].(string), int(piece[1].(float64))))
	}
	return sb.String()
}

// gate is a manifest section with the SDKs that run it.
type gate struct {
	Ported []string `json:"ported"`
}

// propertiesCase is one ingest call with the properties it must and must not send.
type propertiesCase struct {
	Name    string `json:"name"`
	Options struct {
		Tag                  string `json:"tag"`
		Tracking             string `json:"tracking"`
		AckBeforePublication bool   `json:"ackBeforePublication"`
	} `json:"options"`
	SourceID       string         `json:"sourceId"`
	ExpectedAdded  map[string]any `json:"expectedAdded"`
	ExpectedAbsent []string       `json:"expectedAbsent"`
}

// submissionCase is a scripted answer with the submission status it gives.
type submissionCase struct {
	Status   int    `json:"status"`
	Body     string `json:"body"`
	Expected string `json:"expected"`
}

// serviceRefusal is a scripted refusal of the service.
type serviceRefusal struct {
	Status  int    `json:"status"`
	Message string `json:"message"`
}

type trackManifest struct {
	Scenarios []struct {
		ID     string                     `json:"id"`
		Expect map[string]json.RawMessage `json:"expect"`
	} `json:"scenarios"`
	Policy struct {
		Texts map[string]string `json:"texts"`
		Wait  struct {
			StartMarginSeconds       int `json:"startMarginSeconds"`
			ClientClockMarginSeconds int `json:"clientClockMarginSeconds"`
			Schedule                 struct {
				gate
				FastIntervalSeconds int `json:"fastIntervalSeconds"`
				FastPhaseSeconds    int `json:"fastPhaseSeconds"`
				SlowIntervalSeconds int `json:"slowIntervalSeconds"`
			} `json:"schedule"`
		} `json:"wait"`
	} `json:"policy"`
	SingleIDEq      gate `json:"singleIdEq"`
	WaitStartMargin gate `json:"waitStartMargin"`
	DerivedStart    gate `json:"derivedStart"`
	QueuedTagWait   struct {
		gate
		InlineKind string `json:"inlineKind"`
	} `json:"queuedTagWait"`
	WaitByValues struct {
		gate
		Fixtures struct {
			Wait string `json:"wait"`
		} `json:"fixtures"`
	} `json:"waitByValues"`
	StatusFilter struct {
		gate
		Fixtures struct {
			Filter string `json:"filter"`
		} `json:"fixtures"`
	} `json:"statusFilter"`
	Levels struct {
		Wire          []string          `json:"wire"`
		OmittedOnWire string            `json:"omittedOnWire"`
		Invalid       []string          `json:"invalid"`
		Texts         map[string]string `json:"texts"`
	} `json:"levels"`
	Fixtures struct {
		Properties       string            `json:"properties"`
		Commands         string            `json:"commands"`
		Response         string            `json:"response"`
		ResponseVariants map[string]string `json:"responseVariants"`
		Wait             string            `json:"wait"`
		InBandError      string            `json:"inBandError"`
		Captured         string            `json:"captured"`
	} `json:"fixtures"`
	Tags struct {
		Max      builtTag `json:"max"`
		OverMax  builtTag `json:"overMax"`
		Accepted []string `json:"accepted"`
		Unusual  []string `json:"unusual"`
		// RefusedByService is the service's scripted answer to OverMax.
		RefusedByService serviceRefusal `json:"refusedByService"`
	} `json:"tags"`
	AckBeforePublication struct {
		gate
		Properties       []propertiesCase `json:"properties"`
		Answers          []submissionCase `json:"answers"`
		Levels           []string         `json:"levels"`
		RefusedByService serviceRefusal   `json:"refusedByService"`
	} `json:"ackBeforePublication"`
	// StatusQuery is the status query: the SDKs that run it and its fixtures.
	StatusQuery struct {
		Ported   []string `json:"ported"`
		Fixtures struct {
			Commands, Answers, Response, LookupCommands string
			CapturedTagOnly, CapturedStartTime          string
			ResponseVariants                            map[string]string
		} `json:"fixtures"`
		StartTime struct {
			gate
			Fixtures struct {
				Commands string `json:"commands"`
			} `json:"fixtures"`
		} `json:"startTime"`
		IdlessByRequest struct {
			gate
			Fixtures struct {
				Answers string `json:"answers"`
			} `json:"fixtures"`
		} `json:"idlessByRequest"`
	} `json:"statusQuery"`
	// Database is the manifest's top-level database section, set by loadTracking.
	Database struct {
		Fixtures struct {
			Calls          string `json:"calls"`
			LookupCommands string `json:"lookupCommands"`
		} `json:"fixtures"`
	} `json:"-"`
	SubmissionStatus []submissionCase `json:"submissionStatus"`
	Lookup           struct {
		IDs      map[string]string `json:"ids"`
		Expected []struct {
			ID      string `json:"id"`
			HasRows bool   `json:"hasRows"`
			Rows    []struct {
				RequestID string `json:"requestId"`
				Status    string `json:"status"`
				StartedOn struct {
					ISO string `json:"iso"`
				} `json:"startedOn"`
				Tag      *string `json:"tag"`
				Duration *struct {
					TotalMillis int64 `json:"totalMillis"`
				} `json:"duration"`
				FailureDetails *struct {
					ErrorCode   string `json:"errorCode"`
					FailureKind string `json:"failureKind"`
				} `json:"failureDetails"`
			} `json:"rows"`
		} `json:"expected"`
	} `json:"lookup"`
}

func loadTracking(t *testing.T) (trackManifest, string) {
	t.Helper()
	dir := findConformanceDir(t)
	var m struct {
		Tracking trackManifest `json:"tracking"`
		Database *struct {
			Fixtures struct {
				Calls          string `json:"calls"`
				LookupCommands string `json:"lookupCommands"`
			} `json:"fixtures"`
		} `json:"database"`
	}
	readJSON(t, filepath.Join(dir, "manifest.json"), &m)
	m.Tracking.Database.Fixtures = m.Database.Fixtures
	tr := m.Tracking
	for name, ported := range map[string][]string{
		"statusQuery": tr.StatusQuery.Ported, "statusQuery.startTime": tr.StatusQuery.StartTime.Ported,
		"policy.wait.schedule": tr.Policy.Wait.Schedule.Ported, "singleIdEq": tr.SingleIDEq.Ported,
		"waitByValues": tr.WaitByValues.Ported, "waitStartMargin": tr.WaitStartMargin.Ported,
		"derivedStart": tr.DerivedStart.Ported, "queuedTagWait": tr.QueuedTagWait.Ported, "statusFilter": tr.StatusFilter.Ported,
		"statusQuery.idlessByRequest": tr.StatusQuery.IdlessByRequest.Ported,
		"ackBeforePublication":        tr.AckBeforePublication.Ported,
	} {
		if !slices.Contains(ported, "go") {
			t.Fatalf("go must be in manifest.tracking.%s.ported: these tests expect its branch", name)
		}
	}
	return tr, dir
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(strings.ReplaceAll(string(b), "{prefix}", trackPrefix)), v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

// fixtureBody is a fixture file as an answer body, with {prefix} replaced.
func fixtureBody(t *testing.T, dir, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, rel))
	if err != nil {
		t.Fatal(err)
	}
	return strings.ReplaceAll(string(b), "{prefix}", trackPrefix)
}

// sent is one request the fake transport saw.
type sent struct {
	at      time.Duration // since the transport was made
	header  http.Header
	props   map[string]any // the ingest properties
	command string         // the management command
	db      string         // the management request's database
	options map[string]any // the management request's options
}

type reply struct {
	status int
	body   string
	hold   bool   // never answers; returns when the request is cancelled
	date   string // the Date header, none when empty
}

// fakeTransport answers ingest and management requests in memory. mgmt gets the 0-based ordinal of the command.
type fakeTransport struct {
	mu        sync.Mutex
	start     time.Time
	ingest    reply
	mgmt      func(n int, command string) reply
	sent      []sent
	cancelled bool // a held request was cancelled
}

func (f *fakeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	s := sent{at: time.Since(f.start), header: r.Header.Clone()}
	var rep reply
	if strings.HasSuffix(r.URL.Path, "/v1/rest/mgmt") {
		var body struct {
			Db         string `json:"db"`
			Csl        string `json:"csl"`
			Properties struct {
				Options map[string]any `json:"Options"`
			} `json:"properties"`
		}
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &body)
		s.command, s.db, s.options = body.Csl, body.Db, body.Properties.Options
		f.mu.Lock()
		n := 0
		for _, x := range f.sent {
			if x.command != "" {
				n++
			}
		}
		f.mu.Unlock()
		rep = f.mgmt(n, body.Csl)
	} else {
		_, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		mr := multipart.NewReader(r.Body, params["boundary"])
		if p, err := mr.NextPart(); err == nil && p.FormName() == "properties" {
			b, _ := io.ReadAll(p)
			_ = json.Unmarshal(b, &s.props)
		}
		rep = f.ingest
	}
	f.mu.Lock()
	f.sent = append(f.sent, s)
	f.mu.Unlock()
	if rep.hold {
		<-r.Context().Done()
		f.mu.Lock()
		f.cancelled = true
		f.mu.Unlock()
		return nil, r.Context().Err()
	}
	if rep.status == 0 {
		rep.status = http.StatusOK
	}
	header := http.Header{"Content-Type": {"application/json"}}
	if rep.date != "" {
		header.Set("Date", rep.date)
	}
	return &http.Response{StatusCode: rep.status, Header: header, Body: io.NopCloser(strings.NewReader(rep.body)),
		Request: r}, nil
}

func (f *fakeTransport) requests() []sent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sent(nil), f.sent...)
}

func trackClient(t *testing.T, f *fakeTransport, opts ...ClientOption) *DirectIngestClient {
	t.Helper()
	f.start = time.Now()
	c, err := NewDirectIngestClient("http://track.test", append([]ClientOption{WithHTTPClient(&http.Client{Transport: f}),
		WithTrustAll(true), WithToken("tok"), WithRetryPolicy(NoRetry()),
		WithClientDetails(ClientDetails{App: "app1", User: "user1"})}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func srcOf(id uuid.UUID) source.IngestionSource {
	return source.NewStreamSource(strings.NewReader("a\n"), source.IngestionFormatCSV, source.SourceOptions{SourceID: id})
}

// ---------------------------------------------------------------- ingest

// ACK-1 runs here too: its cases have the format of the fixture's.
func TestTrack1And2And3And21_PropertiesFixture(t *testing.T) {
	m, dir := loadTracking(t)
	var fx struct {
		Cases []propertiesCase `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, m.Fixtures.Properties), &fx)
	if len(m.AckBeforePublication.Properties) == 0 {
		t.Fatal("manifest ackBeforePublication.properties is empty")
	}
	for _, tc := range slices.Concat(fx.Cases, m.AckBeforePublication.Properties) {
		f := &fakeTransport{}
		c := trackClient(t, f)
		id := uuid.MustParse(tc.SourceID)
		opts := IngestOptions{Tag: tc.Options.Tag, Tracking: IngestTracking(tc.Options.Tracking),
			AckBeforePublication: tc.Options.AckBeforePublication}
		res, err := c.IngestStream(context.Background(), "db", "T", srcOf(id), opts)
		if err != nil {
			t.Fatalf("%s: %v", tc.Name, err)
		}
		// TRACK-21: the result reads back the level it was sent with; an unset level reads back as failuresOnly.
		if want := cmpLevel(tc.Options.Tracking, m.Levels.OmittedOnWire); string(res.Tracking) != want {
			t.Errorf("%s: result level %q, want %q", tc.Name, res.Tracking, want)
		}
		props := f.requests()[0].props
		for k, want := range tc.ExpectedAdded {
			if props[k] != want {
				t.Errorf("%s: %s = %v, want %v", tc.Name, k, props[k], want)
			}
		}
		for _, k := range tc.ExpectedAbsent {
			if _, has := props[k]; has {
				t.Errorf("%s: %s is sent", tc.Name, k)
			}
		}
	}
	// TRACK-1: two calls with one source id send two fresh request ids, neither the source id.
	f := &fakeTransport{}
	c := trackClient(t, f)
	id := uuid.New()
	for range 2 {
		if _, err := c.IngestStream(context.Background(), "db", "T", srcOf(id), IngestOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	r := f.requests()
	a, b := r[0].header.Get("x-client-request-id"), r[1].header.Get("x-client-request-id")
	if a == b || !strings.HasPrefix(a, trackPrefix+".ingest;") || strings.Contains(a, id.String()) {
		t.Errorf("request ids %q and %q, want two fresh %s.ingest;<uuid>", a, b, trackPrefix)
	}
}

// cmpLevel is the level the result reads back for a wire word: an unset one is the level omitted on the wire.
func cmpLevel(wire, omitted string) string {
	if wire == "" {
		return omitted
	}
	return wire
}

// TRACK-22: a level built from a string outside the three is refused before the token and any request. The manifest's
// "" is accepted here as the unset level (the zero value is the default), so it is skipped; the removed boolean option
// has no counterpart in a Go struct.
func TestTrack22_LevelsOutsideTheThreeAreRefused(t *testing.T) {
	m, _ := loadTracking(t)
	if len(m.Levels.Invalid) == 0 || len(m.Levels.Wire) != 3 {
		t.Fatalf("manifest levels: %+v", m.Levels)
	}
	f := &fakeTransport{}
	f.start = time.Now()
	c, err := NewDirectIngestClient("http://track.test", WithHTTPClient(&http.Client{Transport: f}),
		WithTrustAll(true), WithTokenProvider(failingProvider{err: errors.New("token fetched")}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	logs := captureLogs(t)
	for _, level := range m.Levels.Invalid {
		if level == "" {
			continue
		}
		_, err := c.IngestStream(context.Background(), "db", "T", srcOf(uuid.New()), IngestOptions{Tracking: IngestTracking(level)})
		ie := asIngestError(t, err)
		if !refused(ie) || ie.Message != m.Levels.Texts["badLevel"] || strings.Contains(err.Error(), level) {
			t.Errorf("%q: got %+v", level, ie)
		}
	}
	if n := len(f.requests()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
	logs.mustNotContain(t, m.Levels.Invalid...)
}

// TRACK-5 and TRACK-8: no SDK checks a tag; the service decides, and its refusal is a service error.
func TestTrack5And8_TagRule(t *testing.T) {
	m, _ := loadTracking(t)
	if len(m.Tags.Accepted) == 0 || len(m.Tags.Unusual) == 0 {
		t.Fatalf("manifest tags: %d accepted, %d unusual, want both lists", len(m.Tags.Accepted), len(m.Tags.Unusual))
	}
	logs := captureLogs(t)
	tags := slices.Concat(m.Tags.Accepted, m.Tags.Unusual, []string{m.Tags.Max.String(), m.Tags.OverMax.String()})
	for _, tag := range tags {
		f := &fakeTransport{}
		if _, err := trackClient(t, f).IngestStream(context.Background(), "db", "T", srcOf(uuid.New()),
			IngestOptions{Tag: tag}); err != nil {
			t.Fatalf("%q: %v", tag, err)
		}
		if got := f.requests()[0].props["tag"]; got != tag {
			t.Errorf("tag %q sent as %v", tag, got)
		}
	}
	// The service refuses the tag over the maximum: its status and message, after one request, and no tag in the error.
	refusal := m.Tags.RefusedByService
	overMax := m.Tags.OverMax.String()
	f := &fakeTransport{ingest: reply{status: refusal.Status, body: refusal.Message}}
	_, err := trackClient(t, f).IngestStream(context.Background(), "db", "T", srcOf(uuid.New()), IngestOptions{Tag: overMax})
	ie := asIngestError(t, err)
	var expect map[string]json.RawMessage
	for _, s := range m.Scenarios {
		if s.ID == "TRACK-5" {
			expect = s.Expect
		}
	}
	checkExpect(t, err, expect)
	if ie.StatusCode != refusal.Status || !strings.Contains(ie.Message, refusal.Message) {
		t.Errorf("got status %d, message %q, want the service's %d %q", ie.StatusCode, ie.Message, refusal.Status, refusal.Message)
	}
	var wantRequests int
	_ = json.Unmarshal(expect["requests"], &wantRequests)
	if n := len(f.requests()); n != wantRequests {
		t.Errorf("%d requests were sent, want %d", n, wantRequests)
	}
	if strings.Contains(err.Error(), overMax) {
		t.Errorf("the error names the tag: %v", err)
	}
	logs.mustNotContain(t, overMax, m.Tags.Max.String())

	// Text that is not valid UTF-8 cannot be sent unchanged: a client refusal on the ingest call, the lookup and the wait
	// (by the tag, and by a filter built from a result that carries it), with the manifest's text after the prefix, permanent, no request id, no token, no request, the source id on the ingest call, and neither the text
	// nor the tag in the error or the logs.
	const invalid = "a\xffb"
	wantMessage := rejectedPrefix + m.Policy.Texts["unsendableTag"]
	f = &fakeTransport{}
	tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
	c := trackClient(t, f, WithTokenProvider(tokens))
	id := uuid.New()
	_, err = c.IngestStream(context.Background(), "db", "T", srcOf(id), IngestOptions{Tag: invalid})
	ie = asIngestError(t, err)
	if !refused(ie) || ie.SourceID != id.String() || ie.Message != wantMessage || strings.Contains(err.Error(), invalid) {
		t.Errorf("ingest: got %+v", ie)
	}
	_, err = c.QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", Tag: invalid}, 0)
	if ie = asIngestError(t, err); !refused(ie) || ie.Message != wantMessage || strings.Contains(err.Error(), invalid) {
		t.Errorf("lookup: got %+v", ie)
	}
	byResult := queuedResults("db", "T", uuid.New())
	byResult[0].Tag = invalid
	for name, filters := range map[string][]IngestionStatusFilter{
		"tag":    {{Database: "db", Table: "T", Tag: invalid}},
		"result": StatusFiltersOf(byResult),
	} {
		_, err = c.WaitForIngestionStatus(context.Background(), filters, shortWait)
		if ie = asIngestError(t, err); !refused(ie) || ie.Message != wantMessage || strings.Contains(err.Error(), invalid) {
			t.Errorf("wait by %s: got %+v", name, ie)
		}
	}
	if n := len(f.requests()); n != 0 || tokens.calls.Load() != 0 {
		t.Errorf("%d requests and %d token calls for a tag that is not valid UTF-8, want none", n, tokens.calls.Load())
	}
	logs.mustNotContain(t, invalid)
}

func TestTrack6And15_Result(t *testing.T) {
	m, _ := loadTracking(t)
	// The enqueue start time is the answer's Date in UTC; without a readable one, the caller's clock a minute earlier.
	served := time.Date(2026, 11, 26, 10, 0, 3, 0, time.UTC)
	dates := []string{served.Format(http.TimeFormat), "", "not a date"}
	clockMargin := time.Duration(m.Policy.Wait.ClientClockMarginSeconds) * time.Second
	for i, tc := range m.SubmissionStatus {
		date := dates[i%len(dates)]
		f := &fakeTransport{ingest: reply{status: tc.Status, body: tc.Body, date: date}}
		id := uuid.New()
		before := time.Now()
		res, err := trackClient(t, f).IngestStream(context.Background(), "db", "T", srcOf(id),
			IngestOptions{Tracking: TrackingFull, Tag: "nightly"})
		after := time.Now()
		if err != nil {
			t.Fatalf("%d %q: %v", tc.Status, tc.Body, err)
		}
		r := f.requests()
		if string(res.SubmissionStatus) != tc.Expected || res.SourceID != id || res.Tracking != TrackingFull ||
			res.RequestID != r[0].header.Get("x-client-request-id") || len(r) != 1 || res.Tag != "nightly" {
			t.Errorf("%d %q: result %+v after %d requests", tc.Status, tc.Body, res, len(r))
		}
		at := res.EnqueueStartedAt
		if date == dates[0] && !at.Equal(served) ||
			date != dates[0] && (at.Before(before.Add(-clockMargin)) || at.After(after.Add(-clockMargin))) ||
			at.Location() != time.UTC {
			t.Errorf("%d with Date %q: enqueue start %s", tc.Status, date, at)
		}
	}
}

// ACK-2: the option is sent with any level; the service refuses the combination, after one request.
func TestAck2_RefusalReachesTheCaller(t *testing.T) {
	m, _ := loadTracking(t)
	ack := m.AckBeforePublication
	if len(ack.Levels) == 0 {
		t.Fatal("manifest ackBeforePublication.levels is empty")
	}
	var expect map[string]json.RawMessage
	for _, s := range m.Scenarios {
		if s.ID == "ACK-2" {
			expect = s.Expect
		}
	}
	var wantRequests int
	if err := json.Unmarshal(expect["requests"], &wantRequests); err != nil {
		t.Fatalf("manifest ACK-2 expect.requests: %v", err)
	}

	for _, level := range ack.Levels {
		f := &fakeTransport{ingest: reply{status: ack.RefusedByService.Status, body: ack.RefusedByService.Message}}
		_, err := trackClient(t, f).IngestStream(context.Background(), "db", "T", srcOf(uuid.New()),
			IngestOptions{AckBeforePublication: true, Tracking: IngestTracking(level)})

		ie := asIngestError(t, err)
		checkExpect(t, err, expect)
		if ie.StatusCode != ack.RefusedByService.Status || !ie.Permanent() ||
			!strings.Contains(ie.Message, ack.RefusedByService.Message) {
			t.Errorf("%s: got %+v, want the service's permanent refusal", level, ie)
		}

		r := f.requests()
		if len(r) != wantRequests || r[0].props["ackBeforePublication"] != true || r[0].props["tracking"] != level {
			t.Errorf("%s: sent %+v, want %d request with the option and the level", level, r, wantRequests)
		}
	}
}

// ACK-3: with the option on, a 202 is queued whatever its body, a 200 completed, after one request.
func TestAck3_AnswerDecidesTheStatus(t *testing.T) {
	m, _ := loadTracking(t)
	if len(m.AckBeforePublication.Answers) == 0 {
		t.Fatal("manifest ackBeforePublication.answers is empty")
	}

	for _, tc := range m.AckBeforePublication.Answers {
		f := &fakeTransport{ingest: reply{status: tc.Status, body: tc.Body}}
		id := uuid.New()
		res, err := trackClient(t, f).IngestStream(context.Background(), "db", "T", srcOf(id),
			IngestOptions{AckBeforePublication: true})
		if err != nil {
			t.Fatalf("%d %q: %v", tc.Status, tc.Body, err)
		}

		r := f.requests()
		if len(r) != 1 || string(res.SubmissionStatus) != tc.Expected || res.SourceID != id ||
			res.RequestID != r[0].header.Get("x-client-request-id") {
			t.Errorf("%d %q: result %+v after %d requests", tc.Status, tc.Body, res, len(r))
		}
	}
}

func TestTrack7_ErrorsCarryTheSourceID(t *testing.T) {
	id := uuid.New()
	tag := "nightly-tag"
	logs := captureLogs(t)
	check := func(name string, c *DirectIngestClient) {
		t.Helper()
		_, err := c.IngestStream(backstopCtx(t), "db", "T", srcOf(id), IngestOptions{Tag: tag})
		ie := asIngestError(t, err)
		if ie.SourceID != id.String() || ie.RequestID == "" {
			t.Errorf("%s: got %+v", name, ie)
		}
		logs.mustNotContain(t, tag)
	}
	check("non-2xx", trackClient(t, &fakeTransport{ingest: reply{status: 502, body: "bad gateway"}}))
	c, err := NewDirectIngestClient("http://127.0.0.1:1", WithTrustAll(true))
	if err != nil {
		t.Fatal(err)
	}
	check("transport", c)
	srv, _ := holdingServer(t, holdTime)
	c, err = NewDirectIngestClient(srv.URL, WithTrustAll(true), WithIngestTimeout(shortDeadline))
	if err != nil {
		t.Fatal(err)
	}
	check("deadline", c)
}

// ---------------------------------------------------------------- lookup

// lookupCase is a case of a lookup-commands fixture.
type lookupCase struct {
	Name  string `json:"name"`
	Input struct {
		IDs     []string              `json:"ids"`
		Sources []struct{ ID string } `json:"sources"`
		Results []struct {
			ID, Database, Table string
		} `json:"results"`
		WaitIDs  []string `json:"waitIds"`
		Tag      string   `json:"tag"`
		Database *string  `json:"database"` // nil: none
		Table    *string  `json:"table"`
	} `json:"input"`
	ExpectedCommandsNamespaced   []string `json:"expectedCommandsNamespaced"`
	ExpectedCommandsNamespacedEq []string `json:"expectedCommandsNamespacedEq"` // one id as Id ==, read when present
	ExpectedDbs                  []string `json:"expectedDbs"`
	Refused                      bool     `json:"refused"`
}

// commands are the case's expected commands, the single-id twin when it has one.
func (c lookupCase) commands() []string {
	if c.ExpectedCommandsNamespacedEq != nil {
		return c.ExpectedCommandsNamespacedEq
	}
	return c.ExpectedCommandsNamespaced
}

// queuedResults is a queued, fully tracked result of each id, in database and table, with no request id: a terminal row
// of the id ends its wait.
func queuedResults(database, table string, ids ...uuid.UUID) []IngestionResult {
	results := make([]IngestionResult, len(ids))
	for i, id := range ids {
		results[i] = IngestionResult{SourceID: id, SubmissionStatus: IngestSubmissionStatusQueued, Tracking: TrackingFull,
			Database: database, Table: table}
	}
	return results
}

// shortWait is a wait for a test that needs only its first poll. Run it in a synctest bubble: a value that stays pending
// is polled again on virtual time, and the test does not wait.
var shortWait = IngestionWaitOptions{Timeout: 5 * time.Second}

func uuids(ss []string) []uuid.UUID {
	out := make([]uuid.UUID, len(ss))
	for i, s := range ss {
		out[i] = uuid.MustParse(s)
	}
	return out
}

func TestTrack9And10And12_LookupCommands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, dir := loadTracking(t)
		var fx struct {
			Cases []lookupCase `json:"cases"`
		}
		readJSON(t, filepath.Join(dir, m.Database.Fixtures.LookupCommands), &fx)
		// The qualified names of the status query's fixture; its refused ones run through the query (TRACK-26).
		var qualified struct {
			Cases []lookupCase `json:"cases"`
		}
		readJSON(t, filepath.Join(dir, m.StatusQuery.Fixtures.LookupCommands), &qualified)
		fx.Cases = append(fx.Cases, slices.DeleteFunc(qualified.Cases, func(c lookupCase) bool { return c.Refused })...)
		// The rows of the lookup fixture end a wait on its first poll.
		answer := reply{body: fixtureBody(t, dir, m.Fixtures.Response)}
		ctx := context.Background()
		if len(fx.Cases) == 0 {
			t.Fatal("the fixture has no cases")
		}
		for _, tc := range fx.Cases {
			f := &fakeTransport{mgmt: func(int, string) reply { return answer }}
			tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
			c := trackClient(t, f, WithTokenProvider(tokens))
			in := tc.Input
			var db, table string
			if in.Database != nil {
				db = *in.Database
			}
			if in.Table != nil {
				table = *in.Table
			}
			// There are no lookups: ids, sources and a tag go through the query, results and wait ids through the wait (an id
			// as a queued result), whose first poll sends the case's commands. Zero ids are a wait on no result.
			var err error
			waits := false
			switch {
			case in.Tag != "":
				_, err = c.QueryIngestionStatus(ctx, IngestionStatusFilter{Database: db, Table: table, Tag: in.Tag}, 0)
			case in.Sources != nil:
				_, err = c.QueryIngestionStatus(ctx, IngestionStatusFilter{Database: db, Table: table, IDs: uuids(sourceIDs(in.Sources))}, 0)
			case in.Results != nil:
				waits = true
				results := make([]IngestionResult, len(in.Results))
				for i, r := range in.Results {
					results[i] = queuedResults(r.Database, r.Table, uuid.MustParse(r.ID))[0]
				}
				_, err = c.WaitForIngestionStatus(ctx, StatusFiltersOf(results), shortWait)
			case in.WaitIDs != nil:
				waits = true
				_, err = c.WaitForIngestionStatus(ctx, StatusFiltersOf(queuedResults(db, table, uuids(in.WaitIDs)...)), shortWait)
			case len(in.IDs) == 0:
				_, err = c.WaitForIngestionStatus(ctx, StatusFiltersOf(nil), shortWait)
			default:
				var entries []IngestionStatusEntry
				entries, err = c.QueryIngestionStatus(ctx, IngestionStatusFilter{Database: db, Table: table, IDs: uuids(in.IDs)}, 0)
				if err == nil && len(entries) != len(distinct(uuids(in.IDs))) {
					t.Errorf("%s: %d entries for %d ids", tc.Name, len(entries), len(in.IDs))
				}
			}
			got := f.requests()
			expected := tc.commands()
			if tc.Refused {
				want := blankTableText
				if strings.TrimSpace(db) == "" {
					want = blankDatabaseText
				}
				var ie *IngestError
				if !errors.As(err, &ie) || !refused(ie) || !strings.Contains(ie.Message, want) || len(got) != 0 ||
					tokens.calls.Load() != 0 {
					t.Errorf("%s: err = %v with %d requests and %d token calls, want a refusal (%q) and none", tc.Name, err,
						len(got), tokens.calls.Load(), want)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s: %v", tc.Name, err)
			}
			// A wait on pending values polls again at its timeout; the query sends exactly the case's commands.
			if len(got) < len(expected) || !waits && len(got) != len(expected) {
				t.Fatalf("%s: %d commands, want %d", tc.Name, len(got), len(expected))
			}
			for i, r := range got {
				h := r.header
				if i < len(expected) && (r.command != expected[i] || r.db != tc.ExpectedDbs[i]) {
					t.Errorf("%s: command %d = %q on %q, want %q on %q", tc.Name, i, r.command, r.db, expected[i],
						tc.ExpectedDbs[i])
				}
				id, ok := strings.CutPrefix(h.Get("x-client-request-id"), trackPrefix+".mgmt;")
				if _, err := uuid.Parse(id); !ok || err != nil || h.Get("x-ms-client-request-id") != "" {
					t.Errorf("%s: request id headers %v", tc.Name, h)
				}
				if r.options["request_read_only"] != true || h.Get("Authorization") != "Bearer tok" ||
					h.Get("x-ms-app") != "app1" || h.Get("x-ms-user") != "user1" {
					t.Errorf("%s: options %v, headers %v", tc.Name, r.options, h)
				}
			}
		}
	})
}

// sourceIDs are the ids of a fixture's sources.
func sourceIDs(sources []struct{ ID string }) []string {
	out := make([]string, len(sources))
	for i, s := range sources {
		out[i] = s.ID
	}
	return out
}

// DB-11: a source id reused in another database or table takes no row of the other one, and a wait over such
// pairs ends on each pair's own row.
func TestDB11_ASourceIdInAnotherTargetDoesNotTakeThatTargetsRow(t *testing.T) {
	m, dir := loadTracking(t)
	body := fixtureBody(t, dir, m.Fixtures.Response)
	id := uuid.MustParse(m.Lookup.IDs["a"])
	pairs := map[string][2][2]string{
		"another database":           {{"tenant_a", "Events"}, {"tenant_b", "Events"}},
		"same database, other table": {{"tenant_a", "Events"}, {"tenant_a", "Logs"}},
	}
	for name, p := range pairs {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &fakeTransport{mgmt: func(n int, _ string) reply {
					if n == 0 {
						return reply{body: body}
					}
					return reply{body: `{"Tables":[]}`}
				}}
				results := append(queuedResults(p[0][0], p[0][1], id), queuedResults(p[1][0], p[1][1], id)...)

				res, err := trackClient(t, f).WaitForIngestionStatus(context.Background(), StatusFiltersOf(results), shortWait)

				// The first poll sends one command per pair; the second pair, still pending, is polled again until the timeout.
				st := res.Statuses
				if err != nil || len(f.requests()) < 2 || !st[0].HasRows() || st[1].HasRows() {
					t.Fatalf("err = %v, %d requests, want two or more and rows for the first pair only: %+v", err,
						len(f.requests()), st)
				}
				for i, scope := range p {
					want := "Database=='" + scope[0] + "' and Namespace=='' and Table=='" + scope[1] + "'"
					if got := f.requests()[i].command; !strings.Contains(got, want) {
						t.Errorf("command %d = %q, want the scope %s", i, got, want)
					}
				}
			})
		})
	}
}

// A quote or backslash in a database, namespace or table name is escaped, so it cannot end the literal and add a
// predicate of its own.
func TestStatusScope_EscapesQuotesInNames(t *testing.T) {
	f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: `{"Tables":[]}`} }}
	_, _ = trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db' or 1==1 or Database=='x", Table: `n\s'::T'x`, IDs: []uuid.UUID{uuid.New()}}, 0)

	reqs := f.requests()
	want := `Database=='db\' or 1==1 or Database==\'x' and Namespace=='n\\s\'' and Table=='T\'x'`
	if len(reqs) != 1 || !strings.Contains(reqs[0].command, want) {
		t.Fatalf("requests = %+v, want one command with the scope %s", reqs, want)
	}
}

// DB-12: a result with a blank database or table is refused before anything is sent, ahead of the wait's tracking check.
func TestDB12_AResultWithABlankDatabaseOrTableIsRefused(t *testing.T) {
	ok := IngestionResult{SourceID: uuid.New(), RequestID: trackPrefix + ".ingest;" + uuid.NewString(),
		SubmissionStatus: IngestSubmissionStatusQueued, Tracking: TrackingFull, Database: "db", Table: "T"}
	blanks := map[string]func(*IngestionResult){
		"empty database": func(r *IngestionResult) { r.Database = "" },
		"blank database": func(r *IngestionResult) { r.Database = "  " },
		"empty table":    func(r *IngestionResult) { r.Table = "" },
		"blank table":    func(r *IngestionResult) { r.Table = " \t" },
	}
	for name, blank := range blanks {
		// FailuresOnly would be refused by the wait's tracking check: the name check comes first.
		for _, tracking := range []IngestTracking{TrackingFull, TrackingFailuresOnly} {
			t.Run(name+"/"+string(tracking), func(t *testing.T) {
				bad := ok
				bad.Tracking = tracking
				blank(&bad)
				// A tag alone counts first: nothing queued ends the wait after that one command.
				f := &fakeTransport{mgmt: func(_ int, command string) reply {
					if strings.Contains(command, "summarize") {
						return waitAnswer{Count: &countAnswer{}}.reply()
					}
					return reply{body: `{"Tables":[]}`}
				}}
				tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
				c := trackClient(t, f, WithTokenProvider(tokens))
				results := []IngestionResult{ok, bad}

				_, err := c.WaitForIngestionStatus(context.Background(), StatusFiltersOf(results), IngestionWaitOptions{Timeout: time.Second})

				var ie *IngestError
				if !errors.As(err, &ie) || !refused(ie) || !strings.Contains(ie.Message, "must not be blank") {
					t.Errorf("err = %v, want a refusal for a blank name", err)
				}
				if len(f.requests()) != 0 || tokens.calls.Load() != 0 {
					t.Errorf("%d requests and %d token calls, want none", len(f.requests()), tokens.calls.Load())
				}
			})
		}
	}
}

func TestDB11_AWaitOverTablesOfOneDatabaseEndsOnEachTablesOwnRow(t *testing.T) {
	events, logs := uuid.New(), uuid.New()
	eventsReq, logsReq := trackPrefix+".ingest;"+uuid.NewString(), trackPrefix+".ingest;"+uuid.NewString()
	rowOf := func(id uuid.UUID, req, status string) reply {
		return waitAnswer{Rows: []map[string]string{{"Id": id.String(), "RequestId": req, "Status": status,
			"StartedOn": "2026-11-03T10:00:00Z"}}}.reply()
	}
	f := &fakeTransport{mgmt: func(_ int, cmd string) reply {
		if strings.Contains(cmd, "Table=='Events'") {
			return rowOf(events, eventsReq, "Succeeded")
		}
		return rowOf(logs, logsReq, "Failed")
	}}
	results := []IngestionResult{
		{SourceID: events, RequestID: eventsReq, SubmissionStatus: IngestSubmissionStatusQueued, Tracking: TrackingFull,
			Database: "tenant_a", Table: "Events"},
		{SourceID: logs, RequestID: logsReq, SubmissionStatus: IngestSubmissionStatusQueued, Tracking: TrackingFull,
			Database: "tenant_a", Table: "Logs"},
	}

	res, err := trackClient(t, f).WaitForIngestionStatus(context.Background(), StatusFiltersOf(results), IngestionWaitOptions{Timeout: time.Second})

	if err != nil || res.TimedOut() || len(res.Pending) != 0 || len(f.requests()) != 2 {
		t.Fatalf("err = %v, timedOut %v, pending %d, %d requests, want two requests and no pending", err, res.TimedOut(),
			len(res.Pending), len(f.requests()))
	}
	if st := res.Statuses; st[0].Latest().Status != IngestionStateSucceeded || st[1].Latest().Status != IngestionStateFailed {
		t.Fatalf("statuses = %v, want Succeeded then Failed", st)
	}
}

func TestTrack11And16_ResponseMapping(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, dir := loadTracking(t)
		body := fixtureBody(t, dir, m.Fixtures.Response)
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: body} }}
		ids := []uuid.UUID{uuid.MustParse(m.Lookup.IDs["a"]), uuid.MustParse(m.Lookup.IDs["b"]), uuid.MustParse(m.Lookup.IDs["c"])}
		res, err := trackClient(t, f).WaitForIngestionStatus(context.Background(), StatusFiltersOf(queuedResults("db", "T", ids...)), shortWait)
		if err != nil {
			t.Fatal(err)
		}
		st := res.Statuses
		if len(m.Lookup.Expected) == 0 {
			t.Fatal("the manifest has no expected lookup")
		}
		for i, want := range m.Lookup.Expected {
			got := st[i]
			if got.ID.String() != want.ID || got.HasRows() != want.HasRows || len(got.Rows) != len(want.Rows) {
				t.Fatalf("status %d = %+v, want %s with %d rows", i, got, want.ID, len(want.Rows))
			}
			if want.HasRows && got.Latest() != &got.Rows[0] {
				t.Errorf("status %d: Latest is not the newest row", i)
			}
			for j, w := range want.Rows {
				r := got.Rows[j]
				if r.ID != got.ID || r.RequestID != w.RequestID || string(r.Status) != w.Status ||
					r.StartedOn.Format(time.RFC3339) != w.StartedOn.ISO {
					t.Errorf("row %d.%d = %+v, want %+v", i, j, r, w)
				}
				if w.Tag != nil && r.Tag != *w.Tag || w.Duration != nil && r.Duration.Milliseconds() != w.Duration.TotalMillis {
					t.Errorf("row %d.%d: tag %q, duration %s", i, j, r.Tag, r.Duration)
				}
				if (w.FailureDetails == nil) != (r.FailureDetails == nil) || w.FailureDetails != nil &&
					(r.FailureDetails.ErrorCode != w.FailureDetails.ErrorCode ||
						string(r.FailureDetails.FailureKind) != w.FailureDetails.FailureKind) {
					t.Errorf("row %d.%d: failure %+v, want %+v", i, j, r.FailureDetails, w.FailureDetails)
				}
			}
		}
	})
}

func TestTrack13_ResponseVariants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, dir := loadTracking(t)
		lookup := func(rel string) ([]IngestionStatus, *fakeTransport, error) {
			body := fixtureBody(t, dir, rel)
			f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: body} }}
			ids := []uuid.UUID{uuid.MustParse(m.Lookup.IDs["a"]), uuid.MustParse(m.Lookup.IDs["b"])}
			res, err := trackClient(t, f).WaitForIngestionStatus(context.Background(), StatusFiltersOf(queuedResults("db", "T", ids...)), shortWait)
			return res.Statuses, f, err
		}
		if len(m.Fixtures.ResponseVariants) == 0 {
			t.Fatal("the manifest has no response variants")
		}
		for name, rel := range m.Fixtures.ResponseVariants {
			st, f, err := lookup(rel)
			if name == "missing_required" {
				ie := asIngestError(t, err)
				if ie.RequestID != f.requests()[0].header.Get("x-client-request-id") || st != nil {
					t.Errorf("%s: got %+v", name, ie)
				}
				// A row the answer carries but the SDK cannot read is the service's: its status, permanent.
				if ie.StatusCode != 200 || ie.Origin() != OriginService || !ie.Permanent() {
					t.Errorf("%s: status %d origin %s permanent %v, want 200 service permanent", name, ie.StatusCode, ie.Origin(), ie.Permanent())
				}
				continue
			}
			if err != nil || len(st[0].Rows) != 1 || len(st[1].Rows) != 2 {
				t.Fatalf("%s: %v %+v", name, err, st)
			}
			switch name {
			case "unknown_status":
				if r := st[0].Rows[0]; r.Status != IngestionStateOther || r.OtherStatus != "Cancelled" {
					t.Errorf("%s: row %+v", name, r)
				}
			case "unknown_failure_kind":
				if d := st[1].Rows[1].FailureDetails; d.FailureKind != IngestionFailureKindOther || d.OtherFailureKind != "Weird" {
					t.Errorf("%s: failure %+v", name, d)
				}
			case "missing_optional":
				if r := st[0].Rows[0]; r.Tag != "" || r.Duration != 0 {
					t.Errorf("%s: row %+v", name, r)
				}
			}
		}
		// the captured answer of a real cluster is read through the client into its three ids, newest first
		body := fixtureBody(t, dir, m.Fixtures.Captured)
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: body} }}
		entries, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", Tag: "t"}, 0)
		if err != nil || len(entries) != 3 || entries[0].Status != IngestionStateFailed || entries[0].ErrorCode == "" ||
			entries[1].Status != IngestionStateSucceeded || entries[2].Status != IngestionStateSucceeded {
			t.Fatalf("captured: %v %+v", err, entries)
		}
		for i, id := range []string{"9b433700-7339-43c3-bb90-88533223153d", "bf1bbe41-4eea-4770-86ca-3eed308db9f1",
			"87b29ae5-c6ad-4b67-ae18-6350cc7e2fdf"} {
			if entries[i].ID.String() != id {
				t.Errorf("captured entry %d is %s, want %s", i, entries[i].ID, id)
			}
		}
	})
}

func TestTrack14_LookupFailures(t *testing.T) {
	m, dir := loadTracking(t)
	inBand := fixtureBody(t, dir, m.Fixtures.InBandError)
	// The engine's "queue cannot be read" (503) is transient and its "queued items it cannot read" (501) is permanent.
	cases := map[string]struct {
		rep       reply
		status    int
		permanent bool
	}{
		"500":     {reply{status: 500, body: "boom"}, 500, false},
		"in-band": {reply{body: inBand}, 200, true},
		"503":     {reply{status: 503, body: "unavailable"}, 503, false},
		"501":     {reply{status: 501, body: "not implemented"}, 501, true},
	}
	for name, tc := range cases {
		f := &fakeTransport{mgmt: func(int, string) reply { return tc.rep }}
		_, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", IDs: []uuid.UUID{uuid.New()}}, 0)
		ie := asIngestError(t, err)
		r := f.requests()
		if len(r) != 1 || ie.RequestID != r[0].header.Get("x-client-request-id") || ie.SourceID != "" ||
			ie.StatusCode != tc.status || ie.Permanent() != tc.permanent {
			t.Errorf("%s: got %+v after %d requests", name, ie, len(r))
		}
		wantSuffix(t, err, ie)
	}
}

func TestLookup_DeadlineIsAnIngestError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{hold: true} }}
		c := trackClient(t, f)
		_, err := c.QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "tenant_x", Table: "T", IDs: []uuid.UUID{uuid.New()}}, 5*time.Second)
		ie := asIngestError(t, err)
		if ie.StatusCode != 0 || ie.RequestID != f.requests()[0].header.Get("x-client-request-id") ||
			time.Since(f.start) != 5*time.Second {
			t.Errorf("got %+v at %s", ie, time.Since(f.start))
		}
		sent := len(f.requests())
		_, err = c.QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "tenant_x", Table: "T", IDs: []uuid.UUID{uuid.New()}}, -time.Second)
		if err == nil || !strings.Contains(err.Error(), "must not be negative") || len(f.requests()) != sent {
			t.Errorf("a negative lookupTimeout: err = %v, %d new requests, want the refusal and none", err, len(f.requests())-sent)
		}
	})
}

// ---------------------------------------------------------------- status query

// queryInput is the input of a status query case; a case without a database or table queries db and t.
type queryInput struct {
	IDs      []string `json:"ids"`
	Tag      string   `json:"tag"`
	Database *string  `json:"database"`
	Table    *string  `json:"table"`
}

func (in queryInput) run(c *DirectIngestClient) ([]IngestionStatusEntry, error) {
	database, table := "db", "t"
	if in.Database != nil {
		database = *in.Database
	}
	if in.Table != nil {
		table = *in.Table
	}
	return c.QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: database, Table: table, IDs: uuids(in.IDs), Tag: in.Tag}, 0)
}

// queryCase is a case of the status query's command fixture.
type queryCase struct {
	Name               string     `json:"name"`
	Input              queryInput `json:"input"`
	ExpectedCommands   []string   `json:"expectedCommands"`
	ExpectedCommandsEq []string   `json:"expectedCommandsEq"` // one id as Id ==, read when present
	ExpectedDbs        []string   `json:"expectedDbs"`
	Refused            bool       `json:"refused"`
}

func TestTrack25And26_QueryCommandsAndRefusals(t *testing.T) {
	m, dir := loadTracking(t)
	var fx struct {
		Cases []queryCase `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, m.StatusQuery.Fixtures.Commands), &fx)
	// A qualified name with an empty segment is refused too (TRACK-26).
	var qualified struct {
		Cases []lookupCase `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, m.StatusQuery.Fixtures.LookupCommands), &qualified)
	for _, q := range qualified.Cases {
		if q.Refused {
			fx.Cases = append(fx.Cases, queryCase{Name: q.Name, Input: queryInput{IDs: q.Input.IDs, Database: q.Input.Database, Table: q.Input.Table}, Refused: true})
		}
	}
	if len(fx.Cases) == 0 {
		t.Fatal("the fixture has no cases")
	}
	for _, tc := range fx.Cases {
		if tc.ExpectedCommandsEq != nil {
			tc.ExpectedCommands = tc.ExpectedCommandsEq
		}
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: `{"Tables":[]}`} }}
		tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
		c := trackClient(t, f, WithTokenProvider(tokens))

		entries, err := tc.Input.run(c)

		got := f.requests()
		if !tc.Refused && err != nil {
			t.Fatalf("%s: %v", tc.Name, err)
		}
		if !tc.Refused && len(tc.Input.IDs) > 0 {
			// One entry per distinct id, in the order given, NotFound for the empty answer.
			var want []uuid.UUID
			for _, id := range uuids(tc.Input.IDs) {
				if !slices.Contains(want, id) {
					want = append(want, id)
				}
			}
			if len(entries) != len(want) {
				t.Fatalf("%s: %d entries, want %d", tc.Name, len(entries), len(want))
			}
			for i, e := range entries {
				if e.ID != want[i] || e.Status != IngestionStateNotFound {
					t.Errorf("%s: entry %d = %+v, want %s NotFound", tc.Name, i, e, want[i])
				}
			}
		}
		if tc.Refused {
			var ie *IngestError
			if !errors.As(err, &ie) || !refused(ie) || len(got) != 0 || tokens.calls.Load() != 0 {
				t.Errorf("%s: err = %v with %d requests and %d token calls, want a refusal and none", tc.Name, err, len(got),
					tokens.calls.Load())
			}
			continue
		}
		if err != nil || len(got) != len(tc.ExpectedCommands) {
			t.Fatalf("%s: err = %v, %d commands, want %d", tc.Name, err, len(got), len(tc.ExpectedCommands))
		}
		for i, r := range got {
			if r.command != tc.ExpectedCommands[i] || r.db != tc.ExpectedDbs[i] || r.options["request_read_only"] != true {
				t.Errorf("%s: command %d = %q on %q, options %v, want %q on %q, read-only", tc.Name, i, r.command, r.db, r.options,
					tc.ExpectedCommands[i], tc.ExpectedDbs[i])
			}
		}
	}
}

// TRACK-27, TRACK-28 and TRACK-38: the query's entries, by ids and by tag, and one entry per request sent without an id.
func TestTrack27And28_QueryAnswers(t *testing.T) {
	m, dir := loadTracking(t)
	for _, file := range []string{m.StatusQuery.Fixtures.Answers, m.StatusQuery.IdlessByRequest.Fixtures.Answers} {
		runQueryAnswers(t, dir, file)
	}
}

func runQueryAnswers(t *testing.T, dir, file string) {
	t.Helper()
	var fx struct {
		Response string `json:"response"`
		Cases    []struct {
			Name       string     `json:"name"`
			Input      queryInput `json:"input"`
			Response   string     `json:"response"`
			AnswerRows []int      `json:"answerRows"`
			Entries    []struct {
				ID, Tag, Status, SourceKind                           string
				OtherStatus, OtherSourceKind, ErrorCode, ErrorDetails *string
			} `json:"entries"`
		} `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, file), &fx)
	states := map[string]IngestionState{"inProgress": IngestionStateInProgress, "succeeded": IngestionStateSucceeded,
		"failed": IngestionStateFailed, "notFound": IngestionStateNotFound, "other": IngestionStateOther}
	kinds := map[string]IngestionSourceKind{"notReported": IngestionSourceKindNotReported, "inline": IngestionSourceKindInline,
		"queuedForSize": IngestionSourceKindQueuedForSize, "queuedForThrottling": IngestionSourceKindQueuedForThrottling,
		"queued": IngestionSourceKindQueued, "other": IngestionSourceKindOther}
	text := func(p *string) string {
		if p == nil {
			return ""
		}
		return *p
	}
	if len(fx.Cases) == 0 {
		t.Fatal("the fixture has no cases")
	}
	for _, tc := range fx.Cases {
		// The server answers only the case's rows, as the engine would for its command.
		rel := fx.Response
		if tc.Response != "" {
			rel = tc.Response
		}
		var body struct{ Tables []map[string]json.RawMessage }
		if err := json.Unmarshal([]byte(fixtureBody(t, dir, rel)), &body); err != nil {
			t.Fatal(err)
		}
		var all, picked []json.RawMessage
		_ = json.Unmarshal(body.Tables[0]["Rows"], &all)
		for _, i := range tc.AnswerRows {
			picked = append(picked, all[i])
		}
		body.Tables[0]["Rows"], _ = json.Marshal(picked)
		answer, _ := json.Marshal(body)
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: string(answer)} }}

		entries, err := tc.Input.run(trackClient(t, f))

		if err != nil || len(entries) != len(tc.Entries) {
			t.Fatalf("%s: err = %v, %d entries, want %d", tc.Name, err, len(entries), len(tc.Entries))
		}
		for i, w := range tc.Entries {
			want := IngestionStatusEntry{ID: uuid.MustParse(w.ID), Tag: w.Tag, Status: states[w.Status], OtherStatus: text(w.OtherStatus),
				SourceKind: kinds[w.SourceKind], OtherSourceKind: text(w.OtherSourceKind), ErrorCode: text(w.ErrorCode),
				ErrorDetails: text(w.ErrorDetails)}
			if entries[i] != want {
				t.Errorf("%s: entry %d = %+v, want %+v", tc.Name, i, entries[i], want)
			}
		}
	}
}

// TRACK-27: more ids than a command takes are asked in several commands, and answered in the order given.
func TestTrack27_IdsBeyondOneChunkAreAskedInSeveralCommandsAndAnsweredInInputOrder(t *testing.T) {
	ids := make([]uuid.UUID, 150)
	for i := range ids {
		ids[i] = uuid.New()
	}
	settled := []uuid.UUID{ids[10], ids[120]}
	// Each command is answered with the rows of the settled ids it names.
	f := &fakeTransport{mgmt: func(_ int, cmd string) reply {
		var rows []map[string]string
		for _, id := range settled {
			if strings.Contains(cmd, id.String()) {
				rows = append(rows, map[string]string{"Id": id.String(), "RequestId": trackPrefix + ".ingest;" + id.String(),
					"Status": "Succeeded", "StartedOn": "2026-11-03T10:00:00Z"})
			}
		}
		return waitAnswer{Rows: rows}.reply()
	}}

	entries, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "t", IDs: ids}, 0)

	if err != nil || len(f.requests()) != 2 || len(entries) != 150 {
		t.Fatalf("err = %v, %d requests, %d entries, want 2 and 150", err, len(f.requests()), len(entries))
	}
	for i, e := range entries {
		want := IngestionStateNotFound
		if slices.Contains(settled, ids[i]) {
			want = IngestionStateSucceeded
		}
		if e.ID != ids[i] || e.Status != want {
			t.Errorf("entry %d = %+v, want %s %s", i, e, ids[i], want)
		}
	}
}

// TRACK-28: a status row reads the in-progress state, the source kind and the namespace; without the column the source
// kind is not reported.
func TestTrack28_ARowReadsTheInProgressStateTheSourceKindAndTheNamespace(t *testing.T) {
	m, dir := loadTracking(t)
	read := func(rel string) []IngestionStatusRow {
		var resp wire.ManagementResponse
		if err := json.Unmarshal([]byte(fixtureBody(t, dir, rel)), &resp); err != nil {
			t.Fatal(err)
		}
		rows, err := readStatusRows(&resp.Tables[0])
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}

	rows := read(m.StatusQuery.Fixtures.Response)
	older := read(m.StatusQuery.Fixtures.ResponseVariants["no_source_kind"])
	if len(rows) == 0 || len(older) == 0 {
		t.Fatalf("the fixtures have %d and %d rows", len(rows), len(older))
	}

	if r := rows[0]; r.Status != IngestionStateInProgress || r.OtherStatus != "" || r.SourceKind != IngestionSourceKindQueuedForSize ||
		r.Namespace != "sales::api" || r.ServiceCorrelationID != uuid.Nil {
		t.Errorf("an in-progress row = %+v", r)
	}
	if !slices.ContainsFunc(rows, func(r IngestionStatusRow) bool {
		return r.SourceKind == IngestionSourceKindOther && r.OtherSourceKind == "DirectIngestQueuedForSomethingNew"
	}) {
		t.Error("an unknown source kind is not read as Other with its text")
	}
	for _, r := range older {
		if r.SourceKind != IngestionSourceKindNotReported || r.OtherSourceKind != "" || r.Namespace != "sales::api" {
			t.Errorf("a row without a SourceKind column = %+v", r)
		}
	}
}

// TRACK-25: a tag is sent in a KQL string literal escaped as the contract says, and no more: the bytes are the same in
// every SDK.
func TestTrack25_ATagIsEscapedAsTheContractSays(t *testing.T) {
	f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: `{"Tables":[]}`} }}

	_, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "t", Tag: "a<b>&\u2028\"c\\\n"}, 0)

	if err != nil || len(f.requests()) != 1 || !strings.HasSuffix(f.requests()[0].command,
		"| where Tag == \"a<b>&\u2028\\\"c\\\\\\n\" | order by StartedOn desc") {
		t.Errorf("err = %v, commands %v", err, f.requests())
	}
}

// TRACK-13: a row the SDK cannot read fails the query with the status of the answer that carried it, naming the row and
// the column: a null in a required column, a value that is not a guid, a cell of the wrong JSON type.
func TestTrack13_AnUnreadableRowNamesItsRowAndColumn(t *testing.T) {
	const id = "7f3c1a2e-0b4d-4c6e-8a1f-2b3c4d5e6f70"
	answer := func(columns []string, cells ...string) string {
		var cols []string
		for _, c := range columns {
			cols = append(cols, `{"ColumnName":"`+c+`","DataType":"String"}`)
		}
		return `{"Tables":[{"TableName":"Table_0","Columns":[` + strings.Join(cols, ",") + `],"Rows":[[` + strings.Join(cells, ",") + `]]}]}`
	}
	required := []string{"Id", "RequestId", "Status", "StartedOn", "Tag"}
	ok := []string{`"` + id + `"`, `"req"`, `"Succeeded"`, `"2026-11-03T10:00:00Z"`, `"t"`}
	with := func(i int, cell string) []string { return slices.Concat(ok[:i], []string{cell}, ok[i+1:]) }
	cases := map[string]struct{ body, want string }{
		"null RequestId": {answer(required, with(1, "null")...), "status row 1: column 'RequestId': is null"},
		"null Status":    {answer(required, with(2, "null")...), "status row 1: column 'Status': is null"},
		"a number in Id": {answer(required, with(0, "5")...), "status row 1: column 'Id': holds a JSON number, not a string"},
		"a number in RequestId": {answer(required, with(1, "5")...),
			"status row 1: column 'RequestId': holds a JSON number, not a string"},
		"a number in ServiceCorrelationId": {answer(append(slices.Clone(required), "ServiceCorrelationId"), append(slices.Clone(ok), "5")...),
			"status row 1: column 'ServiceCorrelationId': holds a JSON number, not a string"},
		"not a guid":       {answer(required, with(0, `"nope"`)...), "status row 1: column 'Id': not a guid: nope"},
		"a number in Tag":  {answer(required, with(4, "5")...), "status row 1: column 'Tag': holds a JSON number, not a string"},
		"a bad StartedOn":  {answer(required, with(3, `"soon"`)...), "status row 1: column 'StartedOn': not a datetime: soon"},
		"no required name": {answer(required[1:], ok[1:]...), "the ingestion status has no Id column"},
	}
	for name, tc := range cases {
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: tc.body} }}

		_, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", IDs: []uuid.UUID{uuid.MustParse(id)}}, 0)

		ie := asIngestError(t, err)
		if ie.StatusCode != 200 || !strings.Contains(ie.Message, tc.want) || ie.RequestID == "" {
			t.Errorf("%s: got status %d, %q, request id %q, want %q", name, ie.StatusCode, ie.Message, ie.RequestID, tc.want)
		}
	}
	// An empty string is a value, not a null: the row reads, with no request id, or with a status it does not know.
	for name, cells := range map[string][]string{"empty RequestId": with(1, `""`), "empty Status": with(2, `""`)} {
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: answer(required, cells...)} }}
		entries, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", IDs: []uuid.UUID{uuid.MustParse(id)}}, 0)
		if err != nil || len(entries) != 1 || (name == "empty Status") != (entries[0].Status == IngestionStateOther) {
			t.Errorf("%s: %v %+v", name, err, entries)
		}
	}
	// A column repeated in the answer keeps its first cell.
	f := &fakeTransport{mgmt: func(int, string) reply {
		return reply{body: answer(append(slices.Clone(required), "Tag"), append(slices.Clone(ok), `"second"`)...)}
	}}
	entries, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", IDs: []uuid.UUID{uuid.MustParse(id)}}, 0)
	if err != nil || len(entries) != 1 || entries[0].Tag != "t" {
		t.Errorf("repeated column: %v %+v, want the first cell", err, entries)
	}
}

// A command that fails after an earlier one answered is the query's failure, with the failed command's request
// id and no partial answer.
func TestTrack14_ASecondChunkThatFailsFailsTheQuery(t *testing.T) {
	ids := make([]uuid.UUID, 150)
	for i := range ids {
		ids[i] = uuid.New()
	}
	f := &fakeTransport{mgmt: func(n int, _ string) reply {
		if n == 0 {
			return waitAnswer{Rows: []map[string]string{{"Id": ids[0].String(), "RequestId": "req", "Status": "Succeeded",
				"StartedOn": "2026-11-03T10:00:00Z"}}}.reply()
		}
		return reply{status: 503, body: "unavailable"}
	}}

	entries, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "t", IDs: ids}, 0)

	ie := asIngestError(t, err)
	r := f.requests()
	if entries != nil || len(r) != 2 || ie.StatusCode != 503 || ie.RequestID != r[1].header.Get("x-client-request-id") {
		t.Errorf("entries %v, %d requests, got %+v, want no entries, two requests and the second one's request id", entries, len(r), ie)
	}
}

// ---------------------------------------------------------------- wait

type waitCase struct {
	Name                 string  `json:"name"`
	TimeoutSeconds       float64 `json:"timeoutSeconds"`
	LookupTimeoutSeconds float64 `json:"lookupTimeoutSeconds"`
	FastIntervalSeconds  float64 `json:"fastIntervalSeconds"`
	FastPhaseSeconds     float64 `json:"fastPhaseSeconds"`
	SlowIntervalSeconds  float64 `json:"slowIntervalSeconds"`
	CancelAtSeconds      float64 `json:"cancelAtSeconds"`
	Values               struct {
		// Database, Table, Tag and StartedOn are a wait by values; Result a filter of one result.
		Database  string         `json:"database"`
		Table     string         `json:"table"`
		Tag       string         `json:"tag"`
		StartedOn string         `json:"startedOn"`
		Result    *fixtureResult `json:"result"`
		IDs       []string       `json:"ids"`
		Results   []struct {
			SourceID         string `json:"sourceId"`
			RequestID        string `json:"requestId"`
			SubmissionStatus string `json:"submissionStatus"`
			Tracking         string `json:"tracking"`
		} `json:"results"`
	} `json:"values"`
	Answers            []waitAnswer `json:"answers"`
	ThenAnswer         waitAnswer   `json:"thenAnswer"`
	ExpectedPollTimes  []float64    `json:"expectedPollTimes"`
	ExpectedPollValues [][]string   `json:"expectedPollValues"`
	ExpectedCommands   []string     `json:"expectedCommands"`
	ExpectedReturn     struct {
		StatusIDs            []string `json:"statusIds"`
		Text                 string   `json:"text"`
		Kind                 string   `json:"kind"`
		At                   float64  `json:"at"`
		TimedOut             bool     `json:"timedOut"`
		Found                []string `json:"found"`
		Pending              []string `json:"pending"`
		Settled              []string `json:"settled"`
		Status               *int     `json:"status"`
		RequestIDOfPoll      int      `json:"requestIdOfPoll"`
		HeldRequestCancelled bool     `json:"heldRequestCancelled"`
	} `json:"expectedReturn"`
}

type waitAnswer struct {
	Rows   []map[string]string `json:"rows"`
	Status int                 `json:"status"`
	Hold   bool                `json:"hold"`
	// Count is the answer of a tag wait's count command: one row of Total, Active and StartedOn (null when none).
	Count *countAnswer `json:"count"`
}

type countAnswer struct {
	Total, Active int64
	StartedOn     *string
}

// fixtureResult is an ingest result as the fixtures write it.
type fixtureResult struct {
	SourceID         string `json:"sourceId"`
	RequestID        string `json:"requestId"`
	SubmissionStatus string `json:"submissionStatus"`
	Tracking         string `json:"tracking"`
	Database         string `json:"database"`
	Table            string `json:"table"`
	Tag              string `json:"tag"`
	EnqueueStartedAt string `json:"enqueueStartedAt"`
}

func (r fixtureResult) result(t *testing.T) IngestionResult {
	return IngestionResult{SourceID: uuid.MustParse(r.SourceID), RequestID: r.RequestID,
		SubmissionStatus: IngestSubmissionStatus(r.SubmissionStatus), Tracking: IngestTracking(r.Tracking),
		Database: r.Database, Table: r.Table, Tag: r.Tag, EnqueueStartedAt: instant(t, r.EnqueueStartedAt)}
}

// instant is an ISO 8601 instant of a fixture, zero for none.
func instant(t *testing.T, s string) time.Time {
	t.Helper()
	if s == "" {
		return time.Time{}
	}
	v, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// reply renders the answer as a .show ingestion status response of the four columns given.
func (a waitAnswer) reply() reply {
	if a.Hold || a.Status != 0 {
		return reply{hold: a.Hold, status: a.Status}
	}
	if a.Count != nil {
		b, _ := json.Marshal(map[string]any{"Tables": []any{map[string]any{"TableName": "Table_0",
			"Columns": []any{map[string]string{"ColumnName": "Total", "DataType": "Int64"},
				map[string]string{"ColumnName": "Active", "DataType": "Int64"},
				map[string]string{"ColumnName": "StartedOn", "DataType": "DateTime"}},
			"Rows": [][]any{{a.Count.Total, a.Count.Active, a.Count.StartedOn}}}}})
		return reply{body: string(b)}
	}
	cols := []string{"Id", "RequestId", "Status", "StartedOn", "SourceKind"}
	var rows [][]string
	for _, r := range a.Rows {
		rows = append(rows, []string{r["Id"], r["RequestId"], r["Status"], r["StartedOn"], r["SourceKind"]})
	}
	var columns []map[string]string
	for _, c := range cols {
		columns = append(columns, map[string]string{"ColumnName": c, "DataType": "String"})
	}
	b, _ := json.Marshal(map[string]any{"Tables": []any{map[string]any{"TableName": "Table_0", "Columns": columns,
		"Rows": rows}}})
	return reply{body: string(b)}
}

func secs(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// TRACK-33: each case runs with the keys of its firstAfterInterval object, the schedule of policy.wait.schedule.
func TestTrack17To20And23And24_WaitScript(t *testing.T) {
	m, dir := loadTracking(t)
	var fx struct {
		Cases []json.RawMessage `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, m.Fixtures.Wait), &fx)
	for _, raw := range fx.Cases {
		var tc waitCase
		decodeWith(t, raw, &tc, "firstAfterInterval")
		t.Run(tc.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runWaitCase(t, tc) })
		})
	}
}

// TRACK-31, TRACK-32, TRACK-36, TRACK-37: the wait by values, each case with its withStartMargin, withDerivedStart and
// withQueuedTagWait keys. The
// start line names a tag as given and never logs it.
func TestTrack31To32And36To37_WaitByValues(t *testing.T) {
	m, dir := loadTracking(t)
	var fx struct {
		Cases []json.RawMessage `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, m.WaitByValues.Fixtures.Wait), &fx)
	if len(fx.Cases) == 0 {
		t.Fatal("the fixture has no cases")
	}
	for _, raw := range fx.Cases {
		var tc waitCase
		decodeWith(t, raw, &tc, "withStartMargin", "withDerivedStart", "withQueuedTagWait")
		t.Run(tc.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runWaitCase(t, tc) })
		})
	}
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		c := trackClient(t, &fakeTransport{mgmt: func(int, string) reply { return waitAnswer{Count: &countAnswer{}}.reply() }},
			WithLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))))
		_, err := c.WaitForIngestionStatus(context.Background(), []IngestionStatusFilter{{Database: "db", Table: "t",
			Tag: "secret-tag"}}, IngestionWaitOptions{Timeout: time.Second})
		if err != nil || !strings.Contains(buf.String(), "tag=given") || strings.Contains(buf.String(), "secret-tag") {
			t.Errorf("err = %v, log %q: want tag=given and no tag", err, buf.String())
		}
	})
}

// TRACK-30: the start time through the query, sent as given, and the wait's first poll, five minutes earlier; a start
// time with neither ids nor tag is refused before any token or request. The two captured responses parse.
func TestTrack30_StartTimeCommands(t *testing.T) {
	m, dir := loadTracking(t)
	type startTimeCase struct {
		Name  string `json:"name"`
		Input struct {
			Database, Table, Tag, StartedOn string
			IDs                             []string `json:"ids"`
		} `json:"input"`
		ExpectedCommands     []string `json:"expectedCommands"`
		ExpectedWaitCommands []string `json:"expectedWaitCommands"`
		ExpectedDbs          []string `json:"expectedDbs"`
		Refused              bool     `json:"refused"`
	}
	var fx struct {
		Cases []json.RawMessage `json:"cases"`
	}
	readJSON(t, filepath.Join(dir, m.StatusQuery.StartTime.Fixtures.Commands), &fx)
	if len(fx.Cases) == 0 {
		t.Fatal("the fixture has no cases")
	}
	for _, raw := range fx.Cases {
		var tc startTimeCase
		decodeWith(t, raw, &tc, "withQueuedTagWait")
		in := tc.Input
		filter := IngestionStatusFilter{Database: in.Database, Table: in.Table, IDs: uuids(in.IDs), Tag: in.Tag,
			StartedOn: instant(t, in.StartedOn)}
		waitCommands := tc.ExpectedWaitCommands
		if waitCommands == nil {
			waitCommands = tc.ExpectedCommands
		}
		for _, wait := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				// A tag alone counts first: nothing queued ends the wait after that one command.
				f := &fakeTransport{mgmt: func(_ int, command string) reply {
					if strings.Contains(command, "summarize") {
						return waitAnswer{Count: &countAnswer{}}.reply()
					}
					return reply{body: `{"Tables":[]}`}
				}}
				tokens := &tokenCountingProvider{TokenProvider: auth.NewStaticTokenProvider("tok")}
				c := trackClient(t, f, WithTokenProvider(tokens))
				var err error
				want := tc.ExpectedCommands
				if wait {
					// One poll, at the timeout: the first poll's commands.
					_, err = c.WaitForIngestionStatus(context.Background(), []IngestionStatusFilter{filter},
						IngestionWaitOptions{Timeout: time.Second})
					want = waitCommands
				} else {
					_, err = c.QueryIngestionStatus(context.Background(), filter, 0)
				}
				got := f.requests()
				if tc.Refused {
					var ie *IngestError
					if !errors.As(err, &ie) || !refused(ie) || len(got) != 0 || tokens.calls.Load() != 0 {
						t.Errorf("%s (wait %v): err = %v with %d requests and %d token calls, want a refusal and none", tc.Name,
							wait, err, len(got), tokens.calls.Load())
					}
					return
				}
				if err != nil || len(got) != len(want) {
					t.Fatalf("%s (wait %v): err = %v, %d commands, want %d", tc.Name, wait, err, len(got), len(want))
				}
				for i, r := range got {
					if r.command != want[i] || r.db != tc.ExpectedDbs[i] {
						t.Errorf("%s (wait %v): command %d = %q on %q, want %q on %q", tc.Name, wait, i, r.command, r.db, want[i],
							tc.ExpectedDbs[i])
					}
				}
			})
		}
	}
	for _, captured := range []string{m.StatusQuery.Fixtures.CapturedTagOnly, m.StatusQuery.Fixtures.CapturedStartTime} {
		body := fixtureBody(t, dir, captured)
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: body} }}
		entries, err := trackClient(t, f).QueryIngestionStatus(context.Background(),
			IngestionStatusFilter{Database: "db", Table: "t", Tag: "t"}, 0)
		if err != nil || len(entries) == 0 {
			t.Errorf("%s: %d entries, err = %v", captured, len(entries), err)
		}
	}
}

// TRACK-34: the filter of one result, through the query and the wait.
func TestTrack34_StatusFilterFromAResult(t *testing.T) {
	m, dir := loadTracking(t)
	var fx struct {
		QueryCases []struct {
			Name             string        `json:"name"`
			Result           fixtureResult `json:"result"`
			ExpectedCommands []string      `json:"expectedCommands"`
		} `json:"queryCases"`
		WaitCases []waitCase `json:"waitCases"`
	}
	readJSON(t, filepath.Join(dir, m.StatusFilter.Fixtures.Filter), &fx)
	if len(fx.QueryCases) == 0 || len(fx.WaitCases) == 0 {
		t.Fatal("the fixture has no cases")
	}
	for _, tc := range fx.QueryCases {
		f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: `{"Tables":[]}`} }}
		_, err := trackClient(t, f).QueryIngestionStatus(context.Background(), StatusFilterOf(tc.Result.result(t)), 0)
		var got []string
		for _, r := range f.requests() {
			got = append(got, r.command)
		}
		if err != nil || !slices.Equal(got, tc.ExpectedCommands) {
			t.Errorf("%s: err = %v, commands %q, want %q", tc.Name, err, got, tc.ExpectedCommands)
		}
	}
	for _, tc := range fx.WaitCases {
		t.Run(tc.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runWaitCase(t, tc) })
		})
	}
	// Several results: one filter per table in first-seen order, the tag only when all share it, the earliest start
	// less the margin only when all have one.
	margin := time.Duration(m.Policy.Wait.StartMarginSeconds) * time.Second
	at := time.Date(2026, 11, 26, 10, 5, 0, 0, time.UTC)
	r := func(table, tag string, start time.Time) IngestionResult {
		return IngestionResult{SourceID: uuid.New(), Database: "db", Table: table, Tag: tag, EnqueueStartedAt: start}
	}
	a, b, other := r("t", "nightly", at.Add(time.Minute)), r("t", "nightly", at), r("u", "x", at)
	fs := StatusFiltersOf([]IngestionResult{a, other, b})
	if len(fs) != 2 || fs[0].Table != "t" || fs[1].Table != "u" || !slices.Equal(fs[0].IDs, []uuid.UUID{a.SourceID, b.SourceID}) ||
		fs[0].Tag != "nightly" || !fs[0].StartedOn.Equal(at.Add(-margin)) {
		t.Errorf("filters %+v", fs)
	}
	if f := StatusFiltersOf([]IngestionResult{a, r("t", "other", at)})[0]; f.Tag != "" {
		t.Errorf("tags differ, filter tag %q", f.Tag)
	}
	if f := StatusFiltersOf([]IngestionResult{a, r("t", "nightly", time.Time{})})[0]; !f.StartedOn.IsZero() {
		t.Errorf("a result without a start, filter start %s", f.StartedOn)
	}
}

// decodeWith decodes a fixture case into v after replacing its keys by those of each named object the case has (a
// gated twin), in turn.
func decodeWith(t *testing.T, raw json.RawMessage, v any, twins ...string) {
	t.Helper()
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatal(err)
	}
	for _, twin := range twins {
		var over map[string]json.RawMessage
		if keys[twin] == nil {
			continue
		}
		if err := json.Unmarshal(keys[twin], &over); err != nil {
			t.Fatal(err)
		}
		maps.Copy(keys, over)
	}
	merged, err := json.Marshal(keys)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(merged, v); err != nil {
		t.Fatal(err)
	}
}

func runWaitCase(t *testing.T, tc waitCase) {
	f := &fakeTransport{mgmt: func(n int, _ string) reply {
		if n < len(tc.Answers) {
			return tc.Answers[n].reply()
		}
		return tc.ThenAnswer.reply()
	}}
	c := trackClient(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if tc.CancelAtSeconds > 0 {
		time.AfterFunc(secs(tc.CancelAtSeconds), cancel)
	}
	opts := IngestionWaitOptions{Timeout: secs(tc.TimeoutSeconds), LookupTimeout: secs(tc.LookupTimeoutSeconds),
		FastInterval: secs(tc.FastIntervalSeconds), FastPhase: secs(tc.FastPhaseSeconds),
		SlowInterval: secs(tc.SlowIntervalSeconds)}
	var res IngestionWaitResult
	var err error
	v := tc.Values
	if v.Result != nil {
		res, err = c.WaitForIngestionStatus(ctx, []IngestionStatusFilter{StatusFilterOf(v.Result.result(t))}, opts)
	} else if v.Database != "" {
		res, err = c.WaitForIngestionStatus(ctx, []IngestionStatusFilter{{Database: v.Database, Table: v.Table,
			IDs: uuids(v.IDs), Tag: v.Tag, StartedOn: instant(t, v.StartedOn)}}, opts)
	} else if tc.Values.Results != nil {
		results := make([]IngestionResult, len(tc.Values.Results))
		for i, r := range tc.Values.Results {
			results[i] = IngestionResult{SourceID: uuid.MustParse(r.SourceID), RequestID: r.RequestID,
				SubmissionStatus: IngestSubmissionStatus(r.SubmissionStatus), Tracking: IngestTracking(r.Tracking),
				Database: "db", Table: "T"}
		}
		res, err = c.WaitForIngestionStatus(ctx, StatusFiltersOf(results), opts)
	} else {
		// A bare id is a queued result with no request id: any terminal row of the id ends its wait.
		res, err = c.WaitForIngestionStatus(ctx, StatusFiltersOf(queuedResults("db", "T", uuids(tc.Values.IDs)...)), opts)
	}
	ended := time.Since(f.start)

	polls := f.requests()
	if len(polls) != len(tc.ExpectedPollTimes) {
		t.Fatalf("%d polls at %v, want %v", len(polls), pollTimes(polls), tc.ExpectedPollTimes)
	}
	for i, p := range polls {
		if p.at != secs(tc.ExpectedPollTimes[i]) {
			t.Errorf("poll %d at %s, want %vs", i, p.at, tc.ExpectedPollTimes[i])
		}
		if i < len(tc.ExpectedPollValues) {
			for _, id := range tc.ExpectedPollValues[i] {
				if !strings.Contains(p.command, id) || strings.Count(p.command, "guid(") != len(tc.ExpectedPollValues[i]) {
					t.Errorf("poll %d asks %q, want %v", i, p.command, tc.ExpectedPollValues[i])
				}
			}
		}
	}
	if tc.ExpectedCommands != nil {
		if len(polls) != len(tc.ExpectedCommands) {
			t.Fatalf("%d commands, want %d", len(polls), len(tc.ExpectedCommands))
		}
		for i, p := range polls {
			if p.command != tc.ExpectedCommands[i] {
				t.Errorf("command %d = %q, want %q", i, p.command, tc.ExpectedCommands[i])
			}
		}
	}
	want := tc.ExpectedReturn
	if want.StatusIDs != nil && err == nil {
		var got []string
		for _, st := range res.Statuses {
			got = append(got, st.ID.String())
		}
		if !slices.Equal(got, want.StatusIDs) {
			t.Errorf("statuses %v, want %v", got, want.StatusIDs)
		}
	}
	if ended != secs(want.At) {
		t.Errorf("the wait ended at %s, want %vs", ended, want.At)
	}
	switch want.Kind {
	case "waitResult":
		if err != nil {
			t.Fatal(err)
		}
		// The fixtures with statusIds (wait_by_values.json, status_filter.json) list as found every status that is not
		// pending, a settled one included; wait_script.json lists a settled one only under settled.
		// Pending keeps the order of Statuses, so walk both: requests sent without an id share the empty id.
		notPending := []string{}
		for i, st := range res.Statuses {
			if i-len(notPending) < len(res.Pending) && res.Pending[i-len(notPending)].ID == st.ID &&
				slices.Equal(res.Pending[i-len(notPending)].Rows, st.Rows) {
				continue
			}
			notPending = append(notPending, st.ID.String())
		}
		if want.StatusIDs != nil && !slices.Equal(notPending, want.Found) {
			t.Errorf("found %v, want %v", notPending, want.Found)
		}
		if res.TimedOut() != want.TimedOut || len(res.Pending) != len(want.Pending) ||
			want.StatusIDs == nil && len(res.Statuses)-len(res.Pending)-len(want.Settled) != len(want.Found) {
			t.Errorf("result timedOut=%v pending=%d of %d, want %+v", res.TimedOut(), len(res.Pending),
				len(res.Statuses), want)
		}
		for i, p := range res.Pending {
			if p.ID.String() != want.Pending[i] {
				t.Errorf("pending %d = %s, want %s", i, p.ID, want.Pending[i])
			}
		}
		// TRACK-23: a settled result is in the statuses with no rows, and never pending.
		for _, id := range want.Settled {
			for i, st := range res.Statuses {
				if st.ID.String() == id && (st.HasRows() || slices.ContainsFunc(res.Pending,
					func(p IngestionStatus) bool { return p.ID == st.ID })) {
					t.Errorf("settled %s (status %d) has rows or is pending", id, i)
				}
			}
		}
		// TRACK-24: a row of its own request that is not terminal does not end the wait, but it stays in the status.
		for _, row := range tc.ThenAnswer.Rows {
			if row["Status"] == "Succeeded" || row["Status"] == "Failed" {
				continue
			}
			for _, p := range res.Pending {
				if p.ID.String() == row["Id"] && !slices.ContainsFunc(p.Rows, func(r IngestionStatusRow) bool {
					return r.RequestID == row["RequestId"] && !r.terminal()
				}) {
					t.Errorf("the row that is not terminal is not in the status of %s: %+v", p.ID, p.Rows)
				}
			}
		}
		if want.HeldRequestCancelled && !f.cancelled {
			t.Error("the held poll was not cancelled")
		}
	case "ingestError":
		ie := asIngestError(t, err)
		status := 0
		if want.Status != nil {
			status = *want.Status
		}
		if ie.StatusCode != status || ie.RequestID != polls[want.RequestIDOfPoll].header.Get("x-client-request-id") {
			t.Errorf("got %+v, want status %d and the request id of poll %d", ie, status, want.RequestIDOfPoll)
		}
	case "cancelled":
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want a cancellation", err)
		}
	case "refused":
		if ie := asIngestError(t, err); !refused(ie) || ie.Message != waitNeedsTrackingText || len(polls) != 0 {
			t.Errorf("err = %v with %d requests, want the %s refusal and none", err, len(polls), want.Text)
		}
	default:
		t.Fatalf("unknown return kind %q", want.Kind)
	}
}

func pollTimes(polls []sent) []time.Duration {
	out := make([]time.Duration, len(polls))
	for i, p := range polls {
		out[i] = p.at
	}
	return out
}

// ---- cases the shared script has no rows for, on the same virtual time

const (
	localSource = "7f3c1a2e-0b4d-4c6e-8a1f-2b3c4d5e6f70"
	localOwn    = trackPrefix + ".ingest;3d6f9a10-2c4b-4e8d-9f1a-5b7c8d9e0a1b"
	localOther  = trackPrefix + ".ingest;c0ffee00-1111-4222-8333-444455556666"
)

func localRow(status, started, requestID string) map[string]string {
	return map[string]string{"Id": localSource, "RequestId": requestID, "Status": status, "StartedOn": started}
}

func localResult(level IngestTracking, status IngestSubmissionStatus, requestID string) IngestionResult {
	return IngestionResult{SourceID: uuid.MustParse(localSource), RequestID: requestID, SubmissionStatus: status,
		Tracking: level, Database: "db", Table: "T"}
}

// localWait runs a 6 s wait that polls every 2 s (at 2, 4 and 6 s) where every poll answers rows, on virtual time: its result, the times the polls ran and
// the time the wait ended.
func localWait(t *testing.T, results []IngestionResult, rows []map[string]string) (res IngestionWaitResult, times []time.Duration, ended time.Duration) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		answer := waitAnswer{Rows: rows}.reply()
		f := &fakeTransport{mgmt: func(int, string) reply { return answer }}
		c := trackClient(t, f)
		opts := IngestionWaitOptions{Timeout: 6 * time.Second, FastInterval: 2 * time.Second}
		var err error
		res, err = c.WaitForIngestionStatus(context.Background(), StatusFiltersOf(results), opts)
		if err != nil {
			t.Fatal(err)
		}
		ended = time.Since(f.start)
		for _, p := range f.requests() {
			times = append(times, p.at)
		}
	})
	return res, times, ended
}

func states(st IngestionStatus) []IngestionState {
	var out []IngestionState
	for _, r := range st.Rows {
		out = append(out, r.Status)
	}
	return out
}

// ownResult is the queued, fully tracked result whose request is localOwn.
func ownResult() []IngestionResult {
	return []IngestionResult{localResult(TrackingFull, IngestSubmissionStatusQueued, localOwn)}
}

func TestTrack24_AFailedRowOfItsOwnRequestEndsTheWait(t *testing.T) {
	res, times, ended := localWait(t, ownResult(), []map[string]string{localRow("Failed", "2026-11-03T10:00:00Z", localOwn)})
	if len(times) != 1 || ended != 2*time.Second || res.TimedOut() || len(res.Pending) != 0 {
		t.Errorf("polls %v, ended %s, timedOut %v, pending %d", times, ended, res.TimedOut(), len(res.Pending))
	}
	if got := states(res.Statuses[0]); !slices.Equal(got, []IngestionState{IngestionStateFailed}) {
		t.Errorf("rows %v", got)
	}
}

func TestTrack24_TheNewestTerminalRowEndsTheWaitBehindANewerRowThatIsNot(t *testing.T) {
	// Served oldest first: the sort puts the newer row that is not terminal on top, and the scan has to
	// look past it.
	rows := []map[string]string{localRow("Succeeded", "2026-11-03T10:00:00Z", localOwn),
		localRow("InProgress", "2026-11-03T10:05:00Z", localOwn)}
	res, times, ended := localWait(t, ownResult(), rows)
	if len(times) != 1 || ended != 2*time.Second || res.TimedOut() || len(res.Pending) != 0 {
		t.Errorf("polls %v, ended %s, timedOut %v, pending %d", times, ended, res.TimedOut(), len(res.Pending))
	}
	if got := states(res.Statuses[0]); !slices.Equal(got, []IngestionState{IngestionStateInProgress, IngestionStateSucceeded}) {
		t.Errorf("both rows are kept, newest first: %v", got)
	}
}

func TestTrack24_ARowThatIsNotTerminalStaysInTheStatusAfterATimeout(t *testing.T) {
	res, times, ended := localWait(t, ownResult(), []map[string]string{localRow("InProgress", "2026-11-03T10:00:00Z", localOwn)})
	if len(times) != 3 || ended != 6*time.Second || !res.TimedOut() || len(res.Pending) != 1 {
		t.Fatalf("polls %v, ended %s, timedOut %v, pending %d", times, ended, res.TimedOut(), len(res.Pending))
	}
	for _, st := range []IngestionStatus{res.Statuses[0], res.Pending[0]} {
		if len(st.Rows) != 1 || st.Rows[0].Status != IngestionStateInProgress || st.Rows[0].OtherStatus != "" ||
			st.Rows[0].RequestID != localOwn {
			t.Errorf("rows %+v", st.Rows)
		}
	}
}

// TRACK-28: when the engine briefly reports an attempt both in progress and settled, at one time, the settled row is
// kept: the wait ends on it, and so does the query.
func TestTrack28_ATieKeepsTheSettledRow(t *testing.T) {
	rows := []map[string]string{localRow("InProgress", "2026-11-03T10:00:00Z", localOwn),
		localRow("Succeeded", "2026-11-03T10:00:00Z", localOwn)}

	res, times, ended := localWait(t, ownResult(), rows)

	if len(times) != 1 || ended != 2*time.Second || res.TimedOut() || !slices.Equal(states(res.Statuses[0]), []IngestionState{IngestionStateSucceeded}) {
		t.Errorf("wait: polls %v, ended %s, timedOut %v, rows %v", times, ended, res.TimedOut(), states(res.Statuses[0]))
	}
	answer := waitAnswer{Rows: rows}.reply()
	f := &fakeTransport{mgmt: func(int, string) reply { return answer }}
	entries, err := trackClient(t, f).QueryIngestionStatus(context.Background(), IngestionStatusFilter{Database: "db", Table: "T", IDs: []uuid.UUID{uuid.MustParse(localSource)}}, 0)
	if err != nil || len(entries) != 1 || entries[0].Status != IngestionStateSucceeded {
		t.Errorf("query: %v %+v", err, entries)
	}
}

func TestTrack19_ARowOfAnotherRequestDoesNotEndAWaitOnItsOwnRowThatIsNotTerminal(t *testing.T) {
	rows := []map[string]string{localRow("InProgress", "2026-11-03T10:00:00Z", localOwn),
		localRow("Failed", "2026-11-03T09:00:00Z", localOther)}
	res, times, ended := localWait(t, ownResult(), rows)
	if len(times) != 3 || ended != 6*time.Second || !res.TimedOut() || len(res.Pending) != 1 {
		t.Errorf("polls %v, ended %s, timedOut %v, pending %d", times, ended, res.TimedOut(), len(res.Pending))
	}
	if got := states(res.Statuses[0]); !slices.Equal(got, []IngestionState{IngestionStateInProgress, IngestionStateFailed}) {
		t.Errorf("rows %v", got)
	}
}

func TestTrack19_AnOwnTerminalRowEndsTheWaitBehindANewerTerminalRowOfAnotherRequest(t *testing.T) {
	// A re-send under the same source id leaves a newer row of its own request on top.
	rows := []map[string]string{localRow("Succeeded", "2026-11-03T10:00:00Z", localOwn),
		localRow("Failed", "2026-11-03T11:00:00Z", localOther)}
	res, times, ended := localWait(t, ownResult(), rows)
	if len(times) != 1 || ended != 2*time.Second || res.TimedOut() || len(res.Pending) != 0 {
		t.Errorf("polls %v, ended %s, timedOut %v, pending %d", times, ended, res.TimedOut(), len(res.Pending))
	}
	if got := states(res.Statuses[0]); !slices.Equal(got, []IngestionState{IngestionStateFailed, IngestionStateSucceeded}) {
		t.Errorf("rows %v", got)
	}
}

func TestTrack23_ASettledResultKeepsNoRowsBesideAQueuedOneOfTheSameSourceID(t *testing.T) {
	results := []IngestionResult{localResult(TrackingFull, IngestSubmissionStatusCompleted, localOther),
		localResult(TrackingFull, IngestSubmissionStatusQueued, localOwn)}
	res, times, ended := localWait(t, results, []map[string]string{localRow("Succeeded", "2026-11-03T10:00:00Z", localOwn)})
	if len(times) != 1 || ended != 2*time.Second || res.TimedOut() || len(res.Pending) != 0 || len(res.Statuses) != 2 {
		t.Fatalf("polls %v, ended %s, timedOut %v, pending %d, statuses %d", times, ended, res.TimedOut(), len(res.Pending),
			len(res.Statuses))
	}
	// In the order given: the settled one first, with no rows; the queued one has its row.
	if res.Statuses[0].HasRows() || !slices.Equal(states(res.Statuses[1]), []IngestionState{IngestionStateSucceeded}) {
		t.Errorf("statuses %+v", res.Statuses)
	}
}

func TestTrack18And20_WaitRefusals(t *testing.T) {
	m, _ := loadTracking(t)
	f := &fakeTransport{mgmt: func(int, string) reply { return reply{body: `{"Tables":[]}`} }}
	c := trackClient(t, f)
	// A short timeout everywhere: a refusal that is missed fails in a second, not after the default 5 minutes.
	short := IngestionWaitOptions{Timeout: time.Second}
	_, err := c.WaitForIngestionStatus(context.Background(), StatusFiltersOf([]IngestionResult{{SourceID: uuid.New(), Database: "db", Table: "T"}}), short)
	if ie := asIngestError(t, err); !refused(ie) || ie.Message != m.Policy.Texts["waitNeedsTracking"] {
		t.Errorf("no tracking: got %+v", ie)
	}
	// Every level that is not failuresAndQueued or full is refused, queued or completed or with no status, and so is
	// a misspelled one (the manifest's invalid levels).
	levels := []IngestTracking{"", TrackingFailuresOnly, "bogus"}
	for _, invalid := range m.Levels.Invalid {
		levels = append(levels, IngestTracking(invalid))
	}
	for _, level := range levels {
		for _, status := range []IngestSubmissionStatus{IngestSubmissionStatusQueued, IngestSubmissionStatusCompleted, ""} {
			r := IngestionResult{SourceID: uuid.New(), SubmissionStatus: status, Tracking: level, Database: "db", Table: "T"}
			_, err := c.WaitForIngestionStatus(context.Background(), StatusFiltersOf([]IngestionResult{r}), short)
			if ie := asIngestError(t, err); !refused(ie) || ie.Message != m.Policy.Texts["waitNeedsTracking"] {
				t.Errorf("level %q, status %q: got %+v", level, status, ie)
			}
			if n := len(f.requests()); n != 0 {
				t.Fatalf("level %q, status %q: %d requests were sent", level, status, n)
			}
		}
	}
	// TRACK-20: a list is refused as a whole, before any request, whatever the order and with the level named.
	tracked := IngestionResult{SourceID: uuid.New(), Tracking: TrackingFull, SubmissionStatus: IngestSubmissionStatusQueued,
		Database: "db", Table: "T"}
	untracked := IngestionResult{SourceID: uuid.New(), Tracking: TrackingFailuresOnly, SubmissionStatus: IngestSubmissionStatusQueued,
		Database: "db", Table: "T"}
	for _, list := range [][]IngestionResult{{tracked, untracked}, {untracked, tracked}, {untracked}} {
		_, err := c.WaitForIngestionStatus(context.Background(), StatusFiltersOf(list), IngestionWaitOptions{Timeout: time.Second})
		if ie := asIngestError(t, err); !refused(ie) || ie.Message != m.Policy.Texts["waitNeedsTracking"] {
			t.Errorf("list of %d with a failuresOnly result: got %+v", len(list), ie)
		}
	}
	for _, o := range []IngestionWaitOptions{{Timeout: -1}, {LookupTimeout: -1},
		{Timeout: time.Second, FastInterval: time.Millisecond}, {Timeout: time.Second, SlowInterval: time.Millisecond},
		{Timeout: time.Second, FastPhase: -1}} {
		if _, err := c.WaitForIngestionStatus(context.Background(), StatusFiltersOf([]IngestionResult{tracked}), o); err == nil {
			t.Errorf("%+v is accepted", o)
		}
	}
	res, err := c.WaitForIngestionStatus(context.Background(), StatusFiltersOf(nil), short)
	if err != nil || res.TimedOut() || len(res.Statuses) != 0 {
		t.Errorf("zero values: %+v %v", res, err)
	}
	if n := len(f.requests()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
}

// A tag alone is polled by a count (TRACK-37); the wait reads the rows only after one. These pins script both on
// virtual time: a count answers the row of Total, Active and StartedOn, any other command answers the rows given.

const isoStart = "2026-11-26T10:00:03Z"

func countOf(total, active int64, start string) reply {
	a := countAnswer{Total: total, Active: active}
	if start != "" {
		a.StartedOn = &start
	}
	return waitAnswer{Count: &a}.reply()
}

func isCount(command string) bool { return strings.Contains(command, "summarize") }

// tagWait runs a wait on the tag "nightly" with the timeout given, on virtual time, and returns its result, its error
// and the commands sent, "count" or "read" each.
func tagWait(t *testing.T, timeout time.Duration, script func(n int, command string) reply) (res IngestionWaitResult,
	sent []string, err error) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{mgmt: script}
		res, err = trackClient(t, f).WaitForIngestionStatus(context.Background(),
			[]IngestionStatusFilter{{Database: "db", Table: "t", Tag: "nightly"}}, IngestionWaitOptions{Timeout: timeout})
		for _, r := range f.requests() {
			sent = append(sent, map[bool]string{true: "count", false: "read"}[isCount(r.command)])
		}
	})
	return res, sent, err
}

func TestTrack37_TheQueuedTermIsEverythingButTheInlineKind(t *testing.T) {
	tr, _ := loadTracking(t)
	if string(IngestionSourceKindInline) != tr.QueuedTagWait.InlineKind ||
		queuedTerm != `SourceKind != "`+tr.QueuedTagWait.InlineKind+`"` {
		t.Errorf("queued term %q, inline kind %q, manifest %q", queuedTerm, IngestionSourceKindInline, tr.QueuedTagWait.InlineKind)
	}
}

// A count that finds nothing after a read that saw a running attempt does not end the wait: the attempt may still be
// running, so the wait counts again and times out with it pending.
func TestTrack37_ACountOfNothingAfterARunningReadKeepsTheWaitOpen(t *testing.T) {
	running := waitAnswer{Rows: []map[string]string{{"Id": localSource, "RequestId": localOwn, "Status": "InProgress",
		"StartedOn": "2026-11-26T10:00:08Z"}}}.reply()
	res, sent, err := tagWait(t, 25*time.Second, func(n int, command string) reply {
		switch {
		case n == 0:
			return countOf(1, 0, isoStart)
		case !isCount(command):
			return running
		}
		return countOf(0, 0, "")
	})
	if err != nil || !slices.Equal(sent, []string{"count", "read", "count", "count"}) || !res.TimedOut() || len(res.Pending) != 1 {
		t.Errorf("err = %v, sent %v, timedOut %v, pending %d", err, sent, res.TimedOut(), len(res.Pending))
	}
}

// Seen active, then nothing is queued any more and no read ever answered: empty, not timed out. A first read cut by the
// timeout: timed out, with no status.
func TestTrack37_ARequestSeenActiveThatLeavesNoRowEndsEmptyAndACutReadTimesOut(t *testing.T) {
	res, sent, err := tagWait(t, 25*time.Second, func(n int, _ string) reply {
		if n == 0 {
			return countOf(1, 1, isoStart)
		}
		return countOf(0, 0, "")
	})
	if err != nil || !slices.Equal(sent, []string{"count", "count"}) || res.TimedOut() || len(res.Statuses) != 0 {
		t.Errorf("left no row: err = %v, sent %v, timedOut %v, statuses %d", err, sent, res.TimedOut(), len(res.Statuses))
	}

	res, sent, err = tagWait(t, 25*time.Second, func(n int, _ string) reply {
		switch n {
		case 0:
			return countOf(1, 1, isoStart)
		case 1:
			return countOf(1, 0, isoStart)
		}
		return reply{hold: true}
	})
	if err != nil || !slices.Equal(sent, []string{"count", "count", "read"}) || !res.TimedOut() || len(res.Statuses) != 0 {
		t.Errorf("cut read: err = %v, sent %v, timedOut %v, statuses %d", err, sent, res.TimedOut(), len(res.Statuses))
	}
}

// At the final poll the count still shows an active request, but the read finds every attempt terminal: the read decides,
// so the wait is not timed out and nothing is pending.
func TestTrack37_AFinalReadThatFindsEveryAttemptTerminalEndsTheWaitClean(t *testing.T) {
	done := waitAnswer{Rows: []map[string]string{{"Id": localSource, "RequestId": localOwn, "Status": "Succeeded",
		"StartedOn": "2026-11-26T10:00:08Z"}}}.reply()
	res, sent, err := tagWait(t, 20*time.Second, func(_ int, command string) reply {
		if isCount(command) {
			return countOf(1, 1, isoStart)
		}
		return done
	})
	if err != nil || !slices.Equal(sent, []string{"count", "count", "read"}) || res.TimedOut() || len(res.Pending) != 0 ||
		len(res.Statuses) != 1 {
		t.Errorf("err = %v, sent %v, timedOut %v, pending %d, statuses %d", err, sent, res.TimedOut(), len(res.Pending),
			len(res.Statuses))
	}
}

// A read cut by the timeout keeps the statuses of the read before it.
func TestTrack37_ACutReadKeepsTheStatusesOfTheEarlierRead(t *testing.T) {
	running := waitAnswer{Rows: []map[string]string{{"Id": localSource, "RequestId": localOwn, "Status": "InProgress",
		"StartedOn": "2026-11-26T10:00:08Z"}}}.reply()
	res, sent, err := tagWait(t, 25*time.Second, func(n int, _ string) reply {
		switch n {
		case 1:
			return running
		case 3:
			return reply{hold: true}
		}
		return countOf(1, 0, isoStart)
	})
	if err != nil || !slices.Equal(sent, []string{"count", "read", "count", "read"}) || !res.TimedOut() ||
		len(res.Pending) != 1 || len(res.Statuses) != 1 {
		t.Errorf("err = %v, sent %v, timedOut %v, pending %d, statuses %d", err, sent, res.TimedOut(), len(res.Pending),
			len(res.Statuses))
	}
}

// A read of a tag alone that fails ends the wait with the read's request id, not the count's.
func TestTrack37_AFailedReadFailsTheWaitWithTheReadsRequestID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{mgmt: func(_ int, command string) reply {
			if isCount(command) {
				return countOf(1, 0, isoStart)
			}
			return reply{status: 500, body: "boom"}
		}}
		_, err := trackClient(t, f).WaitForIngestionStatus(context.Background(),
			[]IngestionStatusFilter{{Database: "db", Table: "t", Tag: "nightly"}}, IngestionWaitOptions{Timeout: 25 * time.Second})
		ie := asIngestError(t, err)
		r := f.requests()
		if len(r) != 2 || isCount(r[1].command) || ie.RequestID != r[1].header.Get("x-client-request-id") || ie.StatusCode != 500 {
			t.Errorf("got %+v after %d requests", ie, len(r))
		}
	})
}

// Each read replaces the last: a running attempt at one read and a terminal row at the next leave one status, settled.
func TestTrack37_ASecondReadReplacesTheFirst(t *testing.T) {
	row := func(status string) reply {
		return waitAnswer{Rows: []map[string]string{{"Id": localSource, "RequestId": localOwn, "Status": status,
			"StartedOn": "2026-11-26T10:00:08Z"}}}.reply()
	}
	res, sent, err := tagWait(t, 25*time.Second, func(n int, _ string) reply {
		switch n {
		case 1:
			return row("InProgress")
		case 3:
			return row("Succeeded")
		}
		return countOf(1, 0, isoStart)
	})
	if err != nil || !slices.Equal(sent, []string{"count", "read", "count", "read"}) || res.TimedOut() || len(res.Pending) != 0 ||
		len(res.Statuses) != 1 {
		t.Errorf("err = %v, sent %v, timedOut %v, pending %d, statuses %d", err, sent, res.TimedOut(), len(res.Pending),
			len(res.Statuses))
	}
}

// A read of a tag alone that runs past LookupTimeout fails the wait with the read's request id, not the count's.
func TestTrack37_AReadPastTheLookupTimeoutFailsTheWaitWithTheReadsRequestID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{mgmt: func(_ int, command string) reply {
			if isCount(command) {
				return countOf(1, 0, isoStart)
			}
			return reply{hold: true}
		}}
		_, err := trackClient(t, f).WaitForIngestionStatus(context.Background(),
			[]IngestionStatusFilter{{Database: "db", Table: "t", Tag: "nightly"}},
			IngestionWaitOptions{Timeout: 25 * time.Second, LookupTimeout: 2 * time.Second})
		ie := asIngestError(t, err)
		r := f.requests()
		if len(r) != 2 || isCount(r[1].command) || ie.RequestID != r[1].header.Get("x-client-request-id") {
			t.Errorf("got %+v after %d requests", ie, len(r))
		}
	})
}

// A tag filter that settled is not polled again while an ids filter goes on.
func TestTrack37_ASettledTagFilterIsNotPolledAgainWhileAnIdsFilterGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{mgmt: func(_ int, command string) reply {
			if isCount(command) {
				return countOf(0, 0, "")
			}
			return waitAnswer{}.reply()
		}}
		res, err := trackClient(t, f).WaitForIngestionStatus(context.Background(), []IngestionStatusFilter{
			{Database: "db", Table: "t", Tag: "nightly"}, {Database: "db", Table: "u", IDs: []uuid.UUID{uuid.New()}}},
			IngestionWaitOptions{Timeout: 25 * time.Second})
		counts := 0
		for _, r := range f.requests() {
			if isCount(r.command) {
				counts++
			}
		}
		if err != nil || counts != 1 || len(f.requests()) != 4 || !res.TimedOut() {
			t.Errorf("err = %v, %d counts of %d commands, timedOut %v: want 1 of 4 (10, 10, 20, 25 s) and timed out",
				err, counts, len(f.requests()), res.TimedOut())
		}
	})
}

// A poll of a tag alone that fails ends the wait with that poll's request id, with no retry; so does a count that is not
// one row of Total, Active and StartedOn.
func TestTrack37_AFailedOrMalformedCountFailsTheWaitWithThePollsRequestID(t *testing.T) {
	table := func(columns []string, rows ...[]string) reply {
		var cols []map[string]string
		for _, c := range columns {
			cols = append(cols, map[string]string{"ColumnName": c, "DataType": "Int64"})
		}
		b, _ := json.Marshal(map[string]any{"Tables": []any{map[string]any{"TableName": "Table_0", "Columns": cols, "Rows": rows}}})
		return reply{body: string(b)}
	}
	three := []string{"Total", "Active", "StartedOn"}
	for name, tc := range map[string]struct {
		rep    reply
		status int
		text   string
	}{
		"500":          {reply{status: 500, body: "boom"}, 500, "boom"},
		"two rows":     {table(three, []string{"1", "0", "null"}, []string{"1", "0", "null"}), 200, "one row"},
		"no rows":      {table(three), 200, "one row"},
		"no Total":     {table([]string{"Active", "StartedOn"}, []string{"0", "null"}), 200, "no Total column"},
		"not a number": {table(three, []string{`"x"`, "0", "null"}), 200, "not a number"},
	} {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeTransport{mgmt: func(int, string) reply { return tc.rep }}
			_, err := trackClient(t, f).WaitForIngestionStatus(context.Background(),
				[]IngestionStatusFilter{{Database: "db", Table: "t", Tag: "nightly"}}, IngestionWaitOptions{Timeout: time.Second})
			ie := asIngestError(t, err)
			r := f.requests()
			if len(r) != 1 || !isCount(r[0].command) || ie.RequestID != r[0].header.Get("x-client-request-id") ||
				ie.StatusCode != tc.status || !strings.Contains(ie.Error(), tc.text) {
				t.Errorf("%s: got %+v after %d requests", name, ie, len(r))
			}
		})
	}
}

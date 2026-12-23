package transporttest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/api/retry"
)

// What a retry case's client sends that no log line may hold.
const (
	neverLogged = "never-logged"
	RetryToken  = "token-" + neverLogged
	RetryTag    = "tag-" + neverLogged
	RetryData   = "data-" + neverLogged
)

// RetryAnswer is one scripted answer: a fixture, status rows, stream frames, a status, a reset or none at all.
type RetryAnswer struct {
	Status  int                 `json:"status"`
	Headers map[string]string   `json:"headers"`
	Fixture string              `json:"fixture"`
	Rows    []map[string]string `json:"rows"`
	Stream  []string            `json:"stream"`
	Reset   bool                `json:"reset"`
	Hold    bool                `json:"hold"`
}

// RetryCase is one case of manifest.retry, with its scenario's fields as defaults.
type RetryCase struct {
	ID     string          `json:"id"`
	Name   string          `json:"name"`
	Op     string          `json:"op"`
	Kind   string          `json:"kind"`
	Csl    string          `json:"csl"`
	Policy json.RawMessage `json:"policy"`
	Jitter float64         `json:"jitter"`
	// TimeoutMs is absent for the client's own timeout and null for none.
	TimeoutMs           json.RawMessage `json:"timeoutMs"`
	Script              []RetryAnswer   `json:"script"`
	ThenAnswer          *RetryAnswer    `json:"thenAnswer"`
	CancelDuringSleep   int             `json:"cancelDuringSleep"`
	CancelDuringAttempt int             `json:"cancelDuringAttempt"`
	CloseDuringSleep    int             `json:"closeDuringSleep"`
	Expect              struct {
		Requests          int             `json:"requests"`
		SleepsMs          json.RawMessage `json:"sleepsMs"`
		Outcome           json.RawMessage `json:"outcome"`
		SameBytes         bool            `json:"sameBytes"`
		EndsAtMs          int64           `json:"endsAtMs"`
		AttemptTimeoutsMs []int64         `json:"attemptTimeoutsMs"`
	} `json:"expect"`

	dir string
}

// RetryCases reads the cases of manifest.retry whose op is one of ops.
func RetryCases(t *testing.T, conformanceDir string, ops ...string) []RetryCase {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(conformanceDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Retry struct {
			Scenarios []json.RawMessage `json:"scenarios"`
			Ported    []string          `json:"ported"`
		} `json:"retry"`
	}
	mustJSON(t, raw, &m)
	if !slices.Contains(m.Retry.Ported, "go") {
		t.Fatal("go must be in manifest.retry.ported")
	}

	var out []RetryCase
	for _, scenario := range m.Retry.Scenarios {
		var s struct {
			Cases []json.RawMessage `json:"cases"`
		}
		mustJSON(t, scenario, &s)
		if len(s.Cases) == 0 {
			s.Cases = []json.RawMessage{scenario}
		}
		for _, own := range s.Cases {
			c := RetryCase{dir: conformanceDir, Csl: ".show tables", Jitter: 1}
			mustJSON(t, scenario, &c)
			mustJSON(t, own, &c)
			if slices.Contains(ops, c.Op) {
				out = append(out, c)
			}
		}
	}
	if len(out) == 0 {
		t.Fatalf("no retry case for %v", ops)
	}
	return out
}

func mustJSON(t *testing.T, raw []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatal(err)
	}
}

// RetryPolicy is the case's policy; the zero value, the default, when it names none.
func (c RetryCase) RetryPolicy(t *testing.T) retry.Policy {
	t.Helper()
	switch string(c.Policy) {
	case "":
		return retry.Policy{}
	case `"noRetry"`:
		return retry.NoRetry()
	}
	var p struct {
		Attempts     int   `json:"attempts"`
		FirstDelayMs int64 `json:"firstDelayMs"`
		MaxDelayMs   int64 `json:"maxDelayMs"`
	}
	mustJSON(t, c.Policy, &p)
	return retry.ExponentialBackoff(p.Attempts, time.Duration(p.FirstDelayMs)*time.Millisecond,
		time.Duration(p.MaxDelayMs)*time.Millisecond)
}

// Timeout is the case's own call timeout, else def; 0 is none.
func (c RetryCase) Timeout(def time.Duration) time.Duration {
	if len(c.TimeoutMs) == 0 {
		return def
	}
	ms, _ := strconv.ParseInt(string(c.TimeoutMs), 10, 64) // null: 0
	return time.Duration(ms) * time.Millisecond
}

// RetryRequest is one request the script answered.
type RetryRequest struct {
	At     time.Time
	Left   time.Duration // of the call's deadline; 0 for none
	Header http.Header
	Body   []byte
}

// RetryScript answers the n-th request with its n-th answer, then with Then.
type RetryScript struct {
	Answers []RetryAnswer
	Then    *RetryAnswer
	Dir     string

	mu   sync.Mutex
	sent []RetryRequest
}

// Sent is every request so far.
func (s *RetryScript) Sent() []RetryRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

// RoundTrip implements http.RoundTripper, in memory, so a case runs on virtual time.
func (s *RetryScript) RoundTrip(r *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	req := RetryRequest{At: time.Now(), Header: r.Header.Clone(), Body: body}
	if d, ok := r.Context().Deadline(); ok {
		req.Left = time.Until(d)
	}
	s.mu.Lock()
	s.sent = append(s.sent, req)
	n := len(s.sent)
	s.mu.Unlock()

	var a RetryAnswer
	switch {
	case n <= len(s.Answers):
		a = s.Answers[n-1]
	case s.Then != nil:
		a = *s.Then
	default:
		return nil, errors.New("the script has no answer left")
	}
	switch {
	case a.Reset:
		return nil, syscall.ECONNRESET
	case a.Hold:
		<-r.Context().Done()
		return nil, r.Context().Err()
	}

	text, err := s.body(a)
	if err != nil {
		return nil, err
	}
	header := http.Header{}
	for k, v := range a.Headers {
		header.Set(k, v)
	}
	return &http.Response{StatusCode: max(a.Status, http.StatusOK), Header: header, Body: io.NopCloser(bytes.NewReader(text)),
		Request: r}, nil
}

func (s *RetryScript) body(a RetryAnswer) ([]byte, error) {
	switch {
	case a.Rows != nil:
		return statusTable(a.Rows)
	case strings.HasSuffix(a.Fixture, ".json"):
		return os.ReadFile(filepath.Join(s.Dir, "fixtures", a.Fixture))
	case a.Fixture != "":
		return os.ReadFile(filepath.Join(s.Dir, "fixtures", "query", a.Fixture+".json"))
	case len(a.Stream) > 0: // header, table, errorCompletion: the frames of the fixture
		return os.ReadFile(filepath.Join(s.Dir, "fixtures", "query", "v2_streaming_mid_error.json"))
	}
	return []byte("refused"), nil
}

// statusTable is the answer of .show ingestion status with rows.
func statusTable(rows []map[string]string) ([]byte, error) {
	names := []string{"Id", "RequestId", "Status", "StartedOn"}
	columns := make([]map[string]string, len(names))
	for i, name := range names {
		columns[i] = map[string]string{"ColumnName": name}
	}
	cells := make([][]string, len(rows))
	for i, row := range rows {
		for _, name := range names {
			cells[i] = append(cells[i], row[name])
		}
	}
	return json.Marshal(map[string]any{"Tables": []any{
		map[string]any{"TableName": "Table_0", "Columns": columns, "Rows": cells},
	}})
}

// RetryLog collects log lines as JSON.
type RetryLog struct{ buf bytes.Buffer }

// Logger writes every level to l.
func (l *RetryLog) Logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(&l.buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// RetryLine is one log line.
type RetryLine struct {
	Attempt   int           `json:"attempt"`
	Delay     time.Duration `json:"delay"`
	Origin    string        `json:"origin"`
	Status    int           `json:"status"`
	RequestID string        `json:"requestId"`
}

// Lines is the lines of level.
func (l *RetryLog) Lines(t *testing.T, level slog.Level) []RetryLine {
	t.Helper()
	var out []RetryLine
	for _, raw := range bytes.Split(bytes.TrimSpace(l.buf.Bytes()), []byte("\n")) {
		// Before decoding: a line of another level may hold a field of another type.
		if !bytes.Contains(raw, []byte(`"level":"`+level.String()+`"`)) {
			continue
		}
		var line RetryLine
		mustJSON(t, raw, &line)
		out = append(out, line)
	}
	return out
}

// Run plays the case on virtual time and checks it. open makes the client over hc and returns the call and its close.
func (c RetryCase) Run(t *testing.T, open func(t *testing.T, hc *http.Client, log *slog.Logger) (call func(context.Context) error, closeClient func() error)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		script := &RetryScript{Answers: c.Script, Then: c.ThenAnswer, Dir: c.dir}
		log := &RetryLog{}
		call, closeClient := open(t, &http.Client{Transport: script}, log.Logger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- call(ctx) }()

		// The call is over, held, or in its first retry wait.
		synctest.Wait()
		cut := c.CancelDuringAttempt+c.CancelDuringSleep+c.CloseDuringSleep > 0
		if c.CloseDuringSleep > 0 {
			_ = closeClient()
		} else if cut {
			cancel()
		}
		err := <-done
		took := time.Since(start)
		_ = closeClient()

		if cut && took != 0 {
			t.Errorf("the call ended after %s, want at once", took)
		}
		if c.Expect.EndsAtMs > 0 && took.Milliseconds() != c.Expect.EndsAtMs {
			t.Errorf("the call ended after %s, want %d ms", took, c.Expect.EndsAtMs)
		}
		c.checkOutcome(t, err)
		c.checkRequests(t, script.Sent())
		c.checkLog(t, log, script.Sent(), err)
	})
}

func (c RetryCase) checkOutcome(t *testing.T, err error) {
	t.Helper()
	var f failure.Error
	isFailure := errors.As(err, &f)
	switch string(c.Expect.Outcome) {
	case `"result"`:
		if err != nil {
			t.Errorf("err = %v, want the result", err)
		}
		return
	case `"cancelled"`:
		if isFailure || !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want a plain cancellation", err)
		}
		return
	}

	var want struct {
		Failure struct {
			Status    int    `json:"status"`
			Origin    string `json:"origin"`
			Permanent bool   `json:"permanent"`
		} `json:"failure"`
	}
	mustJSON(t, c.Expect.Outcome, &want)
	if !isFailure {
		t.Fatalf("err = %v, want a failure", err)
	}
	if f.HTTPStatus() != want.Failure.Status || !strings.EqualFold(string(f.Origin()), want.Failure.Origin) ||
		f.Permanent() != want.Failure.Permanent {
		t.Errorf("failure = status %d, origin %s, permanent %v, want %+v", f.HTTPStatus(), f.Origin(), f.Permanent(), want.Failure)
	}
}

func (c RetryCase) checkRequests(t *testing.T, sent []RetryRequest) {
	t.Helper()
	if len(sent) != c.Expect.Requests {
		t.Fatalf("requests = %d, want %d", len(sent), c.Expect.Requests)
	}
	for i, r := range sent {
		// Each poll of a wait has its own id.
		if id := r.Header.Get("x-client-request-id"); c.Op != "wait" && (id == "" || id != sent[0].Header.Get("x-client-request-id")) {
			t.Errorf("request %d has the id %q, want that of the first", i+1, id)
		}
		// The source id is in the body.
		if c.Expect.SameBytes && !bytes.Equal(r.Body, sent[0].Body) {
			t.Errorf("request %d has another body than the first", i+1)
		}
		if i < len(c.Expect.AttemptTimeoutsMs) && r.Left.Milliseconds() != c.Expect.AttemptTimeoutsMs[i] {
			t.Errorf("attempt %d had %s left, want %d ms", i+1, r.Left, c.Expect.AttemptTimeoutsMs[i])
		}
	}
}

// checkLog checks one warning per retry, whose delay was waited, and at most one error, for the final failure.
func (c RetryCase) checkLog(t *testing.T, log *RetryLog, sent []RetryRequest, err error) {
	t.Helper()
	if strings.Contains(log.buf.String(), neverLogged) {
		t.Error("a log line holds the token, the tag or the data")
	}
	if n := len(log.Lines(t, slog.LevelError)); n > 1 || (err == nil && n > 0) {
		t.Errorf("error lines = %d with err = %v", n, err)
	}

	warnings := log.Lines(t, slog.LevelWarn)
	var ids []string
	for _, r := range sent {
		ids = append(ids, r.Header.Get("x-client-request-id"))
	}
	for i, w := range warnings {
		if !slices.Contains(ids, w.RequestID) || w.Origin == "" || (c.Op != "wait" && w.Attempt != i+1) {
			t.Errorf("warning %d = %+v, want the attempt, the origin and the request id", i+1, w)
		}
		if w.Origin == string(failure.Service) && w.Status == 0 {
			t.Errorf("warning %d = %+v, want the status of the answer", i+1, w)
		}
		if c.Op != "wait" && i+1 < len(sent) && sent[i+1].At.Sub(sent[i].At) != w.Delay {
			t.Errorf("retry %d came after %s, logged %s", i+1, sent[i+1].At.Sub(sent[i].At), w.Delay)
		}
	}
	if c.Op == "wait" {
		slices.Sort(ids)
		if retries := len(ids) - len(slices.Compact(ids)); retries != len(warnings) {
			t.Errorf("warnings = %d, want one per retry (%d)", len(warnings), retries)
		}
		return
	}

	share, want := 1.0, []int64{}
	if json.Unmarshal(c.Expect.SleepsMs, &want) != nil {
		var jittered struct {
			Of []int64 `json:"of"`
		}
		mustJSON(t, c.Expect.SleepsMs, &jittered)
		share, want = c.Jitter, jittered.Of
	}
	if len(warnings) != len(want) {
		t.Fatalf("delays = %+v, want %v ms", warnings, want)
	}
	for i, ms := range want {
		full := time.Duration(ms) * time.Millisecond
		if d := warnings[i].Delay; d != time.Duration(share*float64(full)) {
			t.Errorf("delay %d = %s, want %v of %s", i+1, d, share, full)
		}
	}
}

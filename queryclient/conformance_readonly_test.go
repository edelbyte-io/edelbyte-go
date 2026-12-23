package queryclient

// Conformance tests for read-only requests (QUERY-30: routing and the engine's refusal;
// QUERY-31: the engine's read-only marker on both ExecuteReadOnly routes) and for request
// options (QUERY-33: every option reaches the engine unchanged; QUERY-34: no default
// servertimeout). Every case is read from the manifest and asserted, except the
// aliasNormalization cases, which are skipped with their reason. A requestOptions case is
// run through each call and each way of passing the options. Only the HTTP transport is
// mocked.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/auth"
)

type readOnlyManifest struct {
	ReadOnly struct {
		Marker struct {
			Location string          `json:"location"`
			Option   string          `json:"option"`
			Value    json.RawMessage `json:"value"`
		} `json:"marker"`
		Routing           []routingCase           `json:"routing"`
		Refusal           refusalCase             `json:"refusal"`
		ReadOnlyExecution []readOnlyExecutionCase `json:"readOnlyExecution"`
		// AliasNormalization cases are only counted: Go sends the aliases as given.
		AliasNormalization []json.RawMessage `json:"aliasNormalization"`
	} `json:"readOnly"`
	RequestOptions struct {
		Passthrough []requestOptionsCase `json:"passthrough"`
		NoDefault   []requestOptionsCase `json:"noDefault"`
		// NullParameter and ParameterEncoding are the query parameter cases.
		NullParameter     []nullParameterCase     `json:"nullParameter"`
		ParameterEncoding []parameterEncodingCase `json:"parameterEncoding"`
	} `json:"requestOptions"`
}

type routingCase struct {
	Name  string `json:"name"`
	Csl   string `json:"csl"`
	Route string `json:"route"`
	// EmptyStatement lets an SDK whose query call refuses empty text skip routing.
	// ExecuteQuery sends empty text, so Go routes and asserts these cases like any other.
	EmptyStatement bool `json:"emptyStatement"`
}

type refusalCase struct {
	Fixture         string `json:"fixture"`
	Csl             string `json:"csl"`
	Path            string `json:"path"`
	Status          int    `json:"status"`
	MessageIncludes string `json:"messageIncludes"`
}

type readOnlyExecutionCase struct {
	Name string `json:"name"`
	Csl  string `json:"csl"`
	// Options is nil when the manifest says null: the caller passes no properties.
	Options       map[string]any             `json:"options"`
	Path          string                     `json:"path"`
	SentOptions   map[string]json.RawMessage `json:"sentOptions"`
	AbsentOptions []string                   `json:"absentOptions"`
}

// requestOptionsCase is one requestOptions case. Options is nil when the manifest says
// null (the caller passes no map). OptionsAbsent means properties carries no Options key.
// ClientDeadlineMs is the client deadline a noDefault case builds the client with.
type requestOptionsCase struct {
	Name             string                     `json:"name"`
	Options          map[string]any             `json:"options"`
	SentOptions      map[string]json.RawMessage `json:"sentOptions"`
	AbsentOptions    []string                   `json:"absentOptions"`
	OptionsAbsent    bool                       `json:"optionsAbsent"`
	ClientDeadlineMs *int                       `json:"clientDeadlineMs"`
}

// nullParameterCase is one requestOptions.nullParameter case: nil values leave a parameter out.
type nullParameterCase struct {
	Name              string         `json:"name"`
	Parameters        map[string]any `json:"parameters"`
	PresentParameters []string       `json:"presentParameters"`
	AbsentParameters  []string       `json:"absentParameters"`
}

// parameterEncodingCase is one requestOptions.parameterEncoding case: a value of Type is sent as the KQL
// literal text Literal, or refused when Refused is set.
type parameterEncodingCase struct {
	Name        string  `json:"name"`
	Type        string  `json:"type"`
	Value       any     `json:"value"`
	ValueMillis float64 `json:"valueMillis"`
	Literal     string  `json:"literal"`
	Refused     bool    `json:"refused"`
}

func loadReadOnlyManifest(t *testing.T) readOnlyManifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(findConformanceDir(t), "manifest.json"))
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	var m readOnlyManifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	return m
}

// sentRequest is one request the readOnlyTransport saw.
type sentRequest struct {
	path   string
	header http.Header
	body   []byte
}

// readOnlyTransport answers each endpoint with a real fixture of its protocol, so
// both ExecuteReadOnly routes parse a response, and records every request.
type readOnlyTransport struct {
	query, mgmt []byte
	mu          sync.Mutex
	requests    []sentRequest
}

func (rt *readOnlyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	rt.mu.Lock()
	rt.requests = append(rt.requests, sentRequest{path: req.URL.Path, header: req.Header.Clone(), body: body})
	rt.mu.Unlock()
	var resp []byte
	switch req.URL.Path {
	case "/v2/rest/query":
		resp = rt.query
	case "/v1/rest/mgmt":
		resp = rt.mgmt
	default:
		return nil, fmt.Errorf("readOnlyTransport: unexpected path %q", req.URL.Path)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(resp)),
	}, nil
}

func newReadOnlyTransport(t *testing.T) *readOnlyTransport {
	t.Helper()
	return &readOnlyTransport{
		query: loadQueryFixture(t, "v2_scalar.json"),
		mgmt:  loadQueryFixture(t, "v1_mgmt_show_tables.json"),
	}
}

func newReadOnlyClient(t *testing.T, rt http.RoundTripper, provider auth.TokenProvider, opts ...ClientOption) *V2QueryClient {
	t.Helper()
	c, err := New("http://localhost:8080", append([]ClientOption{
		WithHTTPClient(&http.Client{Transport: rt}), WithTokenProvider(provider),
	}, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// countingTokenProvider hands out a token and counts every acquisition.
func countingTokenProvider(calls *atomic.Int32) auth.TokenProvider {
	return auth.NewUserTokenProvider("counting", func(context.Context, auth.TokenRequest) (auth.AccessToken, error) {
		calls.Add(1)
		return auth.AccessToken{Token: "test-token"}, nil
	})
}

// sentBody is the part of a request body these tests read back.
type sentBody struct {
	Db         string `json:"db"`
	Csl        string `json:"csl"`
	Properties *struct {
		Options    map[string]json.RawMessage `json:"Options"`
		Parameters map[string]json.RawMessage `json:"Parameters"`
	} `json:"properties"`
}

func decodeSentBody(t *testing.T, r sentRequest) sentBody {
	t.Helper()
	var b sentBody
	if err := json.Unmarshal(r.body, &b); err != nil {
		t.Fatalf("decode sent body: %v (%s)", err, r.body)
	}
	return b
}

func (b sentBody) options() map[string]json.RawMessage {
	if b.Properties == nil {
		return nil
	}
	return b.Properties.Options
}

// jsonEqual compares two JSON values, not their spelling.
func jsonEqual(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

// assertSentOptions applies the manifest rule: the sent properties.Options hold every
// sentOptions entry with exactly that JSON value and none of the absentOptions keys.
func assertSentOptions(t *testing.T, sent map[string]json.RawMessage, want map[string]json.RawMessage, absent []string) {
	t.Helper()
	for key, value := range want {
		got, ok := sent[key]
		if !ok {
			t.Errorf("sent properties.Options lacks %q (want %s); sent %v", key, value, rawMapString(sent))
			continue
		}
		if !jsonEqual(got, value) {
			t.Errorf("sent properties.Options[%q] = %s, want %s", key, got, value)
		}
	}
	for _, key := range absent {
		if got, ok := sent[key]; ok {
			t.Errorf("sent properties.Options carries %q = %s, want it absent", key, got)
		}
	}
}

func rawMapString(m map[string]json.RawMessage) string {
	out, _ := json.Marshal(m)
	return string(out)
}

// callerProperties builds the caller's properties from manifest options, sharing the map so a test can see whether the
// SDK wrote to it. Nil when the manifest says the caller passes none.
func callerProperties(options map[string]any) *ClientRequestProperties {
	if options == nil {
		return nil
	}
	return &ClientRequestProperties{Options: RequestOptions(options)}
}

var routePaths = map[string]string{"query": "/v2/rest/query", "management": "/v1/rest/mgmt"}

// QUERY-30: through ExecuteReadOnly every case reaches the endpoint of its route
// exactly once, with csl unchanged and the read-only marker; IsManagementCommand
// agrees.
func TestConformance_QUERY30_ReadOnlyRouting(t *testing.T) {
	cases := loadReadOnlyManifest(t).ReadOnly.Routing
	if len(cases) == 0 {
		t.Fatal("manifest.readOnly.routing is empty or unreadable; check conformance/manifest.json")
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			wantPath, ok := routePaths[tc.Route]
			if !ok {
				t.Fatalf("manifest route %q is unknown", tc.Route)
			}
			if got := IsManagementCommand(tc.Csl); got != (tc.Route == "management") {
				t.Errorf("IsManagementCommand(%+q) = %v, want route %s", tc.Csl, got, tc.Route)
			}

			var tokenCalls atomic.Int32
			rt := newReadOnlyTransport(t)
			c := newReadOnlyClient(t, rt, countingTokenProvider(&tokenCalls))
			if _, err := c.ExecuteReadOnly(context.Background(), "Samples", tc.Csl, nil); err != nil {
				t.Fatalf("ExecuteReadOnly(%+q): %v", tc.Csl, err)
			}
			if len(rt.requests) != 1 {
				t.Fatalf("sent %d request(s), want exactly 1", len(rt.requests))
			}
			if got := rt.requests[0].path; got != wantPath {
				t.Errorf("routed to %s, want %s", got, wantPath)
			}
			body := decodeSentBody(t, rt.requests[0])
			if body.Csl != tc.Csl {
				t.Errorf("sent csl %+q, want the statement unchanged %+q", body.Csl, tc.Csl)
			}
			assertSentOptions(t, body.options(),
				map[string]json.RawMessage{optionRequestReadOnly: json.RawMessage("true")}, nil)
			if n := tokenCalls.Load(); n != 1 {
				t.Errorf("acquired %d token(s) for one request, want 1", n)
			}
		})
	}
}

// QUERY-30: the engine's captured refusal of a read-only mutation surfaces as a
// *QueryError carrying the engine's message.
func TestConformance_QUERY30_EngineRefusal(t *testing.T) {
	refusal := loadReadOnlyManifest(t).ReadOnly.Refusal
	body, err := os.ReadFile(filepath.Join(findConformanceDir(t), refusal.Fixture))
	if err != nil {
		t.Fatalf("load refusal fixture: %v", err)
	}
	rt := &readOnlyTransport{mgmt: body}
	c := newReadOnlyClient(t, rt, auth.NewStaticTokenProvider("test-token"))
	_, err = c.ExecuteReadOnly(context.Background(), "Samples", refusal.Csl, nil)
	var qe *QueryError
	if !errors.As(err, &qe) {
		t.Fatalf("error = %v (%T), want *QueryError", err, err)
	}
	if !strings.Contains(qe.Error(), refusal.MessageIncludes) {
		t.Errorf("error %q does not contain %q", qe.Error(), refusal.MessageIncludes)
	}
	if len(rt.requests) != 1 || rt.requests[0].path != refusal.Path {
		t.Errorf("sent %d request(s), want one to %s", len(rt.requests), refusal.Path)
	}
}

// QUERY-31: both ExecuteReadOnly routes send
// request_read_only: true; a caller false is overridden, the caller's other options
// are sent, and the caller's options map is left as it was.
func TestConformance_QUERY31_ReadOnlyExecution(t *testing.T) {
	cases := loadReadOnlyManifest(t).ReadOnly.ReadOnlyExecution
	if len(cases) == 0 {
		t.Fatal("manifest.readOnly.readOnlyExecution is empty or unreadable; check conformance/manifest.json")
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			before := maps.Clone(tc.Options)
			var tokenCalls atomic.Int32
			rt := newReadOnlyTransport(t)
			c := newReadOnlyClient(t, rt, countingTokenProvider(&tokenCalls))
			if _, err := c.ExecuteReadOnly(context.Background(), "Samples", tc.Csl, callerProperties(tc.Options)); err != nil {
				t.Fatalf("ExecuteReadOnly(%+q): %v", tc.Csl, err)
			}
			if len(rt.requests) != 1 {
				t.Fatalf("sent %d request(s), want exactly 1", len(rt.requests))
			}
			if got := rt.requests[0].path; got != tc.Path {
				t.Errorf("routed to %s, want %s", got, tc.Path)
			}
			body := decodeSentBody(t, rt.requests[0])
			if body.Csl != tc.Csl {
				t.Errorf("sent csl %+q, want %+q", body.Csl, tc.Csl)
			}
			assertSentOptions(t, body.options(), tc.SentOptions, tc.AbsentOptions)
			if !reflect.DeepEqual(tc.Options, before) {
				t.Errorf("caller options changed to %v, want %v", tc.Options, before)
			}
		})
	}
}

// requestOptionCalls are the three calls every requestOptions case goes through.
var requestOptionCalls = []struct {
	name string
	path string
	run  func(c *V2QueryClient, properties *ClientRequestProperties) error
}{
	{"ExecuteQuery", "/v2/rest/query", func(c *V2QueryClient, properties *ClientRequestProperties) error {
		_, err := c.ExecuteQuery(context.Background(), "Samples", "Logs | take 10", properties)
		return err
	}},
	{"ExecuteMgmt", "/v1/rest/mgmt", func(c *V2QueryClient, properties *ClientRequestProperties) error {
		_, err := c.ExecuteMgmt(context.Background(), "Samples", ".show tables", properties)
		return err
	}},
	{"ExecuteQueryStreaming", "/v2/rest/query", func(c *V2QueryClient, properties *ClientRequestProperties) error {
		res, err := c.ExecuteQueryStreaming(context.Background(), "Samples", "Logs | take 10", properties)
		if err == nil {
			err = res.Close()
		}
		return err
	}},
}

// assertRequestOptionsCases runs every case through each call: no error
// before the request, one request to the call's endpoint, the sent properties.Options
// equal to the case's map, and the caller's options map as it was.
func assertRequestOptionsCases(t *testing.T, cases []requestOptionsCase) {
	t.Helper()
	if len(cases) == 0 {
		t.Fatal("manifest.requestOptions section is empty or unreadable; check conformance/manifest.json")
	}
	for _, tc := range cases {
		for _, call := range requestOptionCalls {
			t.Run(tc.Name+"/"+call.name, func(t *testing.T) {
				before := maps.Clone(tc.Options)
				var tokenCalls atomic.Int32
				rt := newReadOnlyTransport(t)
				c := newReadOnlyClient(t, rt, countingTokenProvider(&tokenCalls))
				if tc.ClientDeadlineMs != nil {
					withClientDeadline(c, time.Duration(*tc.ClientDeadlineMs)*time.Millisecond)
				}
				if err := call.run(c, callerProperties(tc.Options)); err != nil {
					t.Fatalf("%s: %v", call.name, err)
				}
				if len(rt.requests) != 1 {
					t.Fatalf("sent %d request(s), want exactly 1", len(rt.requests))
				}
				if got := rt.requests[0].path; got != call.path {
					t.Errorf("sent to %s, want %s", got, call.path)
				}
				sent := decodeSentBody(t, rt.requests[0]).options()
				if tc.OptionsAbsent && sent != nil {
					t.Errorf("sent properties.Options = %s, want no Options key", rawMapString(sent))
				}
				assertSentOptions(t, sent, tc.SentOptions, tc.AbsentOptions)
				if len(sent) != len(tc.SentOptions) {
					t.Errorf("sent properties.Options = %s, want exactly the %d option(s) of the case", rawMapString(sent), len(tc.SentOptions))
				}
				if !reflect.DeepEqual(tc.Options, before) {
					t.Errorf("caller options changed to %v, want %v", tc.Options, before)
				}
			})
		}
	}
}

// withClientDeadline gives a client built over WithHTTPClient the deadline an owned client
// has by default, which WithHTTPClient switches off.
func withClientDeadline(c *V2QueryClient, d time.Duration) {
	c.queryTimeout, c.managementTimeout = d, d
}

// Every option the caller passes is sent as given, whatever its name or value; the SDK
// translates and checks nothing.
func TestRequestOptions_Passthrough(t *testing.T) {
	assertRequestOptionsCases(t, loadReadOnlyManifest(t).RequestOptions.Passthrough)
}

// The SDK adds no servertimeout of its own: not by default, and not from a client deadline
// when the caller sets none.
func TestRequestOptions_NoDefault(t *testing.T) {
	assertRequestOptionsCases(t, loadReadOnlyManifest(t).RequestOptions.NoDefault)
	for _, call := range requestOptionCalls {
		t.Run("a client deadline and no options send no servertimeout/"+call.name, func(t *testing.T) {
			rt := newReadOnlyTransport(t)
			c := newReadOnlyClient(t, rt, auth.NewStaticTokenProvider("test-token"))
			withClientDeadline(c, 30*time.Second)
			if err := call.run(c, nil); err != nil {
				t.Fatalf("%s: %v", call.name, err)
			}
			if len(rt.requests) != 1 {
				t.Fatalf("sent %d request(s), want exactly 1", len(rt.requests))
			}
			if sent := decodeSentBody(t, rt.requests[0]).options(); sent != nil {
				t.Errorf("sent properties.Options = %s, want none", rawMapString(sent))
			}
		})
	}
}

// The readOnly.aliasNormalization cases ask for the translation Go removed; the
// requestOptions.passthrough cases assert that the aliases are sent as given.
func TestConformance_AliasNormalization(t *testing.T) {
	n := len(loadReadOnlyManifest(t).ReadOnly.AliasNormalization)
	t.Skipf("%d aliasNormalization case(s) superseded by requestOptions.passthrough: Go sends request_readonly and request_readonly_hardline as given", n)
}

// The manifest's marker is the one the SDK sends.
func TestConformance_ReadOnlyMarkerName(t *testing.T) {
	ro := loadReadOnlyManifest(t).ReadOnly
	if ro.Marker.Location != "properties.Options" || ro.Marker.Option != optionRequestReadOnly ||
		!jsonEqual(ro.Marker.Value, json.RawMessage("true")) {
		t.Errorf("manifest marker = %+v, want properties.Options.%s = true", ro.Marker, optionRequestReadOnly)
	}
}

// parameterCalls are the calls a parameter case goes through: the three above and a read-only query and management
// command.
var parameterCalls = append(requestOptionCalls[:len(requestOptionCalls):len(requestOptionCalls)], []struct {
	name string
	path string
	run  func(c *V2QueryClient, properties *ClientRequestProperties) error
}{
	{"ExecuteReadOnlyQuery", "/v2/rest/query", func(c *V2QueryClient, properties *ClientRequestProperties) error {
		_, err := c.ExecuteReadOnly(context.Background(), "Samples", "Logs | take 10", properties)
		return err
	}},
	{"ExecuteReadOnlyMgmt", "/v1/rest/mgmt", func(c *V2QueryClient, properties *ClientRequestProperties) error {
		_, err := c.ExecuteReadOnly(context.Background(), "Samples", ".show tables", properties)
		return err
	}},
}...)

// parameterProperties builds the properties for a case's parameters through the public setters.
func parameterProperties(params map[string]any) *ClientRequestProperties {
	p := &ClientRequestProperties{}
	for name, value := range params {
		if text, ok := value.(kqlLiteral); ok {
			p.SetParameterLiteral(name, string(text))
			continue
		}
		p.SetParameter(name, value)
	}
	return p
}

// sentParameters runs one call with the parameters and returns the sent properties.Parameters.
func sentParameters(t *testing.T, call int, params map[string]any) (map[string]json.RawMessage, *readOnlyTransport, int32, error) {
	t.Helper()
	var tokenCalls atomic.Int32
	rt := newReadOnlyTransport(t)
	c := newReadOnlyClient(t, rt, countingTokenProvider(&tokenCalls))
	err := parameterCalls[call].run(c, parameterProperties(params))
	if err != nil || len(rt.requests) != 1 {
		return nil, rt, tokenCalls.Load(), err
	}
	body := decodeSentBody(t, rt.requests[0])
	if body.Properties == nil {
		return nil, rt, tokenCalls.Load(), nil
	}
	return body.Properties.Parameters, rt, tokenCalls.Load(), nil
}

// A parameter whose value is nil is left out, the others are sent; nothing left sends no Parameters.
func TestRequestOptions_NullParameter(t *testing.T) {
	cases := loadReadOnlyManifest(t).RequestOptions.NullParameter
	if len(cases) == 0 {
		t.Fatal("manifest.requestOptions.nullParameter is empty or unreadable; check conformance/manifest.json")
	}
	for _, tc := range cases {
		for call := range parameterCalls {
			t.Run(tc.Name+"/"+parameterCalls[call].name, func(t *testing.T) {
				sent, rt, _, err := sentParameters(t, call, tc.Parameters)
				if err != nil || len(rt.requests) != 1 {
					t.Fatalf("error %v, %d request(s), want none and 1", err, len(rt.requests))
				}
				for _, name := range tc.PresentParameters {
					if _, ok := sent[name]; !ok {
						t.Errorf("sent Parameters lacks %q: %s", name, rawMapString(sent))
					}
				}
				for _, name := range tc.AbsentParameters {
					if _, ok := sent[name]; ok {
						t.Errorf("sent Parameters carries %q, want it left out", name)
					}
				}
				if len(tc.PresentParameters) == 0 && sent != nil {
					t.Errorf("sent Parameters %s, want no Parameters", rawMapString(sent))
				}
			})
		}
	}
}

// goParameterValue builds the Go value of an encoding case.
func goParameterValue(t *testing.T, tc parameterEncodingCase) any {
	t.Helper()
	switch tc.Type {
	case "string":
		return tc.Value.(string)
	case "long":
		return int64(tc.Value.(float64))
	case "bool":
		return tc.Value.(bool)
	case "real":
		switch v := tc.Value.(type) {
		case string:
			return map[string]float64{"NaN": math.NaN(), "+Inf": math.Inf(1), "-Inf": math.Inf(-1)}[v]
		default:
			return v.(float64)
		}
	case "datetime":
		at, err := time.Parse(time.RFC3339Nano, tc.Value.(string))
		if err != nil {
			t.Fatalf("case %q: %v", tc.Name, err)
		}
		return at
	case "timespan":
		return time.Duration(tc.ValueMillis) * time.Millisecond
	case "guid":
		return uuid.MustParse(tc.Value.(string))
	case "literal":
		return kqlLiteral(tc.Value.(string))
	case "unsupported":
		return map[string]any{}
	}
	t.Fatalf("case %q: unknown type %q", tc.Name, tc.Type)
	return nil
}

// QUERY-36: each parameter is sent as KQL literal text in a JSON string; a type with no literal is refused naming the
// parameter, before a token is fetched or a request is sent.
func TestRequestOptions_ParameterEncoding(t *testing.T) {
	cases := loadReadOnlyManifest(t).RequestOptions.ParameterEncoding
	if len(cases) == 0 {
		t.Fatal("manifest.requestOptions.parameterEncoding is empty or unreadable; check conformance/manifest.json")
	}
	for _, tc := range cases {
		for call := range parameterCalls {
			t.Run(tc.Name+"/"+parameterCalls[call].name, func(t *testing.T) {
				sent, rt, tokens, err := sentParameters(t, call, map[string]any{"p": goParameterValue(t, tc)})
				if tc.Refused {
					var qe *QueryError
					if !errors.As(err, &qe) || !strings.Contains(qe.Error(), `"p"`) {
						t.Fatalf("error = %v, want a *QueryError naming the parameter", err)
					}
					if len(rt.requests) != 0 || tokens != 0 {
						t.Errorf("%d request(s) and %d token(s), want none before the refusal", len(rt.requests), tokens)
					}
					return
				}
				if err != nil {
					t.Fatalf("error: %v", err)
				}
				want, _ := json.Marshal(tc.Literal)
				if string(sent["p"]) != string(want) {
					t.Errorf("sent Parameters[p] = %s, want %s", sent["p"], want)
				}
			})
		}
	}
}

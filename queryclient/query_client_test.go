package queryclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/auth"
)

// ---- newRequestID ----

var uuidRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func TestNewRequestID_Format(t *testing.T) {
	for _, op := range []string{"query", "mgmt", "ingest"} {
		prefix := "EBGO." + op + ";"
		id := newRequestID(op)
		if !strings.HasPrefix(id, prefix) {
			t.Fatalf("op %q: got %q, want %q prefix", op, id, prefix)
		}
		if !uuidRe.MatchString(strings.TrimPrefix(id, prefix)) {
			t.Fatalf("UUID part of %q is not a valid UUID", id)
		}
	}
}

func TestNewRequestID_Unique(t *testing.T) {
	if a, b := newRequestID("query"), newRequestID("query"); a == b {
		t.Fatalf("newRequestID() returned same value twice: %q", a)
	}
}

// A cluster URL that embeds credentials is refused, WithTrustAll too, by an error that does not
// show them. Accepted, net/http would print the user name in every transport error, and the whole
// URL when it cannot parse it.
func TestNew_RefusesCredentialsInTheURL(t *testing.T) {
	for _, u := range []string{
		"https://alice:PWLEAK@x.edelbyte.cloud",
		"http://alice:PWLEAK@localhost:8080",
		"https://alice@x.edelbyte.cloud",
		"https://alice:PW LEAK@x.edelbyte.cloud",
		"https:/alice:PWLEAK@x.edelbyte.cloud",
		"https:\\/alice:PWLEAK@x.edelbyte.cloud",
		"https:\t//alice:PWLEAK@x.edelbyte.cloud",
		"https://alice:PWLEAK@/edelbyte",
		"https://alice:PW#LEAK@x.edelbyte.cloud",
		"https://alice:PW/LEAK@x.edelbyte.cloud",
		"https://alice:123/PWLEAK@x.edelbyte.cloud",
		"//alice@x.edelbyte.cloud:443",
	} {
		for _, trustAll := range []bool{false, true} {
			_, err := New(u, WithTrustAll(trustAll))
			var f failure.Error
			if !errors.As(err, &f) || f.Origin() != failure.Client {
				t.Errorf("New(%q, trustAll=%v) = %v, want a client refusal", u, trustAll, err)
				continue
			}
			if text := fmt.Sprintf("%v %#v", err, err); strings.Contains(text, "alice") || strings.Contains(text, "PW") {
				t.Errorf("New(%q, trustAll=%v) shows the credentials: %s", u, trustAll, text)
			}
		}
	}
	if _, err := New("https://x.edelbyte.cloud/db"); err != nil {
		t.Errorf("a URL without an @ should build: %v", err)
	}
}

func TestQueryError_OmitsEmptyCodeAndStatus(t *testing.T) {
	cause := errors.New("connection reset")
	for _, tc := range []struct {
		err  *QueryError
		want string
	}{
		{&QueryError{StatusCode: 400, Code: "BadRequest", Message: "bad query"}, "edelbyte: bad query (code=BadRequest, status=400)"},
		{&QueryError{StatusCode: 503, Message: "unavailable"}, "edelbyte: unavailable (status=503)"},
		{&QueryError{Code: "Semantic", Message: "in-band error"}, "edelbyte: in-band error (code=Semantic)"},
		{&QueryError{Message: "query failed", Cause: cause}, "edelbyte: query failed: connection reset"},
		{&QueryError{Message: "query failed", Cause: cause, RequestID: "r1"}, "edelbyte: query failed: connection reset (request_id=r1)"},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}

// ---- QueryResult.PrimaryResult (rich Table accessor) ----

func TestPrimaryResult_Named(t *testing.T) {
	r := &QueryResult{Tables: []ResultTable{
		{TableName: "QueryStatus"},
		{TableName: "PrimaryResult"},
	}}
	got := r.PrimaryResult()
	if got == nil || got.Name() != "PrimaryResult" {
		t.Fatalf("got %v, want PrimaryResult", got)
	}
}

func TestPrimaryResult_FallbackFirst(t *testing.T) {
	r := &QueryResult{Tables: []ResultTable{
		{TableName: "QueryStatus"},
	}}
	got := r.PrimaryResult()
	if got == nil || got.Name() != "QueryStatus" {
		t.Fatalf("got %v, want QueryStatus as fallback", got)
	}
}

func TestPrimaryResult_Empty(t *testing.T) {
	r := &QueryResult{}
	if r.PrimaryResult() != nil {
		t.Fatal("expected nil for empty QueryResult")
	}
}

// ---- resolveCall ----

func TestResolveCall_AutoRequestID(t *testing.T) {
	c := &V2QueryClient{}
	if co, _ := c.resolveCall("db", nil, "query", readWrite); !strings.HasPrefix(co.clientRequestID, "EBGO.query;") {
		t.Fatalf("got %q, want EBGO.query; prefix", co.clientRequestID)
	}
	if co, _ := c.resolveCall("db", &ClientRequestProperties{ClientRequestID: " "}, "mgmt", readWrite); !strings.HasPrefix(co.clientRequestID, "EBGO.mgmt;") {
		t.Fatalf("got %q, want EBGO.mgmt; prefix for a blank id", co.clientRequestID)
	}
}

func TestResolveCall_FieldsReachTheCall(t *testing.T) {
	c := &V2QueryClient{}
	co, err := c.resolveCall(" db ", &ClientRequestProperties{ClientRequestID: "trace-123", Dialect: "Pgsql"}, "query", readWrite)
	if err != nil || co.clientRequestID != "trace-123" || co.dialect != "Pgsql" || co.database != "db" || co.properties != nil {
		t.Fatalf("got %+v, %v; want id trace-123, dialect Pgsql, database db and no properties", co, err)
	}
	if _, err := c.resolveCall("db", &ClientRequestProperties{ClientRequestID: "bad\u00e9"}, "query", readWrite); err == nil {
		t.Fatal("an id outside printable ASCII should be refused")
	}
}

// ---- ClientRequestProperties on the wire ----

func TestClientRequestProperties_WireCarriesOptionsAndParameters(t *testing.T) {
	own := RequestOptions{"notruncation": true, "truncationmaxrecords": 10}
	props := &ClientRequestProperties{Options: own, Parameters: map[string]any{"n": 42, "name": "hello", "on": true}}
	rp, err := props.wire(readWrite)
	if err != nil {
		t.Fatalf("wire: %v", err)
	}
	if !reflect.DeepEqual(map[string]any(rp.Options), map[string]any(own)) {
		t.Fatalf("options: got %v, want %v", rp.Options, own)
	}
	for name, want := range map[string]string{"n": `"42"`, "name": `"hello"`, "on": `"true"`} {
		if got := string(rp.Parameters[name]); got != want {
			t.Errorf("parameter %s: got %s, want %s (KQL literal text in a JSON string)", name, got, want)
		}
	}

	// A copy is sent: the options map and the struct stay as the caller wrote them.
	rp.Options["added"] = 1
	if len(own) != 2 || len(props.Options) != 2 {
		t.Fatalf("the caller's options were written to: %v", own)
	}
}

func TestClientRequestProperties_ReadOnlyMarkWinsOverTheCallers(t *testing.T) {
	props := &ClientRequestProperties{Options: RequestOptions{"request_read_only": false, "a": 1}}
	rp, err := props.wire(readOnly)
	if err != nil || rp.Options["request_read_only"] != true || rp.Options["a"] != 1 {
		t.Fatalf("got %v, %v; want request_read_only true and a kept", rp, err)
	}
	if props.Options["request_read_only"] != false {
		t.Fatal("the caller's options were written to")
	}
	if rp, err = ((*ClientRequestProperties)(nil)).wire(readWrite); rp != nil || err != nil {
		t.Fatalf("nil properties: got %v, %v; want nothing to send", rp, err)
	}
}

func TestClientRequestProperties_AllNilParametersSendNoProperties(t *testing.T) {
	rp, err := (&ClientRequestProperties{Parameters: map[string]any{"a": nil}}).wire(readWrite)
	if rp != nil || err != nil {
		t.Fatalf("got %v, %v; want nothing to send", rp, err)
	}
}

// ---- ClientRequestProperties setters ----

func TestClientRequestProperties_ChainReachesTheWireAsTheFieldsDo(t *testing.T) {
	chained := (&ClientRequestProperties{}).
		SetOption("truncationmaxrecords", 10).SetOption("notruncation", true).
		SetParameter("n", 1).SetParameterLiteral("tags", "dynamic(['a'])")
	byField := &ClientRequestProperties{
		Options:    RequestOptions{"truncationmaxrecords": 10, "notruncation": true},
		Parameters: map[string]any{"n": 1, "tags": kqlLiteral("dynamic(['a'])")},
	}

	got, _ := chained.wire(readWrite)
	want, _ := byField.wire(readWrite)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("chained %+v, by field %+v", got, want)
	}
	if text := string(got.Parameters["tags"]); text != `"dynamic(['a'])"` {
		t.Fatalf("literal parameter sent as %s, want the text as given", text)
	}
}

func TestClientRequestProperties_UnchangedByCalls(t *testing.T) {
	// The struct and its maps are as they were after plain and read-only calls.
	// A nil parameter is left out of the request, not deleted from the caller's map.
	props := (&ClientRequestProperties{ClientRequestID: "id-1"}).SetOption("a", 1).SetParameter("n", 2).SetParameter("gone", nil)
	before := &ClientRequestProperties{
		ClientRequestID: "id-1",
		Options:         RequestOptions{"a": 1},
		Parameters:      map[string]any{"n": 2, "gone": nil},
	}
	rt := newReadOnlyTransport(t)
	qc := newReadOnlyClient(t, rt, auth.NewStaticTokenProvider("t"))
	if _, err := qc.ExecuteQuery(context.Background(), "db", "T | take 1", props); err != nil {
		t.Fatal(err)
	}
	if _, err := qc.ExecuteReadOnly(context.Background(), "db", "T | take 1", props); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(props, before) {
		t.Fatalf("the call changed the caller's properties: %+v, want %+v", props, before)
	}
}

// ---- parameter literals ----

type countParameter int64

// Named types of the other kinds: the kind decides, not the exact type.
type (
	cityParameter  string
	flagParameter  bool
	ratioParameter float64
)

func TestParameterLiteral_TypesBeyondTheManifest(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  string
	}{
		{"a named integer type is digits", countParameter(7), "7"},
		{"a duration is a timespan, not digits", 90 * time.Second, "timespan(00:01:30)"},
		{"a negative duration", -(36*time.Hour + 150*time.Millisecond), "timespan(-1.12:00:00.1500000)"},
		{"a float32 is written in its own shortest form", float32(0.1), "0.1"},
		{"a large real is in e notation", 1e10, "1e+10"},
		{"negative zero", math.Copysign(0, -1), "-0.0"},
		{"an unsigned integer", uint8(200), "200"},
		{"a negative integer", int64(-5), "-5"},
		{"an int8", int8(-8), "-8"},
		{"an int16", int16(-16), "-16"},
		{"an int32", int32(-7), "-7"},
		{"a uint", uint(7), "7"},
		{"a uint16", uint16(65535), "65535"},
		{"a uint32", uint32(4294967295), "4294967295"},
		{"a uintptr", uintptr(7), "7"},
		{"a float32 below the plain range", float32(1e-5), "1e-05"},
		{"a float32 above the plain range", float32(1.5e10), "1.5e+10"},
		{"a named string", cityParameter("Berlin"), "Berlin"},
		{"a named string that starts as a quote", cityParameter("'x"), `"'x"`},
		{"a json.Number is its text", json.Number("12"), "12"},
		{"a named bool", flagParameter(true), "true"},
		{"a named float", ratioParameter(3), "3.0"},
		{"the smallest int64", int64(math.MinInt64), "-9223372036854775808"},
		{"the largest uint64", uint64(math.MaxUint64), "18446744073709551615"},
		{"a negative named integer type", countParameter(-3), "-3"},
		// The plain-decimal range is 0.001 up to but not including 10,000,000; outside it Go's shortest form.
		{"the lower edge of the plain range", 0.001, "0.001"},
		{"below the plain range, still plain in Go's shortest form", 0.0005, "0.0005"},
		{"a tiny real is in e notation", 1e-5, "1e-05"},
		{"just below the upper edge", 9999999.5, "9999999.5"},
		{"the upper edge is in e notation", 1e7, "1e+07"},
		{"a whole real above the edge", 12345678.0, "1.2345678e+07"},
		{"zero keeps its fraction", 0.0, "0.0"},
		{"a negative whole real keeps sign and fraction", -1234.0, "-1234.0"},
		{"a time in another zone is sent in UTC", time.Date(2020, 12, 12, 22, 20, 20, 0, time.FixedZone("x", 7200)), "datetime(2020-12-12T20:20:20.0000000Z)"},
		{"one tick of a duration", time.Duration(100), "timespan(00:00:00.0000001)"},
		{"a zero duration", time.Duration(0), "timespan(00:00:00)"},
		// A text is quoted and escaped only when it starts as a quoted literal.
		{"a single quote start", "'x'", `"'x'"`},
		{"a backtick start", "`x", "\"`x\""},
		{"a tilde start", "~x", `"~x"`},
		{"an at start", "@", `"@"`},
		{"a lone double quote", `"`, `"\""`},
		{"H and a double quote", `H"x`, `"H\"x"`},
		{"h and a double quote", `h"x`, `"h\"x"`},
		{"H and a single quote", "H'x", `"H'x"`},
		{"h and a single quote", "h'x", `"h'x"`},
		{"a backslash after a quote", `"a\b`, `"\"a\\b"`},
		{"control characters after a quote", "'x\n\r\t", `"'x\n\r\t"`},
		{"a multibyte rune after a quote", `"é`, `"\"é"`},
		{"hello is as given", "Hello", "Hello"},
		{"hat is as given", "hat", "hat"},
		{"a lone h is as given", "h", "h"},
		{"a lone H is as given", "H", "H"},
		{"the empty text is as given", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, send, err := parameterLiteral("p", tc.value)
			if err != nil || !send || got != tc.want {
				t.Fatalf("parameterLiteral(%v) = %q, %v, %v; want %q", tc.value, got, send, err, tc.want)
			}
		})
	}
	for _, unsupported := range []any{[]int{1}, struct{}{}, new(int), (*string)(nil), json.RawMessage(`1`)} {
		if _, _, err := parameterLiteral("p", unsupported); err == nil {
			t.Errorf("%T should be refused", unsupported)
		}
	}
}

// A call reads the struct and never writes to it: not the id it generates, not the trimmed id, not a replaced value.
func TestClientRequestProperties_NeverWrittenByACall(t *testing.T) {
	rt := newReadOnlyTransport(t)
	qc := newReadOnlyClient(t, rt, auth.NewStaticTokenProvider("t"))

	empty := &ClientRequestProperties{}
	padded := &ClientRequestProperties{ClientRequestID: " id-2 "}
	for i := 0; i < 2; i++ {
		for _, props := range []*ClientRequestProperties{empty, padded} {
			if _, err := qc.ExecuteQuery(context.Background(), "db", "T | take 1", props); err != nil {
				t.Fatal(err)
			}
		}
	}

	if empty.ClientRequestID != "" {
		t.Errorf("the generated id was written to the caller's struct: %q", empty.ClientRequestID)
	}
	if padded.ClientRequestID != " id-2 " {
		t.Errorf("the trimmed id was written to the caller's struct: %q", padded.ClientRequestID)
	}
	first, second := rt.requests[0].header.Get("x-client-request-id"), rt.requests[2].header.Get("x-client-request-id")
	if first == "" || first == second {
		t.Errorf("a struct with no id should send a fresh id each call, got %q then %q", first, second)
	}
	if got := rt.requests[1].header.Get("x-client-request-id"); got != "id-2" {
		t.Errorf("the padded id was sent as %q, want id-2", got)
	}
}

// Setting a name again replaces its value, and the name is kept exactly as written.
func TestClientRequestProperties_SettersReplaceAndKeepTheName(t *testing.T) {
	p := (&ClientRequestProperties{}).SetOption("Limit", 1).SetOption("Limit", 2).SetParameter("N", 1).SetParameter("N", 2)

	if !reflect.DeepEqual(p.Options, RequestOptions{"Limit": 2}) {
		t.Errorf("Options = %v, want Limit=2", p.Options)
	}
	if !reflect.DeepEqual(p.Parameters, map[string]any{"N": 2}) {
		t.Errorf("Parameters = %v, want N=2", p.Parameters)
	}
	rp, err := p.wire(readWrite)
	if err != nil {
		t.Fatal(err)
	}
	if got := rawMapString(rp.Parameters); got != `{"N":"2"}` {
		t.Errorf("sent Parameters = %s, want {\"N\":\"2\"}", got)
	}
}

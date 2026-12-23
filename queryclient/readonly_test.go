package queryclient

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"unicode"

	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/wire"
)

func TestIsManagementCommand(t *testing.T) {
	cases := []struct {
		csl  string
		want bool
	}{
		{"Logs | take 10", false},
		{"", false},
		{".show databases", true},
		{".drop table T", true},
		{"  // list them\n.show tables", true},
		{"// only a comment", false},
		{"/* c */ .show tables", false},
		{"Logs\n.drop table T", false},
		{".show tables; .drop table T", true},
		{string(rune(0x200B)) + ".drop table T", false},
	}
	for _, tc := range cases {
		if got := IsManagementCommand(tc.csl); got != tc.want {
			t.Errorf("IsManagementCommand(%+q) = %v, want %v", tc.csl, got, tc.want)
		}
	}
}

func TestExecuteReadOnly_RoutesQueryToV2(t *testing.T) {
	c, cap := mockClientCapturing(t, []byte("[]"))
	if _, err := c.ExecuteReadOnly(context.Background(), "db", "Logs | take 1", nil); err != nil {
		t.Fatalf("ExecuteReadOnly query: %v", err)
	}
	if len(cap.requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(cap.requests))
	}
	if got := cap.requests[0].URL.Path; got != "/v2/rest/query" {
		t.Fatalf("query routed to %q, want /v2/rest/query", got)
	}
}

func TestExecuteReadOnly_RoutesShowToMgmt(t *testing.T) {
	c, cap := mockClientCapturing(t, []byte("{}"))
	if _, err := c.ExecuteReadOnly(context.Background(), "db", ".show databases", nil); err != nil {
		t.Fatalf("ExecuteReadOnly .show: %v", err)
	}
	if len(cap.requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(cap.requests))
	}
	if got := cap.requests[0].URL.Path; got != "/v1/rest/mgmt" {
		t.Fatalf(".show routed to %q, want /v1/rest/mgmt", got)
	}
}

// A command that would change state is sent, read-only, for the engine to refuse.
func TestExecuteReadOnly_SendsAMutatingCommandToTheEngine(t *testing.T) {
	rt := newReadOnlyTransport(t)
	c := newReadOnlyClient(t, rt, auth.NewStaticTokenProvider("test-token"))
	if _, err := c.ExecuteReadOnly(context.Background(), "db", ".drop table T", nil); err != nil {
		t.Fatalf("ExecuteReadOnly: %v", err)
	}
	if len(rt.requests) != 1 || rt.requests[0].path != "/v1/rest/mgmt" {
		t.Fatalf("sent %d request(s), want one to /v1/rest/mgmt", len(rt.requests))
	}
	assertSentOptions(t, decodeSentBody(t, rt.requests[0]).options(),
		map[string]json.RawMessage{optionRequestReadOnly: json.RawMessage("true")}, nil)
}

// The routing whitespace is unicode.IsSpace, which must stay exactly the Unicode
// White_Space property, and every line break is whitespace. The manifest samples the
// set; this checks every rune.
func TestRoutingSets_MatchUnicodeWhiteSpace(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if got, want := unicode.IsSpace(r), unicode.Is(unicode.White_Space, r); got != want {
			t.Errorf("unicode.IsSpace(%U) = %v, want %v", r, got, want)
		}
		if isLineBreak(r) && !unicode.IsSpace(r) {
			t.Errorf("line break %U is not whitespace", r)
		}
	}
}

// ExecuteReadOnly marks a copy: the caller's properties and maps stay as they were, and
// the caller's other options, parameters and request id are sent.
func TestExecuteReadOnly_KeepsCallerOptions(t *testing.T) {
	for _, csl := range []string{"Logs | take 10", ".show tables"} {
		t.Run(csl, func(t *testing.T) {
			options := RequestOptions{
				"request_read_only": false, "notruncation": true, "ServerTimeout": "00:01:00", "request_readonly": true,
			}
			params := map[string]any{"a": 1, "b": "x"}
			props := &ClientRequestProperties{ClientRequestID: "caller-rid", Options: options, Parameters: params}
			rt := newReadOnlyTransport(t)
			c := newReadOnlyClient(t, rt, auth.NoOp)
			if _, err := c.ExecuteReadOnly(context.Background(), "db", csl, props); err != nil {
				t.Fatalf("ExecuteReadOnly: %v", err)
			}

			if want := (RequestOptions{
				"request_read_only": false, "notruncation": true, "ServerTimeout": "00:01:00", "request_readonly": true,
			}); !reflect.DeepEqual(options, want) || !reflect.DeepEqual(props.Options, want) {
				t.Errorf("caller Options = %v, want %v", options, want)
			}
			if len(params) != 2 || params["a"] != 1 || params["b"] != "x" {
				t.Errorf("caller Parameters = %v, want a=1 and b=x", params)
			}

			if len(rt.requests) != 1 {
				t.Fatalf("sent %d request(s), want exactly 1", len(rt.requests))
			}
			body := decodeSentBody(t, rt.requests[0])
			if body.Properties == nil {
				t.Fatalf("sent body has no properties: %s", rt.requests[0].body)
			}
			assertSentOptions(t, body.Properties.Options, map[string]json.RawMessage{
				"request_read_only": json.RawMessage("true"),
				"notruncation":      json.RawMessage("true"),
				"ServerTimeout":     json.RawMessage(`"00:01:00"`),
				"request_readonly":  json.RawMessage("true"),
			}, nil)
			if got := rawMapString(body.Properties.Parameters); got != `{"a":"1","b":"x"}` {
				t.Errorf("sent Parameters = %s, want {\"a\":\"1\",\"b\":\"x\"}", got)
			}
			if got := rt.requests[0].header.Get("x-client-request-id"); got != "caller-rid" {
				t.Errorf("x-client-request-id = %q, want caller-rid", got)
			}
		})
	}
}

// A non-200 answer keeps its status, code and message.
func TestCallError_PropagatesStatusCodeAndMessage(t *testing.T) {
	he := &wire.HTTPError{StatusCode: 400, Code: "BadRequest", Message: "entity resolution error: name 'X' not found"}
	err := callError(context.Background(), context.Background(), "executeQuery", "", 0, he)
	var qErr *QueryError
	if !errors.As(err, &qErr) {
		t.Fatalf("error = %T, want *QueryError", err)
	}
	if qErr.StatusCode != 400 {
		t.Fatalf("StatusCode = %d, want 400", qErr.StatusCode)
	}
	if qErr.Code != "BadRequest" || qErr.Message != "entity resolution error: name 'X' not found" {
		t.Fatalf("QueryError = %+v, missing code/message", qErr)
	}
}

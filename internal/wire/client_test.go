package wire

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
)

// The engine never answers a non-200 with a JSON envelope: a body that looks like one is text too.
func TestDecodeError_JSONBodyIsText(t *testing.T) {
	const body = `{"error":{"code":"EntityNotFound","message":"bad syntax"}}`
	if d := decodeError(400, []byte(body)); d.Code != "BadRequest" || d.Message != body {
		t.Fatalf("detail = %+v, want the status as code and the body as message", d)
	}
}

func TestDecodeError_TextPlainBodyPreserved(t *testing.T) {
	body := []byte("Bad request: entity resolution error: name 'SomeTable' not found")
	er := decodeError(400, body)
	if er.StatusCode != 400 {
		t.Fatalf("status = %d, want 400", er.StatusCode)
	}
	d := er
	if d.Message != string(body) {
		t.Fatalf("message = %q, want the raw engine body", d.Message)
	}
	if d.Code != "BadRequest" {
		t.Fatalf("code = %q, want BadRequest (derived from status)", d.Code)
	}
}

func TestDecodeError_EmptyBodyFallsBackToStatusText(t *testing.T) {
	er := decodeError(500, nil)
	d := er
	if d.Message != "Internal Server Error" {
		t.Fatalf("message = %q, want status text fallback", d.Message)
	}
	if d.Code != "InternalServerError" {
		t.Fatalf("code = %q, want InternalServerError (derived from status)", d.Code)
	}
}

// An error body is quoted as one line of at most maxErrorChars, then cut with its length.
func TestDecodeError_BodyIsOneBoundedLine(t *testing.T) {
	d := decodeError(502, []byte("<html>\r\n<body>bad\tgateway</body>\n"))
	if want := "<html>  <body>bad gateway</body>"; d.Message != want {
		t.Fatalf("message = %q, want %q", d.Message, want)
	}

	d = decodeError(400, []byte(strings.Repeat("x", 1500)))
	if want := strings.Repeat("x", maxErrorChars) + "… (1500 chars)"; d.Message != want {
		t.Fatalf("message = %q, want %q", d.Message, want)
	}
}

// tripwire is an error body that fails if read past 1 MiB: a literal, so the bound itself is pinned.
type tripwire struct{ n int }

func (b *tripwire) Read(p []byte) (int, error) {
	if b.n > 1<<20 {
		return 0, errors.New("read past the error-body bound")
	}
	for i := range p {
		p[i] = 'x'
	}
	b.n += len(p)
	return len(p), nil
}

func (b *tripwire) Close() error { return nil }

type errorDoer struct{}

func (errorDoer) Do(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{}, Body: &tripwire{}}, nil
}

// A failed query or management call reads at most the error-body bound.
func TestErrorBodyReadIsBounded(t *testing.T) {
	c, err := NewClient("http://x", staticBearer{}, WithClient(errorDoer{}))
	if err != nil {
		t.Fatal(err)
	}

	var he *HTTPError
	if _, err := c.Query(context.Background(), &QueryRequest{Csl: "T"}, Headers{}); !errors.As(err, &he) {
		t.Fatalf("query: err = %v, want the 502 as an *HTTPError", err)
	}
	if _, err := c.Management(context.Background(), &ManagementRequest{Csl: ".show tables"}, Headers{}); !errors.As(err, &he) {
		t.Fatalf("management: err = %v, want the 502 as an *HTTPError", err)
	}
}

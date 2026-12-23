package wire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"

	"go.edelbyte.io/sdk/api/clientdetails"
	"go.edelbyte.io/sdk/api/failure"
)

// HTTPClient is the minimal HTTP doer the client depends on. *http.Client satisfies it.
type HTTPClient interface {
	Do(*http.Request) (*http.Response, error)
}

// TransportError wraps a failure to exchange a request with the server: a failed send, a failed
// or truncated body read, or a body that is not the expected JSON. Err keeps the original.
// StatusCode is the HTTP status when the failed read was of a non-2xx response body, else 0.
// AnswerStatus is the status of a 2xx answer whose body was read but is not the expected JSON, else 0.
type TransportError struct {
	Err          error
	StatusCode   int
	AnswerStatus int
}

func (e *TransportError) Error() string { return e.Err.Error() }

func (e *TransportError) Unwrap() error { return e.Err }

// Client is a thin HTTP client for the Edelbyte query and management endpoints.
type Client struct {
	serverURL string
	sec       SecuritySource
	http      HTTPClient
	details   *clientdetails.ClientDetails
}

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithClient sets the HTTP client used for requests. A nil client is ignored.
func WithClient(hc HTTPClient) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.http = hc
		}
	}
}

// WithClientDetails makes every request carry the app and user headers of cd. Without it a client sends neither.
func WithClientDetails(cd clientdetails.ClientDetails) ClientOption {
	return func(c *Client) { c.details = &cd }
}

// NewClient creates a Client targeting serverURL, authenticating via sec.
func NewClient(serverURL string, sec SecuritySource, opts ...ClientOption) (*Client, error) {
	c := &Client{
		serverURL: strings.TrimRight(serverURL, "/"),
		sec:       sec,
		http:      http.DefaultClient,
	}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// HTTPError is a non-200 answer: its status, the status text as code, and its body as message. RetryAfter is the delay a 429 or 503
// answer asked for in its Retry-After header, nil when it asked for none.
type HTTPError struct {
	StatusCode int
	Code       string
	Message    string
	RetryAfter *time.Duration
}

func (e *HTTPError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message) }

// Query executes a query via POST /v2/rest/query and returns its frames. A non-200 answer
// is an *HTTPError, a failed exchange a *TransportError.
func (c *Client) Query(ctx context.Context, request *QueryRequest, headers Headers) (QueryResponseV2, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}

	resp, err := c.do(ctx, "/v2/rest/query", body,
		headers)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, readErrorBody(resp)
	}

	var frames QueryResponseV2
	return frames, decodeBody(resp, &frames)
}

// QueryStream executes a query via POST /v2/rest/query and, on HTTP 200, returns the response
// for reading the frames as they arrive: the caller owns the body and must Close it. A non-200
// answer is an *HTTPError, its body read and closed.
func (c *Client) QueryStream(ctx context.Context, request *QueryRequest, headers Headers) (*http.Response, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}

	resp, err := c.do(ctx, "/v2/rest/query", body,
		headers)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}

	defer func() { _ = resp.Body.Close() }()
	return nil, readErrorBody(resp)
}

// Management executes a management command via POST /v1/rest/mgmt and returns its tables. A
// non-200 answer is an *HTTPError, a failed exchange a *TransportError.
func (c *Client) Management(ctx context.Context, request *ManagementRequest, headers Headers) (ManagementResponse, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return ManagementResponse{}, fmt.Errorf("encode request: %w", err)
	}

	resp, err := c.do(ctx, "/v1/rest/mgmt", body,
		headers)
	if err != nil {
		return ManagementResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return ManagementResponse{}, readErrorBody(resp)
	}

	var v1 ManagementResponse
	return v1, decodeBody(resp, &v1)
}

// decodeBody reads a 200 body as JSON into v.
func decodeBody(resp *http.Response, v any) error {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return &TransportError{Err: fmt.Errorf("read response: %w", err)}
	}
	if err := json.Unmarshal(body, v); err != nil {
		return &TransportError{Err: fmt.Errorf("decode response: %w", err), AnswerStatus: resp.StatusCode}
	}

	return nil
}

// readErrorBody is a non-200 answer as an *HTTPError, reading at most maxErrorBodyBytes: a
// proxy's error page can be megabytes. A failed read is a *TransportError keeping the status.
func readErrorBody(resp *http.Response) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes+1))
	if err != nil {
		return &TransportError{Err: fmt.Errorf("read response: %w", err), StatusCode: resp.StatusCode}
	}

	he := decodeError(resp.StatusCode, body)
	he.RetryAfter = failure.RetryAfter(resp.StatusCode, resp.Header.Get("Retry-After"), time.Now())
	return he
}

// do builds, authenticates, and sends a POST request with a JSON body.
func (c *Client) do(ctx context.Context, path string, body []byte, headers Headers) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.serverURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// Tracing/identity headers. The request id goes out as x-client-request-id only.
	if v := headers.ClientRequestID; v != "" {
		req.Header.Set("x-client-request-id", v)
	}
	if c.details != nil {
		c.details.Apply(req.Header)
	}

	if c.sec != nil {
		ba, err := c.sec.BearerAuth(ctx)
		if err != nil {
			return nil, fmt.Errorf("security \"BearerAuth\": %w", err)
		}
		if ba.Token != "" {
			scheme := ba.Scheme
			if scheme == "" {
				scheme = defaultAuthScheme
			}
			req.Header.Set("Authorization", scheme+" "+ba.Token)
		}
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, &TransportError{Err: fmt.Errorf("do request: %w", err)}
	}
	return resp, nil
}

// maxErrorBodyBytes bounds how much of an error body is read: a proxy's error page can be
// megabytes.
const maxErrorBodyBytes = 1 << 20

// maxErrorChars is the longest error text quoted in an error, which callers may log or render.
const maxErrorChars = 1024

// decodeError is a non-200 answer as an *HTTPError: the body is the message, as text, and the code comes from the
// status. An empty message is the status text.
func decodeError(status int, body []byte) *HTTPError {
	he := &HTTPError{StatusCode: status, Code: strings.ReplaceAll(http.StatusText(status), " ", ""),
		Message: errorExcerpt(string(body))}
	if he.Message == "" {
		he.Message = http.StatusText(status)
	}
	return he
}

// errorExcerpt is an error body as one bounded line, the same in every SDK: control characters
// become spaces (a proxy's "<html>\n<body>" reads "<html> <body>") and past maxErrorChars the
// text is cut and its length given.
func errorExcerpt(body string) string {
	flat := []rune(strings.Trim(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, body), " "))
	if len(flat) <= maxErrorChars {
		return string(flat)
	}

	return fmt.Sprintf("%s… (%d chars)", string(flat[:maxErrorChars]), len(flat))
}

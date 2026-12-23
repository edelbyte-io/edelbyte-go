package queryclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/api/clientdetails"
	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/api/retry"
	"go.edelbyte.io/sdk/api/trustedendpoints"
	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/internal/lifecycle"
	"go.edelbyte.io/sdk/internal/retrier"
	"go.edelbyte.io/sdk/internal/transport"
	"go.edelbyte.io/sdk/internal/wire"
)

const (
	// defaultQueryTimeout bounds a whole buffered query, send to last body byte. The transport
	// has no read timeout, so a silent query lives until this deadline.
	defaultQueryTimeout = 270 * time.Second
	// defaultManagementTimeout bounds a whole management command, the same way.
	defaultManagementTimeout = 630 * time.Second
)

// ClientDetails carries the app and user telemetry identifiers; see clientdetails.ClientDetails.
type ClientDetails = clientdetails.ClientDetails

// QueryClient executes queries and management commands against an Edelbyte cluster.
// New returns its implementation, *V2QueryClient.
//
// Methods may be added in a minor release. A type of your own that implements it, a test fake
// for example, should embed the interface so that it keeps compiling.
//
// Every call names the database it runs against, and the client has no default: a blank database is refused before
// the token and any request. The database is never checked for existence: a cluster-level command runs against one that does not exist yet, such as
// ExecuteMgmt(ctx, "X", ".create database X", nil).
type QueryClient interface {
	ExecuteQuery(ctx context.Context, database, kqlQuery string, properties *ClientRequestProperties) (*QueryResult, error)
	// ExecuteQueryStreaming runs a query and returns its rows as they arrive, without buffering
	// the whole result.
	ExecuteQueryStreaming(ctx context.Context, database, kqlQuery string, properties *ClientRequestProperties) (*StreamingQueryResult, error)
	ExecuteMgmt(ctx context.Context, database, command string, properties *ClientRequestProperties) (*QueryResult, error)
	// ExecuteReadOnly runs a statement read-only: routed by IsManagementCommand, sent
	// unchanged and marked read-only, so the engine refuses anything that would change state.
	ExecuteReadOnly(ctx context.Context, database, csl string, properties *ClientRequestProperties) (*QueryResult, error)
	// Close refuses new calls, cancels those in flight (ErrClosed) and releases the idle
	// connections of an SDK-built transport; a WithHTTPClient client is untouched. Idempotent;
	// safe from several goroutines.
	Close() error
}

var _ QueryClient = (*V2QueryClient)(nil)

// ErrClosed is the cause of a call made on, or cancelled by, a closed client, and of a streaming
// row read on, or cut by, a closed StreamingQueryResult (*QueryError).
var ErrClosed = lifecycle.ErrClosed

// Error is implemented by every failed call of the query and ingest clients; see failure.Error.
type Error = failure.Error

// Origin is where a failure came from; see failure.Origin.
type Origin = failure.Origin

// The origins of a failure.
const (
	OriginService   = failure.Service
	OriginTransport = failure.Transport
	OriginClient    = failure.Client
)

// RetryPolicy is how many times a failed call is sent and how long the client waits in between; see retry.Policy.
type RetryPolicy = retry.Policy

// NoRetry sends every call once; see retry.NoRetry.
func NoRetry() RetryPolicy { return retry.NoRetry() }

// ExponentialBackoff doubles the wait before each retry; see retry.ExponentialBackoff.
func ExponentialBackoff(maxAttempts int, firstDelay, maxDelay time.Duration) RetryPolicy {
	return retry.ExponentialBackoff(maxAttempts, firstDelay, maxDelay)
}

// closedRefusal is a call refused because the client is closed: nothing was sent.
func closedRefusal(op string) error {
	return &QueryError{Message: op + ": client is closed", Cause: ErrClosed, origin: failure.Client}
}

// closedDuringCall is a call cut by Close: status is that of the answer if its status line had arrived.
func closedDuringCall(op, id string, status int) error {
	return &QueryError{Message: op + ": client is closed", StatusCode: status, RequestID: id, Cause: ErrClosed,
		origin: failure.Transport}
}

// V2QueryClient is the v2 frame-based implementation of QueryClient.
type V2QueryClient struct {
	// rest builds, sends and decodes the requests; it is built over http.
	rest *wire.Client
	// http is the caller's client (WithHTTPClient) or the SDK's own; the one client rest sends through, kept for Close.
	http *http.Client
	// life refuses calls after Close and cancels those in flight; it releases http's idle connections only if the SDK built it.
	life     *lifecycle.State
	endpoint string
	provider auth.TokenProvider
	// queryTimeout and managementTimeout are zero when off: a supplied http client, or the caller's choice.
	queryTimeout      time.Duration
	managementTimeout time.Duration
	retrier           *retrier.Retrier
	// log is nil when the caller set no logger; logger() then returns slog.Default().
	log *slog.Logger
}

// ClientOption configures a V2QueryClient.
type ClientOption func(*clientConfig)

type clientConfig struct {
	provider          auth.TokenProvider
	http              *http.Client
	clientDetails     ClientDetails
	trustAll          bool
	queryTimeout      time.Duration
	managementTimeout time.Duration
	retry             RetryPolicy
	log               *slog.Logger
}

// WithTokenProvider sets the TokenProvider used for every request.
// Defaults to auth.NoOp when omitted; a nil p means auth.NoOp too.
func WithTokenProvider(p auth.TokenProvider) ClientOption {
	if p == nil {
		p = auth.NoOp
	}
	return func(c *clientConfig) { c.provider = p }
}

// WithToken is a convenience wrapper for WithTokenProvider(auth.NewStaticTokenProvider(token)).
func WithToken(token string) ClientOption {
	return WithTokenProvider(auth.NewStaticTokenProvider(token))
}

// WithHTTPClient replaces the default http.Client.
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *clientConfig) { c.http = hc }
}

// WithQueryTimeout sets the deadline of a buffered ExecuteQuery, from send to last body byte.
// Defaults to 270 s; zero turns it off, a negative value is ignored. A client passed with WithHTTPClient gets no
// deadline from the SDK, so this option has no effect on it. Streaming has no deadline.
func WithQueryTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) {
		if d >= 0 {
			c.queryTimeout = d
		}
	}
}

// WithManagementTimeout sets the deadline of ExecuteMgmt, from send to last body byte.
// Defaults to 630 s; zero turns it off, a negative value is ignored. A client passed with WithHTTPClient gets no
// deadline from the SDK, so this option has no effect on it.
func WithManagementTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) {
		if d >= 0 {
			c.managementTimeout = d
		}
	}
}

// WithRetryPolicy sets how a failed call is sent again. Defaults to ExponentialBackoff(4, 1 s, 30 s); NoRetry() turns it
// off. The call's timeout bounds the attempts and the waits together. A query, ExecuteReadOnly and a streaming
// query's send are sent again on any failure that is not permanent, ExecuteMgmt only on a 429. The Timeout of a
// WithHTTPClient client bounds each attempt, not the call: only ctx does.
func WithRetryPolicy(p RetryPolicy) ClientOption {
	return func(c *clientConfig) { c.retry = p }
}

// WithClientDetails sets the telemetry identifiers (app, user) sent on every request.
// Both are optional: an unset app or user is not sent.
func WithClientDetails(cd ClientDetails) ClientOption {
	return func(c *clientConfig) { c.clientDetails = cd }
}

// WithTrustAll disables the trusted-endpoint check for this client. By default
// New rejects a cluster endpoint whose host is
// neither loopback nor a trusted Edelbyte/registered host, before any token is
// acquired; pass WithTrustAll(true) for local/dev against an untrusted host.
// Prefer registering the host via trustedendpoints.Default.AddTrustedHosts over
// disabling the check.
func WithTrustAll(trustAll bool) ClientOption {
	return func(c *clientConfig) { c.trustAll = trustAll }
}

// WithLogger sets the logger this client writes to. Defaults to slog.Default(), looked up at
// each log call, so an application can route the SDK's logs per client without replacing the
// process-wide default.
func WithLogger(l *slog.Logger) ClientOption {
	return func(c *clientConfig) { c.log = l }
}

// logger returns the client's logger, or slog.Default() when none was set.
func (c *V2QueryClient) logger() *slog.Logger {
	if c.log != nil {
		return c.log
	}
	return slog.Default()
}

// New creates a V2QueryClient targeting the given cluster endpoint.
func New(endpoint string, opts ...ClientOption) (*V2QueryClient, error) {
	cfg := &clientConfig{
		provider:          auth.NoOp,
		queryTimeout:      defaultQueryTimeout,
		managementTimeout: defaultManagementTimeout,
	}
	for _, o := range opts {
		o(cfg)
	}
	if err := cfg.retry.Err(); err != nil {
		return nil, err
	}
	// A supplied client is used as is: no SDK deadline, and Close leaves it alone.
	owned := cfg.http == nil
	if !owned {
		cfg.queryTimeout, cfg.managementTimeout = 0, 0
	} else {
		cfg.http = &http.Client{Transport: transport.Query(), CheckRedirect: transport.NoRedirect}
	}

	// Fail closed before any token is acquired: reject a cluster endpoint that embeds credentials,
	// even under WithTrustAll, or whose host is not trusted. WithTrustAll (or the process-wide
	// trustedendpoints.Default.SetTrustAll) disables the host check for local/dev.
	if err := wire.CheckEndpoint(endpoint); err != nil {
		return nil, err
	}
	if !cfg.trustAll {
		if err := trustedendpoints.Default.Validate(endpoint); err != nil {
			return nil, err
		}
	}

	restClient, err := wire.NewClient(endpoint, newSecuritySource(cfg.provider), wire.WithClient(cfg.http), wire.WithClientDetails(cfg.clientDetails))
	if err != nil {
		return nil, fmt.Errorf("edelbyte: create client: %w", err)
	}

	return &V2QueryClient{
		rest:              restClient,
		http:              cfg.http,
		life:              lifecycle.New(owned),
		endpoint:          endpoint,
		provider:          cfg.provider,
		queryTimeout:      cfg.queryTimeout,
		managementTimeout: cfg.managementTimeout,
		retrier:           retrier.New(cfg.retry),
		log:               cfg.log,
	}, nil
}

// callOptions is one call, resolved: the database, the request id and dialect, and the wire properties.
type callOptions struct {
	clientRequestID string
	dialect         string
	database        string
	properties      *wire.RequestProperties
}

// ClientRequestProperties gathers the per-call settings in one value, as the Java and C# SDKs' ClientRequestProperties
// do; every query, management, read-only and streaming call takes one as its last argument, and nil sets nothing. The
// database is not a field: it is the argument after ctx.
//
// The call reads the value when it starts and never writes to it or to its maps, so one value can serve many calls
// as long as nothing changes it meanwhile.
type ClientRequestProperties struct {
	// ClientRequestID is sent as x-client-request-id, to correlate the call with your own traces. Surrounding whitespace
	// is trimmed and a blank value means the SDK generates EBGO.<op>;<uuid>. An id with a character outside printable
	// ASCII, or longer than 1024 characters, fails the call before the token and any request. The id also authorizes the
	// engine's cancel and status commands: do not choose a predictable one.
	ClientRequestID string
	// Dialect selects a non-default query-language dialect (e.g. "Pgsql" for the engine's SQL translator), sent as a
	// top-level `dialect` body field on a query. Empty means the engine default (KQL). A management call never sends it:
	// the gateway rejects a non-KQL dialect there.
	Dialect string
	// Parameters are the named query parameters of `declare query_parameters(...)`, each sent as KQL literal text that
	// the engine reads as the type the query declares:
	//   - string: as given; text that starts as a quoted literal (", ', a backtick, ~, @, or H or h then one of those) is sent
	//     as a double-quoted, backslash-escaped literal instead, so it arrives exactly as given
	//   - integer types: the decimal digits
	//   - float32 and float64: a decimal with a fractional part (3.0) from 0.001 up to but not including 10,000,000;
	//     outside it Go's shortest form, a plain decimal or e notation (1e+10); real(nan), real(+inf) and real(-inf) for
	//     NaN and the infinities
	//   - bool: true or false
	//   - time.Time: datetime(...) in UTC; time.Duration: timespan(...); uuid.UUID: guid(...)
	//
	// A nil value leaves the parameter out. Any other type (a map, a slice, a struct, a pointer) fails the call with a
	// *QueryError naming the parameter, before anything is sent: write the literal yourself with SetParameterLiteral.
	Parameters map[string]any
	// Options are the request options, sent as properties.Options exactly as set: the SDK checks no name or value and the
	// engine decides; it drops an unknown name or a bad value without an error. ExecuteReadOnly sends
	// request_read_only = true over any value set here.
	Options RequestOptions
}

// SetOption sets the request option name to value, replacing an earlier value of that name, and returns p. The
// setters need a non-nil receiver: start from &ClientRequestProperties{}.
func (p *ClientRequestProperties) SetOption(name string, value any) *ClientRequestProperties {
	if p.Options == nil {
		p.Options = make(RequestOptions)
	}
	p.Options[name] = value

	return p
}

// SetParameter sets the query parameter name, replacing an earlier value of that name, and returns p. See Parameters
// for the types; a nil value leaves the parameter out.
func (p *ClientRequestProperties) SetParameter(name string, value any) *ClientRequestProperties {
	if p.Parameters == nil {
		p.Parameters = make(map[string]any)
	}
	p.Parameters[name] = value

	return p
}

// SetParameterLiteral sets the query parameter name to KQL literal text you wrote, sent as given, for example
// `dynamic(['a','b'])` or a typed null such as `long(null)`. The engine reads it as the type the query declares and
// rejects text that is not a valid literal. It returns p.
func (p *ClientRequestProperties) SetParameterLiteral(name, kqlText string) *ClientRequestProperties {
	return p.SetParameter(name, kqlLiteral(kqlText))
}

// QueryResult wraps a query response.
// Use PrimaryResults()/PrimaryResult() for typed, kind-aware access. Tables exposes the raw
// tables for callers that need low-level access.
type QueryResult struct {
	Tables []ResultTable
}

// ExecuteQuery runs a KQL query against database and returns the result. properties may be nil.
func (c *V2QueryClient) ExecuteQuery(ctx context.Context, database, kqlQuery string, properties *ClientRequestProperties) (*QueryResult, error) {
	return c.executeQuery(ctx, database, kqlQuery, properties, readWrite)
}

func (c *V2QueryClient) executeQuery(ctx context.Context, database, kqlQuery string, properties *ClientRequestProperties, mode accessMode) (*QueryResult, error) {
	co, err := c.resolveCall(database, properties, "query", mode)
	if err != nil {
		return nil, err
	}

	req := &wire.QueryRequest{
		Csl:        kqlQuery,
		Db:         co.database,
		Dialect:    co.dialect,
		Properties: co.properties,
	}
	params := wire.Headers{
		ClientRequestID: co.clientRequestID,
	}

	dctx, cancel, err := c.callContext(ctx, "executeQuery", co.clientRequestID, c.queryTimeout)
	if err != nil {
		return nil, err
	}
	defer cancel()

	frames, err := send(dctx, c, retrier.ReadOnly, co.clientRequestID, func(actx context.Context) (wire.QueryResponseV2, error) {
		frames, err := c.rest.Query(actx, req, params)
		if err != nil {
			return nil, c.dropRejected(callError(ctx, dctx, "executeQuery", co.clientRequestID, c.queryTimeout, err))
		}

		// Check the completion frame before handing back any table: a committed
		// HTTP 200 that flags HasErrors is a failure, not an empty-or-partial success.
		if err := assertNoV2QueryError(frames, co.clientRequestID); err != nil {
			return nil, err
		}
		return frames, nil
	})
	if err != nil {
		return nil, err
	}
	return &QueryResult{Tables: tablesFromV2Frames(frames)}, nil
}

// tablesFromV2Frames extracts DataTable frames from a v2 response.
func tablesFromV2Frames(frames wire.QueryResponseV2) []ResultTable {
	var tables []ResultTable
	for _, f := range frames {
		if f.FrameType != wire.FrameTypeDataTable {
			continue
		}
		cols := make([]ResultColumn, len(f.Columns))
		for i, c := range f.Columns {
			cols[i] = ResultColumn{
				ColumnName: c.ColumnName,
				ColumnType: c.ColumnType,
			}
		}
		var name string
		if f.TableName != nil {
			name = *f.TableName
		}
		var kind TableKind
		if f.TableKind != nil {
			kind = TableKind(*f.TableKind)
		}
		tables = append(tables, ResultTable{
			TableName: name,
			TableKind: kind,
			TableID:   f.TableID,
			Columns:   cols,
			Rows:      f.Rows,
		})
	}
	return tables
}

// ExecuteMgmt runs a management command (dot command) and returns results as a QueryResult. properties may be nil; its
// Dialect is not sent.
func (c *V2QueryClient) ExecuteMgmt(ctx context.Context, database, command string, properties *ClientRequestProperties) (*QueryResult, error) {
	return c.executeMgmt(ctx, database, command, properties, readWrite)
}

func (c *V2QueryClient) executeMgmt(ctx context.Context, database, command string, properties *ClientRequestProperties, mode accessMode) (*QueryResult, error) {
	co, err := c.resolveCall(database, properties, "mgmt", mode)
	if err != nil {
		return nil, err
	}

	req := &wire.ManagementRequest{
		Csl:        command,
		Db:         co.database,
		Properties: co.properties,
	}
	params := wire.Headers{
		ClientRequestID: co.clientRequestID,
	}

	dctx, cancel, err := c.callContext(ctx, "executeMgmt", co.clientRequestID, c.managementTimeout)
	if err != nil {
		return nil, err
	}
	defer cancel()

	kind := retrier.StateChanging
	if mode == readOnly {
		kind = retrier.ReadOnly
	}
	// Only the send: an error inside a management answer is never sent again.
	answer, err := send(dctx, c, kind, co.clientRequestID, func(actx context.Context) (wire.ManagementResponse, error) {
		answer, err := c.rest.Management(actx, req, params)
		if err != nil {
			return answer, c.dropRejected(callError(ctx, dctx, "executeMgmt", co.clientRequestID, c.managementTimeout, err))
		}
		return answer, nil
	})
	if err != nil {
		return nil, err
	}

	tables := tablesFromWire(answer.Tables)
	// A management command commits HTTP 200 and then runs lazily; on
	// failure the engine reports it in-band as a @QueryStatus Severity-error row
	// inside the committed body, not as an HTTP error. Surface it as a QueryError
	// rather than an empty-but-successful result.
	//
	// This runs BEFORE TOC enrichment: the guard selects the status
	// table by name, and enrichment overwrites TableName from the TOC's PrettyName,
	// so enriching first lets a crafted response rename @QueryStatus out from under
	// the guard and swallow an in-band error.
	if err := assertNoV1ManagementError(tables, co.clientRequestID); err != nil {
		return nil, err
	}
	// A mgmt response can carry a v1 TableOfContents (it does
	// whenever a named secondary result set is present). Apply it before anything
	// else reads a table name or kind, so a named result set like `Failures` is
	// reachable by name and the TOC/@ExtendedProperties never surface as results.
	enrichV1TablesFromTOC(tables)
	result := &QueryResult{Tables: tables}
	// `.ingest into table` does not report failure through the
	// error channel, so the guard above cannot see it. A command that committed no
	// tablet at all raises here instead; a partial failure returns normally.
	if err := assertNoIngestCommandFailure(result); err != nil {
		return nil, withRequestID(err, co.clientRequestID)
	}
	return result, nil
}

// IsManagementCommand reports whether csl goes to the management endpoint: its first
// line that is neither blank nor a // comment starts with a dot, after leading
// whitespace. ExecuteReadOnly routes by it.
//
//	IsManagementCommand("  // list them\n.show tables") // true
//	IsManagementCommand("T | take 1")                   // false
//
// Whitespace is unicode.IsSpace, exactly the Unicode White_Space property. Block
// comments are not stripped.
func IsManagementCommand(csl string) bool {
	for _, line := range strings.FieldsFunc(csl, isLineBreak) {
		line = strings.TrimLeftFunc(line, unicode.IsSpace)
		if line != "" && !strings.HasPrefix(line, "//") {
			return strings.HasPrefix(line, ".")
		}
	}
	return false
}

// isLineBreak reports whether r ends a line: LF, CR, VT, FF, U+0085, U+2028 or U+2029,
// as in every Edelbyte SDK. The standard library has no such set.
func isLineBreak(r rune) bool {
	switch r {
	case '\n', '\r', '\v', '\f', 0x85, 0x2028, 0x2029:
		return true
	}
	return false
}

// ExecuteReadOnly runs csl read-only for consumers of user-authored KQL (dashboards,
// observability tools). It routes csl by IsManagementCommand, to a management command or
// a query, sends it unchanged, and marks the request with
// properties.Options.request_read_only = true whatever properties say; every other option and
// parameter in properties is sent as given. properties may be nil. The SDK refuses nothing itself: the engine runs
// reads and read-only commands, refuses a command that would change state (a
// *QueryError, "request is read-only") and refuses a request that holds more than one
// command (a *QueryError with StatusCode 400). Callers that need to change state use
// ExecuteMgmt.
func (c *V2QueryClient) ExecuteReadOnly(ctx context.Context, database, csl string, properties *ClientRequestProperties) (*QueryResult, error) {
	if IsManagementCommand(csl) {
		return c.executeMgmt(ctx, database, csl, properties, readOnly)
	}
	return c.executeQuery(ctx, database, csl, properties, readOnly)
}

// accessMode says whether a call is marked read-only.
type accessMode int

const (
	readWrite accessMode = iota
	readOnly
)

// optionRequestReadOnly is the read-only switch the engine enforces.
const optionRequestReadOnly = "request_read_only"

// wire assembles the outgoing properties of a call from p, which may be nil: its options, request_read_only = true
// for a read-only call, and its parameters as KQL literal text. Every other option is sent as given and none is checked.
// It is the one place caller options and parameters become wire properties, for ExecuteQuery, ExecuteMgmt and
// ExecuteQueryStreaming alike. The caller's maps are never written to. It returns nil when there is nothing to send,
// and an error for a parameter value of a type with no KQL literal.
func (p *ClientRequestProperties) wire(mode accessMode) (*wire.RequestProperties, error) {
	var rp wire.RequestProperties
	if p != nil && len(p.Options) > 0 {
		rp.Options = wire.RequestOptions(maps.Clone(p.Options))
	}
	if mode == readOnly {
		if rp.Options == nil {
			rp.Options = make(wire.RequestOptions, 1)
		}
		rp.Options[optionRequestReadOnly] = true
	}

	if p != nil && len(p.Parameters) > 0 {
		params := make(wire.RequestPropertiesParameters, len(p.Parameters))
		for name, value := range p.Parameters {
			literal, send, err := parameterLiteral(name, value)
			if err != nil {
				return nil, err
			}
			if !send {
				continue
			}
			raw, _ := json.Marshal(literal) // a string always marshals
			params[name] = json.RawMessage(raw)
		}
		if len(params) > 0 {
			rp.Parameters = params
		}
	}

	if len(rp.Options) == 0 && len(rp.Parameters) == 0 {
		return nil, nil
	}
	return &rp, nil
}

// Close refuses new calls, cancels those in flight and releases the idle connections of an
// SDK-built transport; a WithHTTPClient client is untouched. Idempotent; safe from several
// goroutines; always nil.
func (c *V2QueryClient) Close() error {
	c.life.Close(c.http.CloseIdleConnections)

	return nil
}

// resolveCall resolves one call: the trimmed database (a blank one refuses the call), the request id (the caller's, or
// generated) and dialect, and the wire properties.
func (c *V2QueryClient) resolveCall(database string, p *ClientRequestProperties, op string, mode accessMode) (callOptions, error) {
	var co callOptions
	if p != nil {
		co.clientRequestID, co.dialect = p.ClientRequestID, p.Dialect
	}
	// Every request names a database: a blank one refuses the call.
	co.database = strings.TrimSpace(database)
	if co.database == "" {
		return co, &QueryError{Message: op + ": " + noDatabaseMessage, origin: failure.Client}
	}
	// A blank id (empty or whitespace-only, tabs and newlines included) is no override: fall back to the generated id
	// rather than sending an unusable header, so no request goes out uncorrelatable. Surrounding whitespace (an id read
	// from a file ends in a newline) is trimmed first, so it never reaches the wire.
	co.clientRequestID = strings.TrimSpace(co.clientRequestID)
	if co.clientRequestID == "" {
		co.clientRequestID = newRequestID(op)
	} else if err := checkRequestID(co.clientRequestID); err != nil {
		// The gateway reads the id only if it is visible ASCII and cuts it at 1024 bytes, so what is left after the trim
		// is refused before the token and any request, with no request id on the error. The value is never echoed.
		return co, err
	}

	var err error
	co.properties, err = p.wire(mode)
	return co, err
}

// noDatabaseMessage follows the operation in the refusal of a call whose database is blank.
const noDatabaseMessage = "no database: every call names one"

// Limits of a request id on the wire: printable ASCII (U+0020 to U+007E) and at most this many characters.
const maxRequestIDLen = 1024

// checkRequestID refuses a caller-supplied request id outside printable ASCII or longer than maxRequestIDLen.
func checkRequestID(id string) error {
	if len(id) > maxRequestIDLen {
		return &QueryError{Message: fmt.Sprintf("request rejected: the client request id is longer than %d characters", maxRequestIDLen), origin: failure.Client}
	}
	for _, r := range id {
		if r < 0x20 || r > 0x7e {
			return &QueryError{Message: fmt.Sprintf("request rejected: the client request id contains a character outside printable ASCII (U+%04X)", r), origin: failure.Client}
		}
	}
	return nil
}

// newRequestID returns a client-request-id in the shared cross-SDK format
// EB<lang>.<op>;<uuid>. The Go language token is "GO"; op is one
// of "query", "mgmt", "ingest".
func newRequestID(op string) string {
	return fmt.Sprintf("EBGO.%s;%s", op, uuid.New())
}

// QueryError is returned when the server responds with a non-2xx status, or when a query or
// management command reports an in-band failure inside a committed 200 response, in which case
// StatusCode is 200. RequestID carries the client-request-id of the failing call for correlation,
// when known.
//
// A transport failure (connect, reset, TLS, a deadline, a body cut) is a *QueryError with the
// original error in Cause, reachable with errors.Is and errors.As, and StatusCode 0 unless the
// status line had arrived (a stream cut after its 200). StatusCode 0 always means no answer.
//
// It is an Error: Permanent, Origin, ErrorCode, HTTPStatus and ClientRequestID classify it. A QueryError you build
// yourself, in a test double, is classified by its fields: a StatusCode makes it the service's, none the transport's.
// ErrorCode is the engine's own code, set for an in-band error that carries one. Code is for display: the
// status text of a non-2xx answer, the code sent with Message for an error inside the 200 of a buffered query, else empty.
type QueryError struct {
	StatusCode int
	Code       string
	Message    string
	RequestID  string
	Cause      error

	// origin is empty unless the raise site knows it: a status then means Service, none Transport.
	origin failure.Origin
	// verdict is the engine's own word on permanence, when it gave one.
	verdict   *bool
	errorCode string
	// retryAfter is the delay a 429 or 503 answer asked for, nil when it asked for none.
	retryAfter *time.Duration
}

var _ Error = (*QueryError)(nil)

// Permanent reports whether sending the same request again cannot succeed; see failure.Error.
func (e *QueryError) Permanent() bool {
	return failure.Permanent(e.verdict, e.Origin(), e.StatusCode, e.Cause)
}

// Origin says where the failure came from; see failure.Error.
func (e *QueryError) Origin() Origin { return failure.OriginOf(e.origin, e.StatusCode) }

// ErrorCode is the engine's error code, or "" when it sent none.
func (e *QueryError) ErrorCode() string { return e.errorCode }

// HTTPStatus is the status of the answer that carried the failure, or 0 when none did.
func (e *QueryError) HTTPStatus() int { return e.StatusCode }

// ClientRequestID is the request id of the failed call, or "" when nothing was sent.
func (e *QueryError) ClientRequestID() string { return e.RequestID }

// RetryAfter is the delay the server asked for in Retry-After on a 429 or 503 answer; false when it asked for none.
// A retry waits at least this long.
func (e *QueryError) RetryAfter() (time.Duration, bool) {
	if e.retryAfter == nil {
		return 0, false
	}
	return *e.retryAfter, true
}

func (e *QueryError) Unwrap() error { return e.Cause }

func (e *QueryError) Error() string {
	s := "edelbyte: " + e.Message
	// A code or a status is only shown when there is one: a transport failure has neither.
	var parts []string
	if e.Code != "" {
		parts = append(parts, "code="+e.Code)
	}
	if failure.ShowStatus(e.StatusCode) {
		parts = append(parts, fmt.Sprintf("status=%d", e.StatusCode))
	}
	if len(parts) > 0 {
		s += " (" + strings.Join(parts, ", ") + ")"
	}
	if e.Cause != nil {
		s += fmt.Sprintf(": %v", e.Cause)
	}
	if e.RequestID != "" {
		s += " (request_id=" + e.RequestID + ")"
	}
	return s
}

// withDeadline derives a context that ends after d, or returns ctx itself when d is off.
func withDeadline(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

// callContext fetches the token before the deadline starts, so a slow provider does not eat
// the budget, and hands it to the security source through the returned context.
func (c *V2QueryClient) callContext(ctx context.Context, op, id string, d time.Duration) (context.Context, context.CancelFunc, error) {
	rctx, release, err := c.life.Begin(ctx)
	if err != nil {
		return nil, nil, closedRefusal(op) // refused before any request: no request id
	}
	tok, err := c.provider.GetToken(rctx, auth.TokenRequest{})
	if err != nil {
		release()
		if lifecycle.Closed(rctx) && ctx.Err() == nil {
			return nil, nil, closedDuringCall(op, id, 0) // cut by Close while the token was fetched
		}
		return nil, nil, fmt.Errorf("edelbyte: get token: %w", err)
	}
	dctx, cancel := withDeadline(context.WithValue(rctx, fetchedTokenKey{}, tok), d)
	return dctx, func() {
		cancel()
		release()
	}, nil
}

// send runs the attempts of a call under dctx. The first uses the token callContext fetched; a later one fetches its
// own, as a long wait may outlive that token.
func send[T any](dctx context.Context, c *V2QueryClient, kind retrier.Kind, id string,
	attempt func(actx context.Context) (T, error)) (T, error) {
	return retrier.Do(dctx, c.retrier, kind, id, c.logger(), func(n int) (T, error) {
		if n == 1 {
			return attempt(dctx)
		}
		return attempt(context.WithValue(dctx, fetchedTokenKey{}, nil))
	})
}

// callError types a failure of an api call. The SDK's deadline is told apart from the caller's own
// cancellation or deadline by the parent context: if that is still live, the SDK's fired. The
// caller's cancellation keeps its context error, never a deadline error. op is e.g. "executeQuery";
// id is the call's client-request-id, so a caller can check on the server whether a command ran.
func callError(parent, dctx context.Context, op, id string, d time.Duration, err error) error {
	var he *wire.HTTPError
	if errors.As(err, &he) {
		return &QueryError{StatusCode: he.StatusCode, Code: he.Code, Message: he.Message, RequestID: id, retryAfter: he.RetryAfter}
	}
	if parent.Err() != nil {
		return fmt.Errorf("edelbyte: %s: %w", op, err)
	}
	var te *wire.TransportError
	isTransport := errors.As(err, &te)
	// An answer whose status line arrived keeps the status as its verdict, closed client or not: a cut
	// error body loses only the message, and an undecodable 2xx body is the server's.
	if isTransport && te.StatusCode != 0 {
		return &QueryError{StatusCode: te.StatusCode, Message: fmt.Sprintf("%s: HTTP %d, error body unreadable", op, te.StatusCode), RequestID: id, Cause: err}
	}
	if isTransport && te.AnswerStatus != 0 {
		return &QueryError{StatusCode: te.AnswerStatus, Message: op + ": transport failure", RequestID: id, Cause: err}
	}
	if lifecycle.Closed(dctx) {
		return closedDuringCall(op, id, 0)
	}
	if dctx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
		return &QueryError{Message: fmt.Sprintf("%s: deadline exceeded after %s (client deadline)", op, d), RequestID: id, Cause: err}
	}
	if !isTransport {
		return fmt.Errorf("edelbyte: %s: %w", op, err)
	}
	return &QueryError{Message: op + ": transport failure", RequestID: id, Cause: err}
}

// dropRejected drops the cached token when the cluster answered 401, so the next call fetches a
// new one. The call is not retried.
func (c *V2QueryClient) dropRejected(err error) error {
	var qe *QueryError
	if !errors.As(err, &qe) || qe.StatusCode != http.StatusUnauthorized {
		return err
	}
	if m, ok := c.provider.(auth.TokenManager); ok {
		m.Invalidate(auth.TokenRequest{})
	}
	return err
}

// ResultShapeError is returned by the strict single-result accessors
// (SingleResult/SingleRow/Scalar) when the result does not have the expected shape.
// It is deliberately distinct from QueryError (a transport/server
// failure) so callers can tell a client-side shape mismatch from a server error.
type ResultShapeError struct {
	Message string
}

func (e *ResultShapeError) Error() string {
	return "edelbyte: " + e.Message
}

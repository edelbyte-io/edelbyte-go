package ingestclient

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/api/clientdetails"
	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/api/retry"
	"go.edelbyte.io/sdk/api/trustedendpoints"
	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/internal/lifecycle"
	"go.edelbyte.io/sdk/internal/retrier"
	"go.edelbyte.io/sdk/internal/transport"
	"go.edelbyte.io/sdk/internal/wire"
)

// clientRequestIDPrefix is the shared cross-SDK request-id prefix for the Go ingest path:
// EB<lang>.<op> = EBGO.ingest. A fresh UUID per request is appended, never the source id.
const clientRequestIDPrefix = "EBGO.ingest"

// ClientDetails carries the app and user telemetry identifiers; see clientdetails.ClientDetails.
type ClientDetails = clientdetails.ClientDetails

// RetryPolicy is how many times a failed call is sent and how long the client waits in between; see retry.Policy.
type RetryPolicy = retry.Policy

// NoRetry sends every call once; see retry.NoRetry.
func NoRetry() RetryPolicy { return retry.NoRetry() }

// ExponentialBackoff doubles the wait before each retry; see retry.ExponentialBackoff.
func ExponentialBackoff(maxAttempts int, firstDelay, maxDelay time.Duration) RetryPolicy {
	return retry.ExponentialBackoff(maxAttempts, firstDelay, maxDelay)
}

// defaultIngestTimeout bounds a whole ingest request, send to last body byte. The transport has
// no read timeout, so a silent server lives until this deadline.
const defaultIngestTimeout = 120 * time.Second

// DirectIngestClient streams data into an Edelbyte cluster.
type DirectIngestClient struct {
	// http is the caller's client (WithHTTPClient) or the SDK's own; it sends the ingest POST and is the client mgmt sends through.
	http *http.Client
	// life refuses calls after Close and cancels those in flight; it releases http's idle connections only if the SDK built it.
	life     *lifecycle.State
	provider auth.TokenProvider
	endpoint string
	// timeout is zero when off: a supplied http client, or the caller's choice.
	timeout       time.Duration
	clientDetails ClientDetails
	retrier       *retrier.Retrier
	// log is nil when the caller set no logger; logger() then returns slog.Default().
	log *slog.Logger
	// mgmt builds, sends and decodes the status lookups through the management endpoint, over http.
	mgmt *wire.Client
}

// ClientOption configures a DirectIngestClient.
type ClientOption func(*clientConfig)

type clientConfig struct {
	provider auth.TokenProvider
	http     *http.Client
	trustAll bool
	timeout  time.Duration

	clientDetails ClientDetails
	retry         RetryPolicy
	log           *slog.Logger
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

// WithClientDetails sets the telemetry identifiers (app, user) sent on every request.
// Both are optional: an unset app or user is not sent.
func WithClientDetails(cd ClientDetails) ClientOption {
	return func(c *clientConfig) { c.clientDetails = cd }
}

// WithHTTPClient replaces the default http.Client.
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *clientConfig) { c.http = hc }
}

// WithIngestTimeout sets the deadline of an ingest call, from send to last body byte.
// It covers the upload.
// Defaults to 120 s; zero turns it off, a negative value is ignored. A client passed with WithHTTPClient gets no
// deadline from the SDK, so this option has no effect on it.
func WithIngestTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) {
		if d >= 0 {
			c.timeout = d
		}
	}
}

// WithRetryPolicy sets how a failed call is sent again. Defaults to ExponentialBackoff(4, 1 s, 30 s); NoRetry() turns it
// off. An ingest is sent again only on a 429, under its timeout; a status lookup and a poll of a wait on any failure
// that is not permanent, under their lookup timeout. With the cluster's ingest queueing a 429 can answer an ingest whose
// data may already be stored, so its resend can store it twice: where that matters, use NoRetry(), which also stops the
// retries of this client's lookups and waits. The Timeout of a WithHTTPClient client bounds each attempt of an ingest,
// not the call: only ctx does.
func WithRetryPolicy(p RetryPolicy) ClientOption {
	return func(c *clientConfig) { c.retry = p }
}

// WithTrustAll disables the trusted-endpoint check for this client. By default
// NewDirectIngestClient rejects a cluster endpoint whose host
// is neither loopback nor a trusted Edelbyte/registered host, before any token is
// acquired; pass WithTrustAll(true) for local/dev against an untrusted host.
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
func (c *DirectIngestClient) logger() *slog.Logger {
	if c.log != nil {
		return c.log
	}
	return slog.Default()
}

// NewDirectIngestClient creates a client targeting the given cluster endpoint.
func NewDirectIngestClient(endpoint string, opts ...ClientOption) (*DirectIngestClient, error) {
	cfg := &clientConfig{
		provider: auth.NoOp,
		timeout:  defaultIngestTimeout,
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
		cfg.timeout = 0
	} else {
		cfg.http = &http.Client{Transport: transport.Ingest(), CheckRedirect: transport.NoRedirect}
	}
	// Fail closed before any token is acquired: reject a cluster endpoint whose host
	// is not trusted. The ingest path attaches the same bearer token
	// as the query path, so it is guarded the same way, the credentials check included.
	if err := wire.CheckEndpoint(endpoint); err != nil {
		return nil, err
	}
	if !cfg.trustAll {
		if err := trustedendpoints.Default.Validate(endpoint); err != nil {
			return nil, err
		}
	}
	endpoint = strings.TrimRight(endpoint, "/")
	mgmt, err := wire.NewClient(endpoint, contextTokenSource{}, wire.WithClient(cfg.http), wire.WithClientDetails(cfg.clientDetails))
	if err != nil {
		return nil, err
	}
	return &DirectIngestClient{
		mgmt:     mgmt,
		http:     cfg.http,
		life:     lifecycle.New(owned),
		provider: cfg.provider,
		endpoint: endpoint,
		timeout:  cfg.timeout,

		clientDetails: cfg.clientDetails,
		retrier:       retrier.New(cfg.retry),
		log:           cfg.log,
	}, nil
}

// IngestOptions are the options of one ingest call. The zero value sends none of them.
type IngestOptions struct {
	// Tag is a label stored with the request's row in the ingestion status, to find every request of a job with one
	// query (QueryIngestionStatus). Any text, sent as given, never trimmed and never logged; empty sends none. The SDK
	// checks no length and no character; the service decides, and a tag it refuses (today over 256 characters) fails the
	// call with an *IngestError carrying its status (400) and its message. The one refusal of the SDK is text that is not
	// valid UTF-8, which cannot be sent unchanged and is never replaced: the call fails before the source is read or a
	// token fetched, with a client *IngestError that has no status and the message "Ingest rejected: tag must be text
	// that is valid Unicode" (the tag is not shown).
	Tag string
	// Tracking picks which outcomes of the request are recorded in the ingestion status: TrackingFailuresOnly (the
	// default, also the empty value), TrackingFailuresAndQueued or TrackingFull. A failure is recorded at every level.
	// TrackingFull is very expensive for small payloads: set it only when you need a row for a success answered 200 too.
	// For a large payload whose outcome you need, such as a queued ingest you wait on, use TrackingFailuresAndQueued. A late failure of a queued ingest is in practice a bad request that resending
	// would not fix. Any other value fails the call with an *IngestError (no status) before the source is read or a
	// token fetched.
	Tracking IngestTracking
	// IgnoreFirstRecord treats the first record as a header row and skips it.
	IgnoreFirstRecord bool
	// AckBeforePublication returns once the data is committed, without waiting for a table with a unique key to publish
	// the records (make them visible to queries and hide the older records they replace). The result is
	// IngestSubmissionStatusQueued and the records may not be visible yet; they are published shortly after. A delayed
	// or failed publication is not reported and writes no status row, so a wait does not apply: query the table to see
	// the records. The server can still queue the call (a large upload, no batch room): the data is then stored, not yet
	// committed, and the result does not say so. The SDK checks nothing: the engine may refuse the option with some
	// Tracking levels, and the call then fails with an *IngestError carrying its status (400) and its message. An older
	// engine ignores the option and answers after publication, with IngestSubmissionStatusCompleted.
	AckBeforePublication bool
	// ClientRequestID is the id sent as the request id of the call (x-client-request-id), to correlate it with your own
	// traces. The engine stores it as the RequestId column of `.show ingestion status`; it is not the source id, which is
	// the Id column (SourceOptions.SourceID). It is also the request id of the IngestionResult, of an *IngestError and of
	// the failure log line, and the one a wait on the result matches. Surrounding whitespace is trimmed and a blank value
	// means unset. Every character must be U+0020 to U+007E and there may be at most 1024 of them; any other value fails
	// the call with an *IngestError (no status) before the source is read or a token fetched. It MUST be unique per call:
	// an options value reused across a loop or a retry of your own sends one request id for several requests, and a wait on a result
	// could then end on another attempt's row. Empty gives a fresh id for every call.
	ClientRequestID string
}

// IngestTracking is the tracking level of an ingest request: which outcomes are recorded in the ingestion status.
//
//	Level                      Failure   Success answered 202 (queued)   Success answered 200 (inline)
//	TrackingFailuresOnly       row       no row                          no row
//	TrackingFailuresAndQueued  row       row                             no row
//	TrackingFull               row       row                             row
//
// A missing row for a success under a level that does not record it means success, never "not settled yet".
type IngestTracking string

const (
	// TrackingFailuresOnly records only a failure. The default; the empty value means it too. Nothing is sent for it.
	TrackingFailuresOnly IngestTracking = "failuresOnly"
	// TrackingFailuresAndQueued records a failure and a success answered 202 (queued).
	TrackingFailuresAndQueued IngestTracking = "failuresAndQueued"
	// TrackingFull records every outcome.
	TrackingFull IngestTracking = "full"
)

// badTrackingText follows rejectedPrefix.
const badTrackingText = "tracking must be failuresOnly, failuresAndQueued or full"

// checkTracking returns the level to use: the empty value is TrackingFailuresOnly. Any level outside the three is an
// unlogged *IngestError, with no status, that does not echo it.
func checkTracking(t IngestTracking) (IngestTracking, *IngestError) {
	switch t {
	case "":
		return TrackingFailuresOnly, nil
	case TrackingFailuresOnly, TrackingFailuresAndQueued, TrackingFull:
		return t, nil
	}
	return "", rejected(badTrackingText)
}

// IngestSubmissionStatus says how a successful ingest call ended.
type IngestSubmissionStatus string

const (
	// IngestSubmissionStatusCompleted: the data was committed (HTTP 200, or any 2xx other than 202).
	IngestSubmissionStatusCompleted IngestSubmissionStatus = "completed"
	// IngestSubmissionStatusQueued: the server answered HTTP 202. The data was stored for later ingestion or, for a call
	// with IngestOptions.AckBeforePublication, committed with its records maybe not visible yet; the SDK does not say
	// which. A 202 is final: do not send it again, that ingests the data twice. The outcome of stored data is recorded
	// under the source id, a success only with tracking failuresAndQueued or full.
	IngestSubmissionStatusQueued IngestSubmissionStatus = "queued"
)

// IngestionResult is the result of a successful ingest call; a failure is an error.
type IngestionResult struct {
	// SourceID is the source id, sent as the request's id: the Id column of `.show ingestion status`. One source id can
	// have several rows, one per attempt, told apart by RequestID.
	SourceID uuid.UUID
	// RequestID is the x-client-request-id the request was sent with: the RequestId column of `.show ingestion status`.
	// It identifies this attempt, SourceID the source; fresh per request, or the caller's IngestOptions.ClientRequestID.
	RequestID string
	// SubmissionStatus says whether the server answered completed (200) or queued (202).
	SubmissionStatus IngestSubmissionStatus
	// Tracking is the level the request was sent with: always one of the three, TrackingFailuresOnly when none was set.
	Tracking IngestTracking
	// Database is the database the request was sent to, trimmed: its status lookups are scoped to it.
	Database string
	// Table is the table the request was sent to, as given: its status lookups are scoped to it.
	Table string
	// Tag is the tag the request was sent with; empty when none.
	Tag string
	// EnqueueStartedAt is when the server took the request: the Date of its answer (the server's clock, UTC, to the
	// second), else the caller's clock minus one minute. Zero on a result you build; a filter from it then has no start.
	EnqueueStartedAt time.Time
}

// ingestAnswer is the 2xx answer of an ingest: its status, HTTP status code and its Date header (zero when absent or unreadable).
type ingestAnswer struct {
	status IngestSubmissionStatus
	code   int
	date   time.Time
}

// httpDate is an HTTP Date header in UTC, zero when it is absent or unreadable.
func httpDate(header string) time.Time {
	t, err := http.ParseTime(header)
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
}

// enqueuedAt is the answer's time: its Date (the server's clock), else the caller's clock clientClockMargin earlier.
func (a ingestAnswer) enqueuedAt(now time.Time) time.Time {
	if !a.date.IsZero() {
		return a.date
	}
	return now.UTC().Add(-clientClockMargin)
}

// scope is the database and table an ingest or a status lookup is about.
type scope struct{ database, table string }

// blankDatabaseText and blankTableText follow rejectedPrefix.
const (
	blankDatabaseText = "database must not be blank"
	blankTableText    = "table must not be blank"
)

// check refuses a blank name as an unlogged *IngestError, with no status: an ingest and a status lookup always name
// both, so nothing is sent for a blank one.
func (s scope) check() *IngestError {
	if strings.TrimSpace(s.database) == "" {
		return rejected(blankDatabaseText)
	}
	if strings.TrimSpace(s.table) == "" {
		return rejected(blankTableText)
	}
	return nil
}

// badTagText follows rejectedPrefix. A tag is sent as given, so one that is not valid UTF-8, which JSON cannot carry
// unchanged, is refused without naming it. The text is the same in every SDK.
const badTagText = "tag must be text that is valid Unicode"

// checkTag refuses a tag that is not valid UTF-8, before any request; sourceID is empty on a lookup.
func checkTag(tag, sourceID string) *IngestError {
	if utf8.ValidString(tag) {
		return nil
	}
	bad := rejected(badTagText)
	bad.SourceID = sourceID
	return bad
}

// requestIDMaxLength is the longest client request id the gateway reads whole.
const requestIDMaxLength = 1024

// badRequestIDText follows rejectedPrefix.
const badRequestIDText = "the client request id must be printable ASCII and at most 1024 characters"

// checkRequestID trims a caller's request id and returns it, or "" for none (blank). An id outside printable ASCII or
// over 1024 characters is an unlogged *IngestError, with no status and no request id, that does not echo it.
func checkRequestID(id string) (string, *IngestError) {
	id = strings.TrimSpace(id)
	if len(id) > requestIDMaxLength {
		return "", rejected(badRequestIDText)
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 || id[i] > 0x7e {
			return "", rejected(badRequestIDText)
		}
	}
	return id, nil
}

// ingestProperties is serialised to JSON as the multipart `properties` part.
type ingestProperties struct {
	Database          string                 `json:"database"`
	Table             string                 `json:"table"`
	Format            source.IngestionFormat `json:"format"`
	Compression       string                 `json:"compression,omitempty"`
	IgnoreFirstRecord bool                   `json:"ignoreFirstRecord,omitempty"`
	// ID is the source id: the request's row in the ingestion status is stored under it.
	ID  string `json:"id"`
	Tag string `json:"tag,omitempty"`
	// Tracking is the level's wire word; empty (so omitted) for TrackingFailuresOnly.
	Tracking             string `json:"tracking,omitempty"`
	AckBeforePublication bool   `json:"ackBeforePublication,omitempty"`
}

// IngestStream streams src into database and table, both required: a blank one is an *IngestError before the source is
// read or a token fetched. The database is trimmed, the table sent as given. The source id is sent as the request's id;
// the request id is fresh per call unless IngestOptions.ClientRequestID sets it.
//
// The call reads src but never closes the reader it wraps: the stream stays the caller's, and a
// stream that was read cannot be sent again (a file source can). The request carries Content-Length;
// a body over the server's limit gets a 413 from the server.
// The result says whether the server answered completed (200) or queued (202). Only a 429 is sent again, with
// the same ids and bytes (WithRetryPolicy).
func (c *DirectIngestClient) IngestStream(ctx context.Context, database, table string, src source.IngestionSource,
	opts IngestOptions) (IngestionResult, error) {
	target := scope{strings.TrimSpace(database), table}
	if ie := target.check(); ie != nil {
		return IngestionResult{}, ie
	}

	rctx, release, err := c.life.Begin(ctx)
	if err != nil {
		return IngestionResult{}, closedRefusal()
	}
	defer release()

	if src == nil {
		return IngestionResult{}, rejected("the source is nil")
	}
	// A source of your own may return uuid.Nil: it gets a UUID for this call.
	id := src.SourceID()
	if id == uuid.Nil {
		id = uuid.New()
	}
	sourceID := id.String()
	if bad := checkTag(opts.Tag, sourceID); bad != nil {
		return IngestionResult{}, bad
	}
	level, bad := checkTracking(opts.Tracking)
	if bad != nil {
		bad.SourceID = sourceID
		return IngestionResult{}, bad
	}
	opts.Tracking = level
	requestID, bad := checkRequestID(opts.ClientRequestID)
	if bad != nil {
		bad.SourceID = sourceID
		return IngestionResult{}, bad
	}
	// Known before the source is read, so every failure line can carry it.
	if requestID == "" {
		requestID = clientRequestIDPrefix + ";" + uuid.NewString()
	}

	answer, err := c.ingest(ctx, rctx, target, src, opts, requestID, sourceID)
	var ie *IngestError
	if errors.As(err, &ie) {
		// A failure before any request is sent (an empty or unreadable source) has no request: it names
		// its source and carries no request id.
		if ie.RequestID == "" && !ie.local {
			ie.RequestID = requestID
		}
		if ie.SourceID == "" {
			ie.SourceID = sourceID
		}
	}
	c.logFailure(ctx, target, requestID, sourceID, err)
	if err != nil {
		return IngestionResult{}, err
	}
	return IngestionResult{SourceID: id, RequestID: requestID, SubmissionStatus: answer.status,
		Tracking: level, Database: target.database, Table: target.table, Tag: opts.Tag,
		EnqueueStartedAt: answer.enqueuedAt(time.Now())}, nil
}

// IngestFile is IngestStream with a file source: compression from the extension, a random source id. To choose
// them, pass a source.NewFileSource to IngestStream.
func (c *DirectIngestClient) IngestFile(ctx context.Context, database, table, path string, format source.IngestionFormat,
	opts IngestOptions) (IngestionResult, error) {
	return c.IngestStream(ctx, database, table, source.NewFileSource(path, format, source.SourceOptions{}), opts)
}

// rejectedPrefix starts the text of every local rejection of the caller's input.
const rejectedPrefix = "Ingest rejected: "

const (
	maxLogTextChars      = 200
	runeLineSep     rune = 0x2028
	runeParaSep     rune = 0x2029
)

// rejected is a bad request raised before the token and any request; it is not logged.
func rejected(format string, args ...any) *IngestError {
	return &IngestError{local: true, silent: true,
		Message: rejectedPrefix + fmt.Sprintf(format, args...)}
}

// logText is the first non-blank line of s on one line, cut to maxLogTextChars characters.
func logText(s string) string {
	line := ""
	for _, l := range strings.FieldsFunc(s, func(r rune) bool { return r == '\n' || r == '\r' }) {
		if strings.TrimSpace(l) != "" {
			line = l
			break
		}
	}

	line = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == runeLineSep || r == runeParaSep {
			return ' '
		}
		return r
	}, strings.TrimSpace(line))
	if r := []rune(line); len(r) > maxLogTextChars {
		line = string(r[:maxLogTextChars])
	}

	return line
}

// declaredCompression is the compression the source declares.
func declaredCompression(src source.IngestionSource) source.IngestionCompression {
	if d, ok := src.(interface {
		DeclaredCompression() source.IngestionCompression
	}); ok && d.DeclaredCompression() != "" {
		return d.DeclaredCompression()
	}

	return source.CompressionNone
}

// isRedirect reports a 3xx status.
func isRedirect(status int) bool {
	return status >= http.StatusMultipleChoices && status < http.StatusBadRequest
}

// redirectTarget is loc without userinfo, query and fragment.
func redirectTarget(loc string) string {
	u, err := url.Parse(strings.TrimSpace(loc))
	if err != nil {
		return ""
	}
	u.User, u.RawQuery, u.Fragment, u.ForceQuery = nil, "", "", false

	return logText(u.String())
}

// tokenError wraps a token provider failure: not an IngestError, not logged.
type tokenError struct{ err error }

func (e *tokenError) Error() string { return "edelbyte: ingest: get token: " + e.err.Error() }
func (e *tokenError) Unwrap() error { return e.err }

// logFailure writes the one error line of a failed call. It stays silent for the caller's own
// cancellation or deadline, a closed client, a rejected input and a token provider failure. It never
// carries the token, the Authorization header or the payload.
func (c *DirectIngestClient) logFailure(ctx context.Context, target scope, requestID, sourceID string, err error) {
	var te *tokenError
	if err == nil || ctx.Err() != nil || errors.Is(err, ErrClosed) || errors.Is(err, errEmptyPayload) || errors.As(err, &te) {
		return
	}
	attrs := []any{"database", target.database, "table", target.table, "requestId", requestID, "sourceId", sourceID}
	var ie *IngestError
	switch {
	case !errors.As(err, &ie):
		attrs = append(attrs, "error", logText(err.Error()))
	case ie.silent:
		return
	case isRedirect(ie.StatusCode) && !ie.local:
		attrs = append(attrs, "status", ie.StatusCode, "location", ie.location)
	case ie.logLine != "":
		attrs = append(attrs, "status", ie.StatusCode, "error", ie.logLine)
	case ie.StatusCode != 0 && !ie.local:
		attrs = append(attrs, "status", ie.StatusCode, "error", logText(ie.Message))
	default:
		attrs = append(attrs, "error", logText(err.Error()))
	}
	c.logger().ErrorContext(ctx, "edelbyte: ingest failed", attrs...)
}

// ingest sends one request and returns how it ended.
func (c *DirectIngestClient) ingest(ctx, rctx context.Context, target scope, src source.IngestionSource,
	o IngestOptions, requestID, sourceID string) (ingestAnswer, error) {
	// A cancelled caller fails before the source is opened or read.
	if ctx.Err() != nil {
		return ingestAnswer{}, fmt.Errorf("edelbyte: ingest: %w", ctxError(ctx))
	}

	// The source's declared compression is sent unchanged; none is gzipped unless the format is avro.
	declared := declaredCompression(src)
	switch declared {
	case source.CompressionNone, source.CompressionGZip:
	default:
		return ingestAnswer{}, rejected("unsupported compression %q", declared)
	}
	effectiveCompression := source.CompressionNone // what the client applies
	reportedCompression := declared
	// Avro compresses its own blocks, so it is not gzipped again.
	if declared == source.CompressionNone && src.Format() != source.IngestionFormatAvro {
		effectiveCompression = source.CompressionGZip
		reportedCompression = source.CompressionGZip
	}

	props := ingestProperties{
		Database:          target.database,
		Table:             target.table,
		Format:            src.Format(),
		IgnoreFirstRecord: o.IgnoreFirstRecord,
		ID:                sourceID,
		Tag:               o.Tag,

		AckBeforePublication: o.AckBeforePublication,
	}
	if o.Tracking != TrackingFailuresOnly {
		props.Tracking = string(o.Tracking)
	}
	if reportedCompression != source.CompressionNone {
		props.Compression = string(reportedCompression)
	}
	propsJSON, err := json.Marshal(props)
	if err != nil {
		return ingestAnswer{}, fmt.Errorf("edelbyte: ingest: marshal properties: %w", err)
	}

	// Build the multipart body in memory so the request carries Content-Length and is never
	// chunked. The server requires 'properties' before 'data'.
	var body chunkBuffer
	mw := multipart.NewWriter(&body)
	if err := mw.WriteField("properties", string(propsJSON)); err != nil {
		return ingestAnswer{}, fmt.Errorf("edelbyte: ingest: write properties part: %w", err)
	}
	// Content-Encoding is set only when this client gzipped the data.
	dataHeader := textproto.MIMEHeader{}
	dataHeader.Set("Content-Disposition", fmt.Sprintf(`form-data; name="data"; filename="%s"`, dataPartFilename))
	dataHeader.Set("Content-Type", dataPartContentType)
	if effectiveCompression == source.CompressionGZip {
		dataHeader.Set("Content-Encoding", string(source.CompressionGZip))
	}
	if _, err := mw.CreatePart(dataHeader); err != nil {
		return ingestAnswer{}, fmt.Errorf("edelbyte: ingest: create data part: %w", err)
	}
	dataStart := body.Len()
	rawBytes, err := c.readData(rctx, ctx, src, effectiveCompression, &body)
	if err != nil {
		return ingestAnswer{}, err
	}
	payloadBytes := body.Len() - dataStart
	if err := mw.Close(); err != nil {
		return ingestAnswer{}, fmt.Errorf("edelbyte: ingest: close multipart: %w", err)
	}

	c.logger().DebugContext(ctx, "edelbyte: ingesting",
		"database", target.database,
		"table", target.table,
		"format", src.Format(),
		"compression", string(reportedCompression),
		"rawBytes", rawBytes,
		"payloadBytes", payloadBytes,
		"requestId", requestID,
		"sourceId", sourceID,
	)

	// The token is fetched before the deadline starts, so a slow provider does not eat the budget.
	tok, err := c.fetchToken(ctx, rctx)
	if err != nil {
		return ingestAnswer{}, err
	}

	dctx := rctx
	if c.timeout > 0 {
		var cancel context.CancelFunc
		dctx, cancel = context.WithTimeout(rctx, c.timeout)
		defer cancel()
	}

	answer, err := retrier.Do(dctx, c.retrier, retrier.StateChanging, requestID, c.logger(), func(n int) (ingestAnswer, error) {
		// A long wait may outlive the first token.
		if n > 1 {
			if tok, err = c.fetchToken(ctx, dctx); err != nil {
				// Ended by the deadline, not by the provider.
				if dctx.Err() != nil && ctx.Err() == nil {
					err = c.sendError(ctx, dctx, target, dctx.Err())
				}
				return ingestAnswer{}, err
			}
		}
		return c.post(ctx, dctx, target, &body, mw.FormDataContentType(), tok, requestID)
	})
	if err != nil {
		return ingestAnswer{}, err
	}
	c.logger().DebugContext(ctx, "edelbyte: ingest successful",
		"database", target.database,
		"table", target.table,
		"rawBytes", rawBytes,
		"status", answer.code,
		"requestId", requestID,
		"sourceId", sourceID,
	)
	return answer, nil
}

// fetchToken gets the token of one attempt; rctx is cut by Close, ctx is the caller's.
func (c *DirectIngestClient) fetchToken(ctx, rctx context.Context) (auth.AccessToken, error) {
	tok, err := c.provider.GetToken(rctx, auth.TokenRequest{})
	if err == nil {
		return tok, nil
	}
	if lifecycle.Closed(rctx) && ctx.Err() == nil {
		return tok, closedError("")
	}
	return tok, &tokenError{err: err}
}

// post sends body once and returns how it ended.
func (c *DirectIngestClient) post(ctx, dctx context.Context, target scope, body *chunkBuffer, contentType string,
	tok auth.AccessToken, requestID string) (ingestAnswer, error) {
	httpReq, err := http.NewRequestWithContext(dctx, http.MethodPost, c.endpoint+"/v1/rest/ingest", body.Reader())
	if err != nil {
		return ingestAnswer{}, fmt.Errorf("edelbyte: ingest: build request: %w", err)
	}
	// Set by hand: net/http knows the length of a bytes.Buffer only. GetBody lets a redirect resend it.
	httpReq.ContentLength = body.Len()
	httpReq.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(body.Reader()), nil }
	httpReq.Header.Set("Content-Type", contentType)

	if tok.Token != "" {
		scheme := tok.Scheme
		if scheme == "" {
			scheme = auth.DefaultScheme
		}
		httpReq.Header.Set("Authorization", scheme+" "+tok.Token)
	}

	httpReq.Header.Set("x-client-request-id", requestID)
	c.clientDetails.Apply(httpReq.Header)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return ingestAnswer{}, c.sendError(ctx, dctx, target, err)
	}
	defer func() { _ = resp.Body.Close() }()

	// Any 2xx is success; a 202 is queued and its body is ignored.
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		status := IngestSubmissionStatusCompleted
		if resp.StatusCode == http.StatusAccepted {
			status = IngestSubmissionStatusQueued
		}
		return ingestAnswer{status: status, code: resp.StatusCode, date: httpDate(resp.Header.Get("Date"))}, nil
	}

	// A 401 drops the cached token so the next call fetches a new one; not retried.
	if resp.StatusCode == http.StatusUnauthorized {
		c.dropToken()
	}
	return ingestAnswer{}, c.errorFromResponse(ctx, dctx, target, resp)
}

// dropToken invalidates the provider's cached token, when it caches one.
func (c *DirectIngestClient) dropToken() {
	if m, ok := c.provider.(auth.TokenManager); ok {
		m.Invalidate(auth.TokenRequest{})
	}
}

const (
	// dataPartFilename is the filename of the data part.
	dataPartFilename = "data"
	// dataPartContentType is the media type of the data part, as CreateFormFile sets it.
	dataPartContentType = "application/octet-stream"
)

// errEmptyPayload marks the validation failure of an empty payload, which is not logged.
var errEmptyPayload = errors.New("empty payload")

// ctxError is the caller's context error joined with its cause, so errors.Is finds either.
func ctxError(ctx context.Context) error {
	if cause := context.Cause(ctx); cause != nil && cause != ctx.Err() {
		return errors.Join(ctx.Err(), cause)
	}
	return ctx.Err()
}

// ctxReader fails a read once the call's context is done, so a cancel is honoured between chunks.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// readData reads src, compresses it and writes the result to dst. It returns the
// raw byte count. An unreadable source fails this call as an *IngestError; the caller's own
// cancellation or deadline propagates as the context error. The caller's stream is read, never closed.
func (c *DirectIngestClient) readData(rctx, ctx context.Context, src source.IngestionSource,
	compression source.IngestionCompression, dst io.Writer) (int64, error) {
	rc, err := src.Data()
	if err != nil {
		return 0, c.sourceError(rctx, ctx, "open", err)
	}
	defer func() { _ = rc.Close() }()

	out := dst
	var cw io.WriteCloser
	if compression != source.CompressionNone {
		if cw, err = newCompressWriter(dst, compression); err != nil {
			return 0, fmt.Errorf("edelbyte: ingest: compress (%s): %w", compression, err)
		}
		out = cw
	}
	raw, err := io.Copy(out, ctxReader{ctx: rctx, r: rc})
	if cw != nil {
		if cerr := cw.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	if err != nil {
		return 0, c.sourceError(rctx, ctx, "read", err)
	}
	if raw == 0 {
		return 0, &IngestError{local: true, silent: true,
			Message: rejectedPrefix + "data payload is empty", Cause: errEmptyPayload}
	}
	return raw, nil
}

// sourceError types a failed open or read of the source. The caller's own cancellation or deadline keeps its
// context error; anything else, a timeout of the source included, fails this call only.
func (c *DirectIngestClient) sourceError(rctx, ctx context.Context, what string, err error) error {
	if lifecycle.Closed(rctx) && ctx.Err() == nil {
		return closedError("")
	}
	if ctx.Err() != nil {
		// Whatever the source reported, the caller's context error stays reachable with errors.Is.
		return fmt.Errorf("edelbyte: ingest: %s source: %w", what, errors.Join(err, ctxError(ctx)))
	}
	return &IngestError{local: true,
		Message: fmt.Sprintf(rejectedPrefix+"cannot %s the source: %v", what, err), Cause: err}
}

// Close refuses new calls, cancels those in flight and releases the idle connections of an
// SDK-built transport; a WithHTTPClient client is untouched. Idempotent; safe from several
// goroutines; always nil.
func (c *DirectIngestClient) Close() error {
	c.life.Close(c.http.CloseIdleConnections)

	return nil
}

// IngestClient is the contract of an ingest client. NewDirectIngestClient returns its
// implementation, *DirectIngestClient.
//
// Methods may be added in a minor release. A type of your own that implements it, a test fake
// for example, should embed the interface so that it keeps compiling.
type IngestClient interface {
	// IngestStream sends src to database and table. To send many sources, call it in a loop: each call is one request with one outcome.
	IngestStream(ctx context.Context, database, table string, src source.IngestionSource, opts IngestOptions) (IngestionResult, error)
	// IngestFile sends the file at path to database and table, as IngestStream with a file source.
	IngestFile(ctx context.Context, database, table, path string, format source.IngestionFormat, opts IngestOptions) (IngestionResult, error)
	// QueryIngestionStatus reads the status of the ingest requests a filter names, one entry per id given.
	QueryIngestionStatus(ctx context.Context, filter IngestionStatusFilter, lookupTimeout time.Duration) ([]IngestionStatusEntry, error)
	// WaitForIngestionStatus waits on every filter at once, until each has its terminal rows or until the timeout of
	// opts. A filter from results keeps their guards; a tag alone finds its requests.
	WaitForIngestionStatus(ctx context.Context, filters []IngestionStatusFilter, opts IngestionWaitOptions) (IngestionWaitResult, error)
	// Close cancels calls in flight (ErrClosed) and refuses new ones. Idempotent; safe from several goroutines.
	Close() error
}

var _ IngestClient = (*DirectIngestClient)(nil)

// ErrClosed is the cause of a call made on, or cancelled by, a closed client (*IngestError).
var ErrClosed = lifecycle.ErrClosed

// Error is implemented by every failed call of the ingest and query clients; see failure.Error.
type Error = failure.Error

// Origin is where a failure came from; see failure.Origin.
type Origin = failure.Origin

// The origins of a failure.
const (
	OriginService   = failure.Service
	OriginTransport = failure.Transport
	OriginClient    = failure.Client
)

// closedRefusal is a call refused because the client is closed: nothing was sent.
func closedRefusal() error {
	return &IngestError{Message: "ingest: client is closed", Cause: ErrClosed, local: true}
}

// closedError is a call cut by Close while it ran. requestID is that of the request it cut, when the caller has it:
// IngestStream adds its own afterwards.
func closedError(requestID string) error {
	return &IngestError{Message: "ingest: client is closed", Cause: ErrClosed, RequestID: requestID}
}

// sendError types a failed send. The SDK's deadline is told apart from the caller's own
// cancellation or deadline by the parent context: if that is still live, the SDK's fired.
// The caller's cancellation keeps its context error, never a deadline error.
func (c *DirectIngestClient) sendError(parent, dctx context.Context, target scope, err error) error {
	if parent.Err() != nil {
		return fmt.Errorf("edelbyte: ingest: %w", err)
	}
	if lifecycle.Closed(dctx) {
		return closedError("")
	}
	if dctx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
		return &IngestError{
			Message: fmt.Sprintf("ingest to '%s'.'%s' deadline exceeded (ingest deadline %s)", target.database, target.table, c.timeout),
			Cause:   err,
		}
	}
	return &IngestError{Message: "ingest: transport failure", Cause: err}
}

// bodyError types a failed read of an error body: the status is known, so a reset keeps it.
func (c *DirectIngestClient) bodyError(parent, dctx context.Context, target scope, status int, err error) error {
	// The status line arrived: it is the server's verdict, closed client or not. The caller's own cancellation keeps
	// its context error, and so does the SDK's deadline (a test pins that: the call ran out of time).
	if parent.Err() != nil || (dctx.Err() != nil && !lifecycle.Closed(dctx)) {
		return c.sendError(parent, dctx, target, err)
	}
	return &IngestError{StatusCode: status, Message: fmt.Sprintf("HTTP %d: error body unreadable", status), Cause: err}
}

// maxErrorBodyBytes bounds how much of an error body is read: a proxy's error page can be
// megabytes.
const maxErrorBodyBytes = 1 << 20

// maxErrorChars is the longest error text quoted in an error or log line.
const maxErrorChars = 1024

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

func (c *DirectIngestClient) errorFromResponse(parent, dctx context.Context, target scope, resp *http.Response) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes+1))
	if err != nil {
		return c.bodyError(parent, dctx, target, resp.StatusCode, err)
	}
	retryAfter := failure.RetryAfter(resp.StatusCode, resp.Header.Get("Retry-After"), time.Now())

	msg := errorExcerpt(string(body))
	if msg == "" {
		msg = fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	ie := &IngestError{StatusCode: resp.StatusCode, Message: msg, logLine: logText(string(body)), retryAfter: retryAfter}
	if isRedirect(resp.StatusCode) {
		ie.location = redirectTarget(resp.Header.Get("Location"))
	}
	return ie
}

// gzipWriters holds idle gzip writers: a new one allocates about 0.8 MB of compressor state, which at hundreds of
// concurrent ingests is most of what a call allocates beyond its body.
var gzipWriters = sync.Pool{New: func() any {
	zw, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed) // the level is valid: no error
	return zw
}}

// pooledGzip is a gzip writer on loan from gzipWriters; Close flushes it and hands it back, once: a second Close would
// put the writer in the pool twice, and two ingests would then compress through one writer.
type pooledGzip struct{ *gzip.Writer }

func (p *pooledGzip) Close() error {
	if p.Writer == nil {
		return nil
	}

	err := p.Writer.Close()
	p.Reset(io.Discard) // the idle writer must not keep the body alive
	gzipWriters.Put(p.Writer)
	p.Writer = nil
	return err
}

// newCompressWriter returns a streaming compressor into w; Close flushes it.
func newCompressWriter(w io.Writer, compression source.IngestionCompression) (io.WriteCloser, error) {
	switch compression {
	case source.CompressionGZip:
		zw := gzipWriters.Get().(*gzip.Writer)
		zw.Reset(w)
		return &pooledGzip{zw}, nil
	default:
		return nil, fmt.Errorf("unsupported compression %q", compression)
	}
}

// IngestError is returned when the server responds with a non-2xx status, or when the request
// fails in transport (connect, reset, TLS, a deadline), in which case StatusCode is 0 and the
// original error is in Cause, reachable with errors.Is and errors.As. A payload the client
// refuses before any request (empty, over the body bound, a source that cannot be read) carries
// no status (StatusCode 0: no server answered) and a message starting "Ingest rejected:", with the
// cause kept when there is one. A status lookup whose 200 answer carries an error or cannot be
// read has StatusCode 200.
//
// It is an Error: Permanent, Origin, ErrorCode, HTTPStatus and ClientRequestID classify it.
// A token provider failure and a cancellation are not IngestErrors: they come back wrapped with %w,
// so errors.Is and errors.As reach the cause.
type IngestError struct {
	StatusCode int
	Code       string
	Message    string
	Cause      error
	// RequestID is the client request id the request was sent with (x-client-request-id), shown at the
	// end of Error(). Empty for a rejection before any request (a nil source, an empty or
	// unreadable source, a tag that is not valid UTF-8). For a status lookup it is the lookup's own request id.
	RequestID string
	// SourceID is the id of the source the call ingested (IngestionSource.SourceID), sent as the request's id:
	// the request's row in the ingestion status is found by it. Empty for a nil source and for a status lookup.
	SourceID string

	// local marks a refusal made by the SDK before any request: the client origin, no status.
	local bool
	// silent marks a rejection that is not logged.
	silent bool
	// location is the sanitised Location of a redirect.
	location string
	// logLine is the ERROR log's text, taken from the response before Message flattens it.
	logLine string
	// retryAfter is the delay a 429 or 503 answer asked for, nil when it asked for none.
	retryAfter *time.Duration
}

func (e *IngestError) Unwrap() error { return e.Cause }

var _ Error = (*IngestError)(nil)

// Permanent reports whether sending the same request again cannot succeed; see failure.Error.
func (e *IngestError) Permanent() bool {
	return failure.Permanent(nil, e.Origin(), e.StatusCode, e.Cause)
}

// Origin says where the failure came from: a refusal is the client's, an answer the service's.
func (e *IngestError) Origin() Origin {
	if e.local {
		return failure.Client
	}
	return failure.OriginOf("", e.StatusCode)
}

// ErrorCode is "": the engine sends no error code with an ingest failure. Code is empty too.
func (e *IngestError) ErrorCode() string { return "" }

// HTTPStatus is the status of the answer that carried the failure, or 0 when none did.
func (e *IngestError) HTTPStatus() int { return e.StatusCode }

// ClientRequestID is the request id the request was sent with, or "" when nothing was sent.
func (e *IngestError) ClientRequestID() string { return e.RequestID }

// RetryAfter is the delay the server asked for in Retry-After on a 429 or 503 answer; false when it asked for none.
// A retry waits at least this long.
func (e *IngestError) RetryAfter() (time.Duration, bool) {
	if e.retryAfter == nil {
		return 0, false
	}
	return *e.retryAfter, true
}

func (e *IngestError) Error() string {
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

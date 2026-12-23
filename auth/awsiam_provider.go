package auth

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

// AwsIamScheme is the Authorization scheme this provider's token must be sent
// under: "Authorization: Edelbyte-AwsIam <token>". Unlike OIDCTokenProvider,
// the value returned by GetToken
// is NOT a "Bearer" token — callers that build the Authorization header
// themselves (e.g. a custom-auth callback) must use this scheme instead.
const AwsIamScheme = "Edelbyte-AwsIam"

// awsIamAudienceHeader is the extra signed header that binds a presigned
// sts:GetCallerIdentity proof to one cluster's configured audience.
const awsIamAudienceHeader = "x-edelbyte-aws-iam-audience"

// defaultAwsIamExpirySeconds matches the gateway's default proof-validity cap.
const defaultAwsIamExpirySeconds = 300

// maxAwsIamExpirySeconds is SigV4's limit on a presigned URL: 7 days.
const maxAwsIamExpirySeconds = 604800

// awsRegionPattern admits AWS region identifiers. The region is part of the STS host the proof is
// signed for, so a value with a dot or a slash could point the proof at another host.
var awsRegionPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,62}$`)

// AwsIamTokenProvider mints Edelbyte-AwsIam proofs for AWS-workload
// authentication. A proof is a SigV4 query-presigned sts:GetCallerIdentity URL
// — with the cluster's audience signed in as an extra header — wrapped in a
// small JSON envelope and base64url-encoded. The gateway forwards the URL to
// AWS STS to verify the caller's identity; Edelbyte never sees the secret key.
//
// Only temporary, assumed-role AWS credentials are supported: sessionToken is
// required, and its absence fails closed here rather than relying solely on
// the gateway's rejection of session-token-less (IAM-user) proofs.
//
// Credential resolution (env vars, shared config, IMDS, SSO, etc.) is the
// caller's responsibility — this provider only signs whatever credentials it
// is given; it does not implement AWS's default credential chain.
//
// A fresh proof is minted on every GetToken call because a SigV4 presigned URL
// embeds a timestamp and cannot be reused past its signed expiry; the returned
// AccessToken.ExpiresAt reflects that expiry so DefaultTokenManager (if used)
// can still cache and reuse it until then.
//
// Token values are never written to logs.
type AwsIamTokenProvider struct {
	accessKeyID     string
	secretAccessKey secret
	sessionToken    secret
	region          string
	audience        string
	expirySeconds   int

	// nowFunc is the injectable time source, used by tests to pin the
	// timestamp embedded in the presigned URL. Defaults to time.Now.
	nowFunc func() time.Time
}

// AwsIamOption configures optional AwsIamTokenProvider behavior.
type AwsIamOption func(*AwsIamTokenProvider)

// WithAwsIamExpirySeconds overrides the presigned proof's validity window.
// Defaults to 300s, the gateway's default cap — a larger value here will
// simply be rejected by the gateway rather than granting a longer-lived proof.
func WithAwsIamExpirySeconds(seconds int) AwsIamOption {
	return func(p *AwsIamTokenProvider) { p.expirySeconds = seconds }
}

// NewAwsIamTokenProvider creates an AwsIamTokenProvider.
//
//   - accessKeyID, secretAccessKey, sessionToken: temporary, assumed-role AWS
//     credentials. sessionToken is required — long-lived IAM-user access keys
//     are rejected both here and by the gateway.
//   - region: AWS region of the STS endpoint to presign against, e.g. "us-east-1".
//   - audience: the cluster's configured expected_audience. The resulting proof
//     is cryptographically bound to this value and rejected by any other cluster.
//
// A blank credential or audience, a region that is not an AWS region identifier, or an expiry
// outside (0, 604800] seconds returns an *AuthError.
func NewAwsIamTokenProvider(accessKeyID, secretAccessKey, sessionToken, region, audience string, opts ...AwsIamOption) (*AwsIamTokenProvider, error) {
	p := &AwsIamTokenProvider{
		accessKeyID:     accessKeyID,
		secretAccessKey: secretOf(secretAccessKey, "secretAccessKey"),
		sessionToken:    secretOf(sessionToken, "sessionToken"),
		region:          region,
		audience:        audience,
		expirySeconds:   defaultAwsIamExpirySeconds,
		nowFunc:         time.Now,
	}
	for _, opt := range opts {
		opt(p)
	}
	if err := p.validate(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *AwsIamTokenProvider) validate() error {
	refuse := func(msg string) error { return &AuthError{Message: "aws iam: " + msg} }
	switch {
	case strings.TrimSpace(p.accessKeyID) == "":
		return refuse("accessKeyID is required")
	case strings.TrimSpace(p.secretAccessKey.expose()) == "":
		return refuse("secretAccessKey is required")
	case strings.TrimSpace(p.sessionToken.expose()) == "":
		return refuse("sessionToken is required; only temporary, assumed-role " +
			"credentials are supported (long-lived IAM-user keys are rejected)")
	case !awsRegionPattern.MatchString(p.region):
		return refuse(fmt.Sprintf("region must be an AWS region identifier, got %q", p.region))
	case strings.TrimSpace(p.audience) == "":
		return refuse("audience is required")
	case p.expirySeconds <= 0 || p.expirySeconds > maxAwsIamExpirySeconds:
		return refuse(fmt.Sprintf("expirySeconds must be in (0, %d], got %d", maxAwsIamExpirySeconds, p.expirySeconds))
	}
	return nil
}

// GetToken presigns a fresh sts:GetCallerIdentity request bound to the
// configured audience and returns it as the base64url-encoded proof envelope.
// The returned value must be sent as "Authorization: Edelbyte-AwsIam <value>"
// (see AwsIamScheme), not as a Bearer token.
func (p *AwsIamTokenProvider) GetToken(_ context.Context, _ TokenRequest) (AccessToken, error) {
	now := p.nowFunc().UTC()
	presignedURL := presignGetCallerIdentity(
		p.accessKeyID, p.secretAccessKey.expose(), p.sessionToken.expose(),
		p.region, p.audience, p.expirySeconds, now,
	)

	// encoding/json HTML-escapes '&' to "&" by default; the presigned URL's
	// query string relies on literal '&' separators, so escaping must be disabled
	// to match the reference envelope byte-for-byte.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(struct {
		V            int    `json:"v"`
		PresignedURL string `json:"presigned_url"`
	}{V: 1, PresignedURL: presignedURL}); err != nil {
		return AccessToken{}, &AuthError{Message: "aws iam: envelope encode failed", Cause: err}
	}

	token := base64.RawURLEncoding.EncodeToString(bytes.TrimRight(buf.Bytes(), "\n"))
	expiresAt := now.Add(time.Duration(p.expirySeconds) * time.Second)
	return AccessToken{Token: token, Scheme: AwsIamScheme, ExpiresAt: &expiresAt}, nil
}

// CacheKeyFor returns a deterministic key for use by DefaultTokenManager.
func (p *AwsIamTokenProvider) CacheKeyFor(_ TokenRequest) CacheKey {
	return CacheKey{
		Provider: "aws-iam",
		Tenant:   p.region,
		ClientID: p.accessKeyID,
		Audience: p.audience,
	}
}

// Close is a no-op; implements TokenProvider.
func (p *AwsIamTokenProvider) Close() error { return nil }

// presignGetCallerIdentity builds a SigV4 query-presigned
// GET https://sts.<region>.amazonaws.com/?Action=GetCallerIdentity&... URL,
// signing one extra header — awsIamAudienceHeader — so that
// X-Amz-SignedHeaders is exactly "host;x-edelbyte-aws-iam-audience". This
// binds the proof to one cluster and cannot be produced by a stock AWS SDK
// presigner.
//
// SigV4 correctness is byte-exact-sensitive: the tests pin the output against a
// golden presigned URL.
func presignGetCallerIdentity(accessKeyID, secretAccessKey, sessionToken, region, audience string, expirySeconds int, now time.Time) string {
	host := fmt.Sprintf("sts.%s.amazonaws.com", region)
	amzDate := now.Format("20060102T150405Z")
	date8 := amzDate[:8]
	scope := fmt.Sprintf("%s/%s/sts/aws4_request", date8, region)

	params := []struct{ key, value string }{
		{"Action", "GetCallerIdentity"},
		{"Version", "2011-06-15"},
		{"X-Amz-Algorithm", "AWS4-HMAC-SHA256"},
		{"X-Amz-Credential", fmt.Sprintf("%s/%s", accessKeyID, scope)},
		{"X-Amz-Date", amzDate},
		{"X-Amz-Expires", fmt.Sprintf("%d", expirySeconds)},
		{"X-Amz-Security-Token", sessionToken},
		{"X-Amz-SignedHeaders", "host;" + awsIamAudienceHeader},
	}
	sort.Slice(params, func(i, j int) bool { return params[i].key < params[j].key })

	var queryParts []string
	for _, kv := range params {
		queryParts = append(queryParts, awsUriEncode(kv.key)+"="+awsUriEncode(kv.value))
	}
	canonicalQuery := strings.Join(queryParts, "&")

	canonicalHeaders := fmt.Sprintf("host:%s\n%s:%s\n", host, awsIamAudienceHeader, audience)
	emptyBodyHash := sha256.Sum256(nil)
	canonicalRequest := fmt.Sprintf(
		"GET\n/\n%s\n%s\nhost;%s\n%s",
		canonicalQuery, canonicalHeaders, awsIamAudienceHeader, hex.EncodeToString(emptyBodyHash[:]),
	)

	requestHash := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := fmt.Sprintf(
		"AWS4-HMAC-SHA256\n%s\n%s\n%s",
		amzDate, scope, hex.EncodeToString(requestHash[:]),
	)

	kDate := hmacSHA256([]byte("AWS4"+secretAccessKey), date8)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, "sts")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	return fmt.Sprintf("https://%s/?%s&X-Amz-Signature=%s", host, canonicalQuery, signature)
}

// awsUriEncode is RFC 3986 strict percent-encoding (unreserved = ALPHA / DIGIT
// / - . _ ~), operating byte-wise over the UTF-8 encoding of s. This matches
// AWS's SigV4 URI-encoding rules; net/url's QueryEscape is not strict enough
// (it does not percent-encode all of SigV4's reserved set).
func awsUriEncode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '.', c == '_', c == '~':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// Compile-time interface check.
var _ TokenProvider = (*AwsIamTokenProvider)(nil)

// Package e2e exercises AwsIamTokenProvider against real AWS STS.
//
// The provider's unit tests (auth/awsiam_provider_test.go) only prove the
// presigned URL matches byte-for-byte against a golden URL from an independent
// implementation, and both could share the same SigV4 bug. This suite sends the
// presigned URL to sts.<region>.amazonaws.com for real and asserts AWS's own
// signature verification accepts it, which is the property that actually
// matters.
//
// Requires real temporary, assumed-role AWS credentials (AWS_ACCESS_KEY_ID,
// AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN; AWS_REGION optional, defaults to
// us-east-1) — e.g. via `aws sts assume-role` or `aws configure
// export-credentials`. Skipped automatically when they are not set, mirroring
// how ingest/e2e skips without EDELBYTE_CLUSTER_URL.
package e2e

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"go.edelbyte.io/sdk/auth"
)

// testAudience does not need to match any cluster configuration here — real
// STS has no notion of "audience"; it is only ever validated by the gateway.
// This suite calls STS directly, with no gateway in between, purely to
// prove our SigV4 signing is correct and that the extra signed header round-trips.
const testAudience = "edelbyte-sdk-go-e2e-test"

type proofEnvelope struct {
	V            int    `json:"v"`
	PresignedURL string `json:"presigned_url"`
}

type getCallerIdentityResponse struct {
	Result struct {
		Arn     string `xml:"Arn"`
		Account string `xml:"Account"`
		UserId  string `xml:"UserId"` //nolint:revive // matches the STS XML element name
	} `xml:"GetCallerIdentityResult"`
}

// requireAwsCreds skips the test when real temporary AWS credentials are not
// configured in the environment.
func requireAwsCreds(t *testing.T) (accessKeyID, secretAccessKey, sessionToken, region string) {
	t.Helper()
	accessKeyID = os.Getenv("AWS_ACCESS_KEY_ID")
	secretAccessKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
	sessionToken = os.Getenv("AWS_SESSION_TOKEN")
	region = os.Getenv("AWS_REGION")
	if region == "" {
		region = "us-east-1"
	}
	if accessKeyID == "" || secretAccessKey == "" || sessionToken == "" {
		t.Skip("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN not set — skipping AWS IAM " +
			"e2e test (requires real temporary, assumed-role AWS credentials)")
	}
	return accessKeyID, secretAccessKey, sessionToken, region
}

// decodePresignedURL reverses AwsIamTokenProvider.GetToken's base64url + JSON
// envelope to recover the presigned URL it signed.
func decodePresignedURL(t *testing.T, token string) string {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		t.Fatalf("token is not valid base64url (no padding): %v", err)
	}
	var envelope proofEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatalf("envelope is not valid JSON: %v", err)
	}
	if envelope.V != 1 {
		t.Fatalf("envelope version: got %d, want 1", envelope.V)
	}
	if envelope.PresignedURL == "" {
		t.Fatal("envelope presigned_url must not be empty")
	}
	return envelope.PresignedURL
}

// callSTS issues the presigned request with the given audience header value
// (empty means "omit the header entirely") and returns the raw HTTP response.
func callSTS(t *testing.T, presignedURL, audienceHeaderValue string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, presignedURL, nil)
	if err != nil {
		t.Fatalf("build STS request: %v", err)
	}
	if audienceHeaderValue != "" {
		req.Header.Set("x-edelbyte-aws-iam-audience", audienceHeaderValue)
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("STS request failed: %v", err)
	}
	return resp
}

// TestAwsIamTokenProvider_RealSTS_AcceptsSignature proves AWS STS itself
// accepts the SigV4 signature our hand-rolled presigner produces, including
// the non-standard extra signed audience header.
func TestAwsIamTokenProvider_RealSTS_AcceptsSignature(t *testing.T) {
	accessKeyID, secretAccessKey, sessionToken, region := requireAwsCreds(t)

	provider, err := auth.NewAwsIamTokenProvider(accessKeyID, secretAccessKey, sessionToken, region, testAudience)
	if err != nil {
		t.Fatalf("NewAwsIamTokenProvider: %v", err)
	}
	tok, err := provider.GetToken(context.Background(), auth.TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	presignedURL := decodePresignedURL(t, tok.Token)

	resp := callSTS(t, presignedURL, testAudience)
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		t.Fatalf("STS returned %s: %s", resp.Status, body)
	}

	var parsed getCallerIdentityResponse
	if err := xml.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		t.Fatalf("decode GetCallerIdentityResponse: %v", err)
	}
	if parsed.Result.Arn == "" || parsed.Result.Account == "" || parsed.Result.UserId == "" {
		t.Fatalf("STS response missing Arn/Account/UserId: %+v", parsed.Result)
	}
	if !strings.Contains(parsed.Result.Arn, ":assumed-role/") {
		t.Fatalf("expected an assumed-role ARN (temporary credentials required), got %q", parsed.Result.Arn)
	}
	t.Logf("STS verified caller: %s", parsed.Result.Arn)
}

// TestAwsIamTokenProvider_RealSTS_RejectsAudienceMismatch proves the audience
// is genuinely bound into the signature — the entire security property this
// scheme relies on. Sending a different (or missing) audience header than
// what was signed must make AWS reject the signature.
func TestAwsIamTokenProvider_RealSTS_RejectsAudienceMismatch(t *testing.T) {
	accessKeyID, secretAccessKey, sessionToken, region := requireAwsCreds(t)

	provider, err := auth.NewAwsIamTokenProvider(accessKeyID, secretAccessKey, sessionToken, region, testAudience)
	if err != nil {
		t.Fatalf("NewAwsIamTokenProvider: %v", err)
	}
	tok, err := provider.GetToken(context.Background(), auth.TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}
	presignedURL := decodePresignedURL(t, tok.Token)

	cases := map[string]string{
		"wrong audience value": "a-different-cluster.example.com",
		"missing header":       "",
	}
	for name, headerValue := range cases {
		t.Run(name, func(t *testing.T) {
			resp := callSTS(t, presignedURL, headerValue)
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode == http.StatusOK {
				t.Fatal("expected STS to reject a signature computed over a different audience header")
			}
		})
	}
}

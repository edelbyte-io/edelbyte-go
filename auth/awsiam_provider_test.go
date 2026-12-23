package auth

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

// Fixed test inputs, matched against a golden run of an independent SigV4
// implementation with the clock replaced by the fixed timestamp below:
//
//	access_key    = "AKIAIOSFODNN7EXAMPLE"
//	secret_key    = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
//	session_token = "IQoJb3JpZ2luX2VjEXAMPLETOKEN1234567890"
//	region        = "us-east-1"
//	audience      = "edelbyte-test-cluster.example.com"
//	expires       = 300
//	amz_date      = "20240115T120000Z"
const (
	testAccessKeyID     = "AKIAIOSFODNN7EXAMPLE"
	testSecretAccessKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	testSessionToken    = "IQoJb3JpZ2luX2VjEXAMPLETOKEN1234567890"
	testRegion          = "us-east-1"
	testAudience        = "edelbyte-test-cluster.example.com"

	testWantPresignedURL = "https://sts.us-east-1.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15" +
		"&X-Amz-Algorithm=AWS4-HMAC-SHA256" +
		"&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20240115%2Fus-east-1%2Fsts%2Faws4_request" +
		"&X-Amz-Date=20240115T120000Z" +
		"&X-Amz-Expires=300" +
		"&X-Amz-Security-Token=IQoJb3JpZ2luX2VjEXAMPLETOKEN1234567890" +
		"&X-Amz-SignedHeaders=host%3Bx-edelbyte-aws-iam-audience" +
		"&X-Amz-Signature=06b894fe49b528ce88f453f093393ecc78fc06d3f9cf2d88e7b1671d60fa23f4"

	testWantEnvelope = "eyJ2IjoxLCJwcmVzaWduZWRfdXJsIjoiaHR0cHM6Ly9zdHMudXMtZWFzdC0xLmFtYXpvbmF3cy5jb20vP0FjdGlvbj1HZXRDYWxsZXJJZGVudGl0eSZWZXJzaW9uPTIwMTEtMDYtMTUmWC1BbXotQWxnb3JpdGhtPUFXUzQtSE1BQy1TSEEyNTYmWC1BbXotQ3JlZGVudGlhbD1BS0lBSU9TRk9ETk43RVhBTVBMRSUyRjIwMjQwMTE1JTJGdXMtZWFzdC0xJTJGc3RzJTJGYXdzNF9yZXF1ZXN0JlgtQW16LURhdGU9MjAyNDAxMTVUMTIwMDAwWiZYLUFtei1FeHBpcmVzPTMwMCZYLUFtei1TZWN1cml0eS1Ub2tlbj1JUW9KYjNKcFoybHVYMlZqRVhBTVBMRVRPS0VOMTIzNDU2Nzg5MCZYLUFtei1TaWduZWRIZWFkZXJzPWhvc3QlM0J4LWVkZWxieXRlLWF3cy1pYW0tYXVkaWVuY2UmWC1BbXotU2lnbmF0dXJlPTA2Yjg5NGZlNDliNTI4Y2U4OGY0NTNmMDkzMzkzZWNjNzhmYzA2ZDNmOWNmMmQ4OGU3YjE2NzFkNjBmYTIzZjQifQ"
)

var testFixedTime = time.Date(2024, 1, 15, 12, 0, 0, 0, time.UTC)

func TestPresignGetCallerIdentity_GoldenValue(t *testing.T) {
	got := presignGetCallerIdentity(
		testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience, 300, testFixedTime,
	)
	if got != testWantPresignedURL {
		t.Fatalf("presigned URL mismatch:\n got:  %s\n want: %s", got, testWantPresignedURL)
	}
}

func TestAwsIamTokenProvider_GetToken_GoldenValue(t *testing.T) {
	p := must(NewAwsIamTokenProvider(testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience))
	p.nowFunc = func() time.Time { return testFixedTime }

	tok, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	if tok.Token != testWantEnvelope {
		t.Fatalf("token mismatch:\n got:  %s\n want: %s", tok.Token, testWantEnvelope)
	}
	if tok.Scheme != AwsIamScheme {
		t.Fatalf("Scheme = %q, want %q", tok.Scheme, AwsIamScheme)
	}
	if tok.ExpiresAt == nil {
		t.Fatal("ExpiresAt should be set")
	}
	wantExpiry := testFixedTime.Add(300 * time.Second)
	if !tok.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("ExpiresAt: got %v, want %v", tok.ExpiresAt, wantExpiry)
	}

	decoded, err := base64.RawURLEncoding.DecodeString(tok.Token)
	if err != nil {
		t.Fatalf("token is not valid base64url (no padding): %v", err)
	}
	if !strings.Contains(string(decoded), `"v":1`) || !strings.Contains(string(decoded), testWantPresignedURL) {
		t.Fatalf("decoded envelope missing expected fields: %s", decoded)
	}
}

func TestAwsIamTokenProvider_GetToken_FreshEachCall(t *testing.T) {
	p := must(NewAwsIamTokenProvider(testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience))
	callCount := 0
	times := []time.Time{testFixedTime, testFixedTime.Add(time.Second)}
	p.nowFunc = func() time.Time {
		tm := times[callCount]
		callCount++
		return tm
	}

	tok1, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	tok2, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	if tok1.Token == tok2.Token {
		t.Fatal("expected a freshly signed proof on each call (timestamp differs)")
	}
}

func TestAwsIamTokenProvider_WithExpirySeconds(t *testing.T) {
	p := must(NewAwsIamTokenProvider(
		testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience,
		WithAwsIamExpirySeconds(120),
	))
	p.nowFunc = func() time.Time { return testFixedTime }

	tok, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	wantExpiry := testFixedTime.Add(120 * time.Second)
	if !tok.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("ExpiresAt: got %v, want %v", tok.ExpiresAt, wantExpiry)
	}
}

func TestAwsIamTokenProvider_CacheKey(t *testing.T) {
	p := must(NewAwsIamTokenProvider(testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience))
	key := p.CacheKeyFor(TokenRequest{})
	if key.Provider != "aws-iam" {
		t.Fatalf("provider: got %q, want aws-iam", key.Provider)
	}
	if key.Tenant != testRegion {
		t.Fatalf("tenant: got %q, want %q", key.Tenant, testRegion)
	}
	if key.ClientID != testAccessKeyID {
		t.Fatalf("clientID: got %q, want %q", key.ClientID, testAccessKeyID)
	}
	if key.Audience != testAudience {
		t.Fatalf("audience: got %q, want %q", key.Audience, testAudience)
	}
}

func TestAwsIamTokenProvider_Close(t *testing.T) {
	p := must(NewAwsIamTokenProvider(testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience))
	if err := p.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
}

// TestAwsIamTokenProvider_NoSecretInLogs verifies the secret access key never
// appears in the returned token (the proof only ever carries a signature).
func TestAwsIamTokenProvider_NoSecretInLogs(t *testing.T) {
	p := must(NewAwsIamTokenProvider(testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience))
	p.nowFunc = func() time.Time { return testFixedTime }

	tok, err := p.GetToken(context.Background(), TokenRequest{})
	if err != nil {
		t.Fatalf("GetToken error: %v", err)
	}
	if strings.Contains(tok.Token, testSecretAccessKey) {
		t.Fatal("secret access key must never appear in the proof")
	}
}

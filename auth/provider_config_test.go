package auth

import (
	"errors"
	"strings"
	"testing"
)

// must returns a constructor's provider, failing the test binary on a configuration error.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// A misconfigured provider fails at construction, not at the first request.
func TestProviderConstructorsRefuseBadConfig(t *testing.T) {
	aws := func(key, secret, session, region, audience string, opts ...AwsIamOption) error {
		_, err := NewAwsIamTokenProvider(key, secret, session, region, audience, opts...)
		return err
	}
	oidc := func(issuer string) error {
		_, err := NewOIDCTokenProvider(issuer, "c", "s", nil, nil)
		return err
	}
	msi := func(resource string) error {
		_, err := NewAzureMsiTokenProvider(resource, "")
		return err
	}
	k, s, tok, r, a := testAccessKeyID, testSecretAccessKey, testSessionToken, testRegion, testAudience

	cases := map[string]struct {
		err  error
		want string // "" means the configuration is accepted
	}{
		"aws ok":                 {aws(k, s, tok, r, a), ""},
		"aws blank key":          {aws(" ", s, tok, r, a), "aws iam: accessKeyID is required"},
		"aws blank secret":       {aws(k, "", tok, r, a), "aws iam: secretAccessKey is required"},
		"aws no session token":   {aws(k, s, "", r, a), "aws iam: sessionToken is required"},
		"aws region with dot":    {aws(k, s, tok, "evil.example.com/x", a), "aws iam: region must be"},
		"aws region uppercase":   {aws(k, s, tok, "US-EAST-1", a), "aws iam: region must be"},
		"aws blank audience":     {aws(k, s, tok, r, ""), "aws iam: audience is required"},
		"aws expiry zero":        {aws(k, s, tok, r, a, WithAwsIamExpirySeconds(0)), "aws iam: expirySeconds"},
		"aws expiry over a week": {aws(k, s, tok, r, a, WithAwsIamExpirySeconds(604801)), "aws iam: expirySeconds"},
		"oidc https":             {oidc("https://idp.example.com"), ""},
		"oidc loopback http":     {oidc("http://127.0.0.1:8080/realms/r"), ""},
		"oidc plaintext":         {oidc("http://idp.example.com"), "oidc: issuerURL must use https"},
		"oidc blank":             {oidc(""), "oidc: issuerURL must not be blank"},
		"msi ok":                 {msi("https://edelbyte.io"), ""},
		"msi blank resource":     {msi("  "), "azure msi: resource is required"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if c.want == "" {
				if c.err != nil {
					t.Fatalf("err = %v, want none", c.err)
				}
				return
			}
			var authErr *AuthError
			if !errors.As(c.err, &authErr) || !strings.Contains(c.err.Error(), c.want) {
				t.Fatalf("err = %T %v, want *AuthError containing %q", c.err, c.err, c.want)
			}
		})
	}
}

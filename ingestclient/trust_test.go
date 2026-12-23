package ingestclient

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/api/trustedendpoints"
)

// The ingest client attaches the same bearer token as the query client, so
// NewDirectIngestClient must fail closed for an untrusted host before any token is
// acquired, and WithTrustAll must bypass the check.
func TestIngest_TrustedEndpoints(t *testing.T) {
	_, err := NewDirectIngestClient("https://evil.example.com")
	var uee *trustedendpoints.UntrustedEndpointError
	if !errors.As(err, &uee) {
		t.Fatalf("evil host: err = %v (%T), want *UntrustedEndpointError", err, err)
	}

	if _, err := NewDirectIngestClient("https://mycluster.edelbyte.cloud"); err != nil {
		t.Errorf("an Edelbyte host should build: %v", err)
	}
	if _, err := NewDirectIngestClient("http://localhost:8080"); err != nil {
		t.Errorf("loopback should build: %v", err)
	}
	if _, err := NewDirectIngestClient("https://evil.example.com", WithTrustAll(true)); err != nil {
		t.Errorf("WithTrustAll should bypass the check: %v", err)
	}
}

// A cluster URL that embeds credentials is refused, WithTrustAll too, by an error that does not
// show them.
func TestIngest_RefusesCredentialsInTheURL(t *testing.T) {
	for _, u := range []string{
		"https://alice:PWLEAK@x.edelbyte.cloud",
		"http://alice:PWLEAK@localhost:8080",
		"https://alice@x.edelbyte.cloud",
		"https://alice:PW LEAK@x.edelbyte.cloud",
		"https:/alice:PWLEAK@x.edelbyte.cloud",
		"https:\\/alice:PWLEAK@x.edelbyte.cloud",
		"https:\t//alice:PWLEAK@x.edelbyte.cloud",
		"https://alice:PW#LEAK@x.edelbyte.cloud",
		"https://alice:123/PWLEAK@x.edelbyte.cloud",
		"//alice@x.edelbyte.cloud:443",
	} {
		for _, trustAll := range []bool{false, true} {
			_, err := NewDirectIngestClient(u, WithTrustAll(trustAll))
			var f failure.Error
			if !errors.As(err, &f) || f.Origin() != failure.Client {
				t.Errorf("NewDirectIngestClient(%q, trustAll=%v) = %v, want a client refusal", u, trustAll, err)
				continue
			}
			if text := fmt.Sprintf("%v %#v", err, err); strings.Contains(text, "alice") || strings.Contains(text, "PW") {
				t.Errorf("NewDirectIngestClient(%q, trustAll=%v) shows the credentials: %s", u, trustAll, text)
			}
		}
	}
	if _, err := NewDirectIngestClient("https://x.edelbyte.cloud/db"); err != nil {
		t.Errorf("a URL without an @ should build: %v", err)
	}
}

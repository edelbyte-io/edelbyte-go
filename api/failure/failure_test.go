package failure

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go.edelbyte.io/sdk/internal/lifecycle"
)

// policy is manifest.errors.policy, the rule as data.
func policy(t *testing.T) (p struct {
	NotPermanentStatuses    []int    `json:"notPermanentStatuses"`
	NotPermanentStatusRange []int    `json:"notPermanentStatusRange"`
	PermanentInRange        []int    `json:"permanentInRange"`
	NotPermanentEngineCodes []string `json:"notPermanentEngineCodes"`
}) {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		raw, err := os.ReadFile(filepath.Join(dir, "conformance", "manifest.json"))
		if err == nil {
			var m struct {
				Errors struct {
					Policy json.RawMessage `json:"policy"`
				} `json:"errors"`
			}
			if err := json.Unmarshal(raw, &m); err != nil || json.Unmarshal(m.Errors.Policy, &p) != nil {
				t.Fatalf("manifest: %v", err)
			}
			return p
		}
		if parent := filepath.Dir(dir); parent != dir {
			dir = parent
			continue
		}
		t.Fatal("conformance/manifest.json not found")
	}
}

func TestPermanent_ServiceStatusesFollowThePolicy(t *testing.T) {
	p := policy(t)
	for status := 100; status <= 599; status++ {
		want := true
		switch {
		case slices.Contains(p.NotPermanentStatuses, status):
			want = false
		case slices.Contains(p.PermanentInRange, status):
		case status >= p.NotPermanentStatusRange[0] && status <= p.NotPermanentStatusRange[1]:
			want = false
		}
		if got := Permanent(nil, Service, status, nil); got != want {
			t.Errorf("status %d: Permanent = %v, want %v", status, got, want)
		}
	}
}

func TestPermanent_OriginsAndVerdicts(t *testing.T) {
	yes, no := true, false
	closedByCaller := fmt.Errorf("do request: %w", &url.Error{Op: "Post", Err: lifecycle.ErrClosed})
	rejected := fmt.Errorf("do request: %w", &url.Error{Op: "Post", Err: &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}})
	for name, tc := range map[string]struct {
		verdict *bool
		origin  Origin
		status  int
		cause   error
		want    bool
	}{
		"refusal":                  {nil, Client, 0, nil, true},
		"transport":                {nil, Transport, 0, errors.New("connection reset"), false},
		"a cut stream":             {nil, Transport, 200, errors.New("unexpected EOF"), false},
		"rejected certificate":     {nil, Transport, 0, rejected, true},
		"host name mismatch":       {nil, Transport, 0, &tls.CertificateVerificationError{Err: x509.HostnameError{}}, true},
		"closed during the call":   {nil, Transport, 0, closedByCaller, true},
		"in-band without verdict":  {nil, Service, 200, nil, true},
		"verdict beats the status": {&yes, Service, 503, nil, true},
		"verdict beats the rule":   {&no, Client, 0, nil, false},
	} {
		if got := Permanent(tc.verdict, tc.origin, tc.status, tc.cause); got != tc.want {
			t.Errorf("%s: Permanent = %v, want %v", name, got, tc.want)
		}
	}
}

func TestOriginOf(t *testing.T) {
	if OriginOf("", 0) != Transport || OriginOf("", 503) != Service || OriginOf(Client, 400) != Client {
		t.Error("an unnamed origin is the status's: none is transport, one is service")
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	date := func(d time.Duration) string { return now.Add(d).Format(http.TimeFormat) }
	cases := []struct {
		name   string
		status int
		header string
		want   time.Duration
		ok     bool
	}{
		{"seconds", 429, "1", time.Second, true},
		{"zero is a delay", 429, "0", 0, true},
		{"503", 503, "2", 2 * time.Second, true},
		{"trimmed", 429, " 5 ", 5 * time.Second, true},
		{"largest that fits", 429, "9223372036", 9223372036 * time.Second, true},
		{"date ahead", 429, date(30 * time.Second), 30 * time.Second, true},
		{"date now", 429, date(0), 0, true},
		{"date RFC 850", 429, now.Add(30 * time.Second).Format("Monday, 02-Jan-06 15:04:05 GMT"), 30 * time.Second, true},
		{"date asctime", 429, now.Add(30 * time.Second).Format(time.ANSIC), 30 * time.Second, true},
		{"date past", 429, date(-time.Second), 0, false},
		{"negative", 429, "-5", 0, false},
		{"plus sign", 429, "+5", 0, false},
		{"fraction", 429, "5.5", 0, false},
		{"underscore", 429, "1_0", 0, false},
		{"text", 429, "abc", 0, false},
		{"empty", 429, "", 0, false},
		{"too many seconds", 429, "9223372037", 0, false},
		{"wraps to a positive delay", 429, "20000000000", 0, false}, // 2e10 s as nanoseconds wraps past MaxInt64
		{"overflows a uint", 429, "18446744073709551616", 0, false},
		{"500 is not backpressure", 500, "1", 0, false},
		{"200 is not backpressure", 200, "1", 0, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := RetryAfter(c.status, c.header, now)
			if (got != nil) != c.ok || (got != nil && *got != c.want) {
				t.Errorf("RetryAfter(%d, %q) = %v, want %v (present %v)", c.status, c.header, got, c.want, c.ok)
			}
		})
	}
}

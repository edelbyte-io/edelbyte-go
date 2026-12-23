package transporttest

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// HeaderCase is one entry of manifest.clientDetails.cases: what the caller sets and the headers that must follow.
type HeaderCase struct {
	Name             string  `json:"name"`
	AppName          *string `json:"appName"`
	UserName         *string `json:"userName"`
	ConnectorName    string  `json:"connectorName"`
	ConnectorVersion string  `json:"connectorVersion"`
	ExpectApp        *string `json:"expectApp"`
	ExpectUser       *string `json:"expectUser"`
}

// HeaderCases is manifest.clientDetails: the policy every request must meet and the cases to run.
type HeaderCases struct {
	Policy struct {
		Absent               []string `json:"absent"`
		ClientVersionPattern string   `json:"clientVersionPattern"`
		UserAgentPattern     string   `json:"userAgentPattern"`
	} `json:"policy"`
	Languages map[string]struct {
		Product       string  `json:"product"`
		UA            string  `json:"ua"`
		VersionInTree *string `json:"versionInTree"`
	} `json:"languages"`
	Cases map[string]HeaderCase `json:"cases"`
}

// LoadHeaderCases reads manifest.clientDetails from the conformance directory.
func LoadHeaderCases(t *testing.T, conformanceDir string) HeaderCases {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(conformanceDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		ClientDetails HeaderCases `json:"clientDetails"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m.ClientDetails
}

// Assert checks the headers of one request against a case: the app and user as the case expects, none of the names
// the policy forbids, and the product and user agent of this SDK with the version a test binary of its own module
// reports.
func (c HeaderCases) Assert(t *testing.T, h http.Header, key, label string) {
	t.Helper()
	want := c.Cases[key]
	got := func(name string) *string {
		if v := h.Values(name); len(v) > 0 {
			return &v[0]
		}
		return nil
	}
	same := func(name string, want *string) {
		g := got(name)
		if (g == nil) != (want == nil) || (g != nil && *g != *want) {
			t.Errorf("%s: %s = %v, want %v", label, name, deref(g), deref(want))
		}
	}
	same("x-ms-app", want.ExpectApp)
	same("x-ms-user", want.ExpectUser)
	for _, name := range c.Policy.Absent {
		if v := h.Values(name); len(v) > 0 {
			t.Errorf("%s: %s = %q, want it not sent", label, name, v)
		}
	}
	lang := c.Languages["go"]
	version := *lang.VersionInTree
	if v := got("x-ms-client-version"); v == nil || *v != lang.Product+":"+version || !regexp.MustCompile(c.Policy.ClientVersionPattern).MatchString(*v) {
		t.Errorf("%s: x-ms-client-version = %v, want %s:%s", label, deref(v), lang.Product, version)
	}
	if v := got("User-Agent"); v == nil || *v != lang.UA+"/"+version || !regexp.MustCompile(c.Policy.UserAgentPattern).MatchString(*v) {
		t.Errorf("%s: User-Agent = %v, want %s/%s", label, deref(v), lang.UA, version)
	}
	for name, values := range h {
		for _, v := range values {
			if strings.ContainsAny(v, "\r\n") {
				t.Errorf("%s: %s carries a line break", label, name)
			}
		}
	}
}

func deref(s *string) any {
	if s == nil {
		return "<not sent>"
	}
	return *s
}

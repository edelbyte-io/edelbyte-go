package clientdetails

import (
	"strings"
	"testing"
)

func TestClientDetails_EffectiveApp_Explicit(t *testing.T) {
	cd := ClientDetails{App: "my-service"}
	if got := cd.EffectiveApp(); got != "my-service" {
		t.Fatalf("got %q, want %q", got, "my-service")
	}
}

func TestClientDetails_EffectiveApp_NoneSetIsEmpty(t *testing.T) {
	cd := ClientDetails{}
	if got := cd.EffectiveApp(); got != "" {
		t.Fatalf("got %q, want no app: the process name is never sent", got)
	}
}

func TestClientDetails_EffectiveVersion_WithSuffix(t *testing.T) {
	cd := ClientDetails{Version: "myapp:1.2.3"}
	got := cd.EffectiveVersion()
	if !strings.HasPrefix(got, sdkName+"|") {
		t.Fatalf("got %q, want prefix %q|", got, sdkName)
	}
	if !strings.Contains(got, "myapp:1.2.3") {
		t.Fatalf("got %q, want suffix myapp:1.2.3", got)
	}
}

func TestClientDetails_EffectiveVersion_NoSuffix(t *testing.T) {
	cd := ClientDetails{}
	if got := cd.EffectiveVersion(); got != sdkName {
		t.Fatalf("got %q, want %q", got, sdkName)
	}
}

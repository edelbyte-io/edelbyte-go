package auth

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
)

// Proves credentials are contained, rather than proving that the surfaces
// someone thought to list do not leak.
//
// The rest of the OrgService suite is the enumerated pin: it drives known paths
// and greps the output. That is necessary, but it only covers what has already
// been imagined: patched call sites or shared helpers still leave the next
// surface one %s away from leaking.
//
// These tests are structural instead, so they fail on a leak nobody predicted.

const (
	containmentCanary    = "sat_CANARY_CONTAINMENT_00000001"
	containmentPrincipal = "prin_0197b3fd-e3b7-75da-896c-2ff7b31a5d60"
)

func containmentProviders(t *testing.T) []any {
	t.Helper()
	secretProvider, err := NewOrgServiceSharedSecretTokenProvider(OrgServiceSharedSecretConfig{
		Endpoint:         "https://orgservice.example.com/v1/auth/token",
		ServiceAccountID: containmentPrincipal,
		SharedSecret:     containmentCanary,
	})
	if err != nil {
		t.Fatalf("shared-secret provider: %v", err)
	}
	assertionProvider, err := NewOrgServiceAssertionTokenProvider(OrgServiceAssertionConfig{
		Endpoint:          "https://orgservice.example.com/v1/auth/token",
		STSIssuer:         "https://sts.svc.example.cloud/auth/aws/eu-central-1",
		ServiceAccountID:  containmentPrincipal,
		RequestCredential: containmentCanary,
		Kid:               "key-1",
		PrivateKeyPEM:     loadAssertionFixture(t).TestPrivateKeyPEM,
	})
	if err != nil {
		t.Fatalf("assertion provider: %v", err)
	}
	oidcProvider, err := NewOIDCTokenProvider("https://idp.example.com", "client", containmentCanary, nil, nil)
	if err != nil {
		t.Fatalf("oidc provider: %v", err)
	}
	awsProvider, err := NewAwsIamTokenProvider(
		"AKIAEXAMPLE", containmentCanary, containmentCanary, "us-east-1", "aud")
	if err != nil {
		t.Fatalf("aws iam provider: %v", err)
	}
	staticProvider := NewStaticTokenProvider(containmentCanary)
	return []any{secretProvider, assertionProvider, oidcProvider, awsProvider, staticProvider}
}

// TestCredentialNeverReachesAPlainStringField walks the constructed provider
// and fails if the credential is reachable as a raw string anywhere in it. A
// future field, cached header or memoised body holding the secret trips this
// without anyone writing a test for that field.
func TestCredentialNeverReachesAPlainStringField(t *testing.T) {
	for _, provider := range containmentProviders(t) {
		var offenders []string
		walkForCredential(reflect.ValueOf(provider), reflect.TypeOf(provider).String(), &offenders, 0)
		if len(offenders) > 0 {
			t.Errorf("the credential is reachable as a raw string — wrap it in secret instead:\n  %s",
				strings.Join(offenders, "\n  "))
		}
	}
}

// TestRenderingAProviderCannotEmitACredential covers what a %v in someone
// else's log statement, a debugger, and json.Marshal all do.
func TestRenderingAProviderCannotEmitACredential(t *testing.T) {
	for _, pointer := range containmentProviders(t) {
		value := reflect.ValueOf(pointer).Elem().Interface()
		type callerStruct struct{ Provider any }
		for _, provider := range []any{pointer, value, callerStruct{pointer}, callerStruct{value}} {
			// %#v ignores String; [secret] covers it with GoString.
			for _, verb := range []string{"%v", "%+v", "%s", "%#v", "%q"} {
				rendered := fmt.Sprintf(verb, provider)
				if strings.Contains(rendered, containmentCanary) {
					t.Errorf("%T rendered with %s leaked the credential: %s", provider, verb, rendered)
				}
			}
			if rendered := fmt.Sprint(provider); strings.Contains(rendered, containmentCanary) {
				t.Errorf("%T leaked the credential through fmt.Sprint: %s", provider, rendered)
			}
			encoded, err := json.Marshal(provider)
			if err == nil && strings.Contains(string(encoded), containmentCanary) {
				t.Errorf("%T leaked the credential through json.Marshal: %s", provider, encoded)
			}
			var logged bytes.Buffer
			slog.New(slog.NewTextHandler(&logged, nil)).Info("m", "provider", provider)
			slog.New(slog.NewJSONHandler(&logged, nil)).Info("m", "provider", provider)
			if strings.Contains(logged.String(), containmentCanary) {
				t.Errorf("%T leaked the credential through slog: %s", provider, logged.String())
			}
		}
	}
}

// TestRenderingAProviderCannotEmitKeyMaterial is the same class of leak as the
// credential, found by the same sweep and fixed the same way: an unexported
// ed25519.PrivateKey field printed its raw bytes under %#v. Asserted separately
// because the key is bytes, not a string, so the walker's canary search cannot
// see it.
func TestRenderingAProviderCannotEmitKeyMaterial(t *testing.T) {
	key, err := parsePKCS8Ed25519(loadAssertionFixture(t).TestPrivateKeyPEM)
	if err != nil {
		t.Fatalf("parsing the fixture key: %v", err)
	}
	// How %#v renders a byte slice's leading bytes — enough to identify the key
	// without depending on the whole rendering.
	leading := fmt.Sprintf("%#v", key)
	leading = leading[strings.Index(leading, "{")+1:]
	if comma := strings.Index(leading, ","); comma > 0 {
		leading = leading[:comma]
	}
	if leading == "" {
		t.Fatal("could not derive a key-material canary")
	}

	for _, provider := range containmentProviders(t) {
		for _, verb := range []string{"%v", "%+v", "%s", "%#v", "%q"} {
			rendered := fmt.Sprintf(verb, provider)
			if strings.Contains(rendered, leading) {
				t.Errorf("%T rendered with %s leaked key material (%s): %s", provider, verb, leading, rendered)
			}
		}
	}
}

func TestRenderingASecretEmitsAFingerprintAndNeverTheValue(t *testing.T) {
	secret, err := newDpatSecret(containmentCanary, "sharedSecret")
	if err != nil {
		t.Fatalf("newDpatSecret: %v", err)
	}
	for _, verb := range []string{"%v", "%s", "%q", "%#v", "%+v"} {
		rendered := fmt.Sprintf(verb, secret)
		if strings.Contains(rendered, containmentCanary) {
			t.Fatalf("secret rendered with %s leaked the value: %s", verb, rendered)
		}
		if !strings.Contains(rendered, "sharedSecret") {
			t.Errorf("the %s rendering must name the field, was: %s", verb, rendered)
		}
	}
	if !strings.Contains(secret.String(), secret.fingerprint()) {
		t.Errorf("the rendering must carry the fingerprint, was: %s", secret.String())
	}
	// Two providers holding different secrets must be distinguishable in a log
	// without either secret appearing — that is what makes the fingerprint worth
	// rendering at all.
	other, err := newDpatSecret(containmentCanary+"x", "sharedSecret")
	if err != nil {
		t.Fatalf("newDpatSecret: %v", err)
	}
	if secret.fingerprint() == other.fingerprint() {
		t.Error("different credentials must fingerprint differently")
	}
}

// TestTheSweepDetectsAPlantedCredential is the self-test. A structural sweep
// that cannot fail is worse than no sweep: it reports green forever while the
// invariant rots. This plants the leak the real test hunts — a raw string
// field, nested and reached through a slice — and requires the walker to find
// it.
func TestTheSweepDetectsAPlantedCredential(t *testing.T) {
	type inner struct{ cachedHeader string }
	type outer struct {
		safe   secret
		nested []inner
	}
	safe, err := newDpatSecret(containmentCanary, "sharedSecret")
	if err != nil {
		t.Fatalf("newDpatSecret: %v", err)
	}
	planted := outer{safe: safe, nested: []inner{{cachedHeader: "Bearer " + containmentCanary}}}

	var offenders []string
	walkForCredential(reflect.ValueOf(planted), "outer", &offenders, 0)
	if len(offenders) != 1 {
		t.Fatalf("expected exactly the planted leak, got: %v", offenders)
	}
	if !strings.Contains(offenders[0], "cachedHeader") {
		t.Errorf("the offender must name the leaking field, got: %s", offenders[0])
	}
}

// walkForCredential is depth-first over fields, following pointers, slices and
// maps, and reading unexported fields — which is the whole point, since every
// field holding a credential is unexported.
//
// [secret] is skipped: it holds the value, and its rendering is tested apart.
// Any other field holding the raw string is the leak.
func walkForCredential(v reflect.Value, path string, offenders *[]string, depth int) {
	if depth > 6 || !v.IsValid() {
		return
	}
	if v.Type() == reflect.TypeOf(secret{}) {
		return
	}
	switch v.Kind() {
	case reflect.String:
		if strings.Contains(v.String(), containmentCanary) {
			*offenders = append(*offenders, path+" (string)")
		}
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			walkForCredential(v.Elem(), path, offenders, depth+1)
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			walkForCredential(v.Index(i), fmt.Sprintf("%s[%d]", path, i), offenders, depth+1)
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			walkForCredential(key, path+"{key}", offenders, depth+1)
			walkForCredential(v.MapIndex(key), fmt.Sprintf("%s{%v}", path, key), offenders, depth+1)
		}
	case reflect.Struct:
		// Stop at the stdlib boundary: descending into url.URL, http.Client or
		// slog.Logger finds only their own internals.
		if pkg := v.Type().PkgPath(); pkg != "" && !strings.Contains(pkg, "edelbyte") {
			return
		}
		for i := range v.NumField() {
			walkForCredential(v.Field(i), path+"."+v.Type().Field(i).Name, offenders, depth+1)
		}
	}
}

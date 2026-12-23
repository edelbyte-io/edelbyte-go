package auth

import "strings"

// BearerChallenge is a parsed `WWW-Authenticate: Bearer` challenge.
//
// An Edelbyte cluster answers an unauthenticated request with a challenge that names both the
// metadata URL and the exact scope to request, so a client can learn the right scope without
// fetching the document:
//
//	WWW-Authenticate: Bearer realm="edelbyte", error="invalid_request",
//	  error_description="Missing Authorization header",
//	  resource_metadata="https://<cluster>/.well-known/oauth-protected-resource",
//	  scope="api://<app-id>/.default"
//
// Scope, when present, is byte-identical to the "/.default" entry of the document's
// scopes_supported and is usable verbatim. It is absent on a cluster with no Entra provider.
// ResourceMetadata always points at the root well-known URL, never the path-inserted form.
//
// ErrorDescription is free text that may echo attacker-controlled token claims. Treat it as
// untrusted: surface it, never interpret it, and never let it drive behavior. Realm is always the
// literal "edelbyte" and is diagnostic only.
type BearerChallenge struct {
	Realm            string
	Error            string
	ErrorDescription string
	ResourceMetadata string
	Scope            string
}

// ParseBearerChallenge finds and parses the Bearer challenge among the `WWW-Authenticate` header
// values of a response, reporting whether one was present.
//
// Parsing is case-insensitive on the scheme and on parameter names, order-independent, tolerant of
// unknown parameters and of unquoted token values, and unescapes RFC 7235 quoted-string escapes. A
// Bearer challenge is found even when another scheme (a proxy's `Basic`, say) appears first, in the
// same header value or in a sibling one, and another scheme's parameters are never mixed in. When no
// Bearer challenge is present the result is the zero value and false, never a partial result.
//
// Pass resp.Header.Values("WWW-Authenticate").
func ParseBearerChallenge(headerValues []string) (BearerChallenge, bool) {
	for _, value := range headerValues {
		if challenge, ok := parseBearerChallengeValue(value); ok {
			return challenge, true
		}
	}
	return BearerChallenge{}, false
}

// parseBearerChallengeValue scans one header value for a Bearer challenge and parses its parameters.
func parseBearerChallengeValue(value string) (BearerChallenge, bool) {
	i, n := 0, len(value)
	for i < n {
		switch {
		case isSeparator(value[i]):
			i++
		case value[i] == '"':
			// Skip a quoted string wholesale so a scheme name appearing inside a parameter
			// value (an error_description mentioning "Bearer", say) is not mistaken for a
			// challenge of its own.
			i = skipQuoted(value, i)
		case isTokenChar(value[i]):
			start := i
			for i < n && isTokenChar(value[i]) {
				i++
			}
			token := value[start:i]
			if next, isParam := skipParamValue(value, i); isParam {
				// A token followed by '=' is another scheme's parameter, not a scheme.
				// Skipping its value keeps a value like `realm=bearer` from being
				// mistaken for the challenge we are looking for.
				i = next
				continue
			}
			if strings.EqualFold(token, "bearer") {
				return parseChallengeParams(value, i), true
			}
			// Any other scheme: keep scanning for ours.
		default:
			i++
		}
	}
	return BearerChallenge{}, false
}

// parseChallengeParams reads `key=value` pairs starting at i, stopping at the end of the value or at
// a bare token that starts the next challenge (a scheme name is a token not followed by '=').
func parseChallengeParams(value string, i int) BearerChallenge {
	var challenge BearerChallenge
	n := len(value)
	for i < n {
		for i < n && isSeparator(value[i]) {
			i++
		}
		keyStart := i
		for i < n && isTokenChar(value[i]) {
			i++
		}
		if i == keyStart {
			// Not a token: nothing further can be a parameter of this challenge.
			return challenge
		}
		key := value[keyStart:i]

		j := i
		for j < n && (value[j] == ' ' || value[j] == '\t') {
			j++
		}
		if j >= n || value[j] != '=' {
			// A token not followed by '=' is the next challenge's scheme, so this one ends.
			return challenge
		}
		i = j + 1
		for i < n && (value[i] == ' ' || value[i] == '\t') {
			i++
		}

		var paramValue string
		if i < n && value[i] == '"' {
			paramValue, i = readQuoted(value, i)
		} else {
			start := i
			for i < n && !isSeparator(value[i]) {
				i++
			}
			paramValue = value[start:i]
		}
		challenge.assign(key, paramValue)
	}
	return challenge
}

// assign stores a recognized parameter, ignoring any other.
func (c *BearerChallenge) assign(key, value string) {
	switch strings.ToLower(key) {
	case "realm":
		c.Realm = value
	case "error":
		c.Error = value
	case "error_description":
		c.ErrorDescription = value
	case "resource_metadata":
		c.ResourceMetadata = value
	case "scope":
		c.Scope = value
	}
}

// readQuoted reads a quoted-string starting at the opening quote, unescaping RFC 7235 escapes, and
// returns the value plus the index just past the closing quote.
func readQuoted(value string, i int) (string, int) {
	i++ // opening quote
	var b strings.Builder
	n := len(value)
	for i < n {
		switch {
		case value[i] == '\\' && i+1 < n:
			b.WriteByte(value[i+1])
			i += 2
		case value[i] == '"':
			return b.String(), i + 1
		default:
			b.WriteByte(value[i])
			i++
		}
	}
	return b.String(), i
}

// skipQuoted returns the index just past the quoted-string starting at the opening quote.
func skipQuoted(value string, i int) int {
	_, next := readQuoted(value, i)
	return next
}

// skipParamValue reports whether the token that ends at i is a parameter name (a token followed by
// '='), and if so returns the index just past its value.
func skipParamValue(value string, i int) (int, bool) {
	n := len(value)
	j := i
	for j < n && (value[j] == ' ' || value[j] == '\t') {
		j++
	}
	if j >= n || value[j] != '=' {
		return i, false
	}
	j++
	for j < n && (value[j] == ' ' || value[j] == '\t') {
		j++
	}
	if j < n && value[j] == '"' {
		return skipQuoted(value, j), true
	}
	for j < n && !isSeparator(value[j]) {
		j++
	}
	return j, true
}

func isSeparator(c byte) bool { return c == ' ' || c == '\t' || c == ',' }

// isTokenChar reports whether c is an RFC 7230 tchar.
func isTokenChar(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	}
	switch c {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return false
}

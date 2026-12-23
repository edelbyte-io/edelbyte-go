package auth

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"
)

// assumedLifetime is the lifetime of an opaque token whose response states none; short, so a
// wrong guess heals quickly.
const assumedLifetime = 5 * time.Minute

// jwtSegments is the number of dot-separated segments in a signed JWT: header.payload.signature.
const jwtSegments = 3

// assumedExpiry is the expiry of a token whose response stated no lifetime: the JWT exp claim,
// else assumedLifetime from now. A nil expiry was cached forever and kept failing with 401 once
// the token expired server-side.
func assumedExpiry(token string) time.Time {
	if exp, ok := jwtExpiry(token); ok {
		return exp
	}
	return time.Now().Add(assumedLifetime)
}

// jwtExpiry reads exp without verifying the signature: it only schedules a refresh, the server
// still validates the token.
func jwtExpiry(token string) (time.Time, bool) {
	segments := strings.Split(token, ".")
	if len(segments) != jwtSegments {
		return time.Time{}, false
	}

	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(segments[1], "="))
	if err != nil {
		return time.Time{}, false
	}

	var claims struct {
		Exp *float64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp == nil {
		return time.Time{}, false
	}
	return time.Unix(int64(*claims.Exp), 0), true
}

package queryclient

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/api/failure"
	"go.edelbyte.io/sdk/internal/wire"
)

// kqlLiteral is KQL literal text the caller wrote (SetParameterLiteral), sent as given.
type kqlLiteral string

const (
	// quotedLiteralStarts are the first characters of text the engine reads as a quoted literal and unquotes.
	quotedLiteralStarts = "\"'`~@"

	// plainRealMin and plainRealMax bound the magnitudes written as a plain decimal (3.0), as Java does.
	plainRealMin = 0.001
	plainRealMax = 1e7

	tickNanos = 100 // timespan fractions are 100 ns ticks
)

// parameterLiteral is the KQL literal text a parameter value is sent as, and false when the value leaves the
// parameter out (nil). The engine reads the text as the type the query declares. A type with no literal is an error
// naming the parameter.
func parameterLiteral(name string, value any) (string, bool, error) {
	// Exact types first: time.Duration is an int64 kind and uuid.UUID an array kind.
	switch v := value.(type) {
	case nil:
		return "", false, nil
	case kqlLiteral:
		return string(v), true, nil
	case time.Time:
		return wire.KQLDateTime(v), true, nil
	case time.Duration:
		return "timespan(" + timespanText(v) + ")", true, nil
	case uuid.UUID:
		return "guid(" + v.String() + ")", true, nil
	}

	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.String:
		return stringText(rv.String()), true, nil
	case reflect.Bool:
		return strconv.FormatBool(rv.Bool()), true, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), true, nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(rv.Uint(), 10), true, nil
	case reflect.Float32:
		return realText(rv.Float(), 32), true, nil
	case reflect.Float64:
		return realText(rv.Float(), 64), true, nil
	}

	return "", false, &QueryError{
		Message: fmt.Sprintf("request rejected: query parameter %q has unsupported type %T: pass a string, an integer, "+
			"a float, a bool, a time.Time, a time.Duration or a uuid.UUID, or use SetParameterLiteral", name, value),
		origin: failure.Client,
	}
}

// stringText is s as given, or a double-quoted escaped literal when the engine would read s as a quoted literal.
func stringText(s string) string {
	if !startsAsQuotedLiteral(s) {
		return s
	}

	var b strings.Builder
	b.WriteByte('"')
	for _, c := range s {
		switch c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteRune(c)
		}
	}
	b.WriteByte('"')

	return b.String()
}

// startsAsQuotedLiteral reports text that starts as "x", 'x', @"x", a backtick or ~ literal, or one of
// those behind an H or h prefix (H"x", h@"x", h~~~x~~~).
func startsAsQuotedLiteral(s string) bool {
	if s == "" {
		return false
	}
	if strings.IndexByte(quotedLiteralStarts, s[0]) >= 0 {
		return true
	}

	return (s[0] == 'H' || s[0] == 'h') && len(s) > 1 && strings.IndexByte(quotedLiteralStarts, s[1]) >= 0
}

// realText is f as a KQL real literal. Zero and magnitudes from plainRealMin up to plainRealMax are a plain decimal that
// always has a fractional part (3.0); anything else is Go's shortest form, a plain decimal or e notation (1e+10). NaN and the infinities have no
// decimal spelling, so real(...) is the documented escape.
func realText(f float64, bits int) string {
	switch {
	case math.IsNaN(f):
		return "real(nan)"
	case math.IsInf(f, 1):
		return "real(+inf)"
	case math.IsInf(f, -1):
		return "real(-inf)"
	}

	abs := math.Abs(f)
	if abs != 0 && (abs < plainRealMin || abs >= plainRealMax) {
		return strconv.FormatFloat(f, 'g', -1, bits)
	}

	text := strconv.FormatFloat(f, 'f', -1, bits)
	if !strings.Contains(text, ".") {
		text += ".0"
	}

	return text
}

// timespanText is d as [-][days.]hh:mm:ss[.fffffff]: days only above zero, the fraction in ticks only above zero.
func timespanText(d time.Duration) string {
	u := uint64(d)
	negative := d < 0
	if negative {
		u = -u // two's complement: also right for the most negative duration
	}

	ticks := u % uint64(time.Second) / tickNanos
	secs := u / uint64(time.Second)

	var b strings.Builder
	if negative {
		b.WriteByte('-')
	}
	if days := secs / 86400; days > 0 {
		fmt.Fprintf(&b, "%d.", days)
	}
	fmt.Fprintf(&b, "%02d:%02d:%02d", secs/3600%24, secs/60%60, secs%60)
	if ticks > 0 {
		fmt.Fprintf(&b, ".%07d", ticks)
	}

	return b.String()
}

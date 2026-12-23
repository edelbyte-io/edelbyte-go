package wire

import "time"

// datetimeLayout is a datetime literal in UTC with seven fraction digits.
const datetimeLayout = "2006-01-02T15:04:05.0000000Z"

// KQLDateTime is t as a KQL datetime literal, in UTC: datetime(2026-11-26T10:00:00.0000000Z).
func KQLDateTime(t time.Time) string { return "datetime(" + t.UTC().Format(datetimeLayout) + ")" }

package wire

import (
	"encoding/json"
	"testing"
)

// Parameters and cells stay raw JSON on the wire: a plain []byte would be base64.
func TestRawJSONOnTheWire(t *testing.T) {
	params := RequestPropertiesParameters{"n": json.RawMessage(`1`), "s": json.RawMessage(`"x"`)}
	got, err := json.Marshal(params)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(got) != `{"n":1,"s":"x"}` {
		t.Errorf("parameters = %s, want raw JSON", got)
	}

	var frame V2Frame
	body := `{"FrameType":"DataTable","Rows":[[1,"a",null,{"k":[2]}]]}`
	if err := json.Unmarshal([]byte(body), &frame); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	want := []string{`1`, `"a"`, `null`, `{"k":[2]}`}
	for i, cell := range frame.Rows[0] {
		if string(cell) != want[i] {
			t.Errorf("cell %d = %s, want %s", i, cell, want[i])
		}
	}
}

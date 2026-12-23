package queryclient

import (
	"encoding/json"
	"reflect"
	"testing"

	"go.edelbyte.io/sdk/internal/wire"
)

// The public tables mirror the wire's field for field, tags included, so a field
// added on one side cannot be dropped silently by the conversion. ResultColumn is converted
// directly and needs no check: a drift there does not compile.
func TestPublicTypesMirrorTheWire(t *testing.T) {
	for _, pair := range []struct{ public, wire any }{
		{ResultTable{}, wire.ResultTable{}},
	} {
		pt, wt := reflect.TypeOf(pair.public), reflect.TypeOf(pair.wire)
		if pt.NumField() != wt.NumField() {
			t.Fatalf("%s has %d fields, %s has %d", pt, pt.NumField(), wt, wt.NumField())
		}
		for i := range pt.NumField() {
			pf, wf := pt.Field(i), wt.Field(i)
			if pf.Name != wf.Name || pf.Tag != wf.Tag || pf.Type.Kind() != wf.Type.Kind() {
				t.Errorf("%s.%s %s %q differs from %s.%s %s %q", pt, pf.Name, pf.Type, pf.Tag, wt, wf.Name, wf.Type, wf.Tag)
			}
		}
	}
}

func TestTablesFromWire(t *testing.T) {
	id := 3
	rows := [][]json.RawMessage{{json.RawMessage(`1`)}}
	raws := []wire.ResultTable{
		{TableName: "a", TableKind: "PrimaryResult", TableID: &id, Columns: []wire.ResultColumn{{ColumnName: "x", DataType: "Int64", ColumnType: "long"}}, Rows: rows},
		{TableName: "b", Columns: []wire.ResultColumn{}, Rows: [][]json.RawMessage{}},
		{TableName: "c"},
	}
	got := tablesFromWire(raws)
	want := []ResultTable{
		{TableName: "a", TableKind: TableKindPrimaryResult, TableID: &id, Columns: []ResultColumn{{ColumnName: "x", DataType: "Int64", ColumnType: "long"}}, Rows: rows},
		{TableName: "b", Columns: []ResultColumn{}, Rows: [][]json.RawMessage{}},
		{TableName: "c"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tablesFromWire = %+v, want %+v", got, want)
	}
	if &got[0].Rows[0] != &rows[0] {
		t.Error("the rows were copied, not shared")
	}
	if got[2].Columns != nil || got[2].Rows != nil {
		t.Error("a nil slice became non-nil")
	}
	if tablesFromWire(nil) != nil {
		t.Error("nil tables became non-nil")
	}
}

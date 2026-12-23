package queryclient

import (
	"encoding/json"

	"go.edelbyte.io/sdk/internal/wire"
)

// RequestOptions carries client request options that modify query execution behaviour
// (ClientRequestProperties.Options). The
// contract defines this as a free-form object, so it is a map; unknown keys are passed through
// verbatim.
type RequestOptions map[string]any

// ResultColumn describes a column of a result table. DataType is set for management results
// only.
type ResultColumn struct {
	ColumnName string `json:"ColumnName"`
	DataType   string `json:"DataType,omitempty"`
	ColumnType string `json:"ColumnType,omitempty"`
}

// ResultTable is a single rectangular result table. TableKind and TableID carry the v2 frame's
// semantic role and ordinal. A management table has no TableID, and a TableKind only when the
// answer's table of contents names one.
type ResultTable struct {
	TableName string              `json:"TableName"`
	TableKind TableKind           `json:"TableKind,omitempty"`
	TableID   *int                `json:"TableId,omitempty"`
	Columns   []ResultColumn      `json:"Columns"`
	Rows      [][]json.RawMessage `json:"Rows"`
}

// TableKind is the semantic role of a table within a result set.
type TableKind string

// Table kind values.
const (
	TableKindPrimaryResult              TableKind = "PrimaryResult"
	TableKindQueryCompletionInformation TableKind = "QueryCompletionInformation"
	TableKindQueryTraceLog              TableKind = "QueryTraceLog"
	TableKindQueryPerfLog               TableKind = "QueryPerfLog"
	TableKindQueryResult                TableKind = "QueryResult"
	TableKindQueryProperties            TableKind = "QueryProperties"
	TableKindQueryPlan                  TableKind = "QueryPlan"
	TableKindQueryStatus                TableKind = "QueryStatus"
	TableKindTableOfContents            TableKind = "TableOfContents"
	TableKindUnknown                    TableKind = "Unknown"
)

// tablesFromWire is the tables of a management answer. The rows are shared, not copied; a nil
// slice stays nil.
func tablesFromWire(raws []wire.ResultTable) []ResultTable {
	if raws == nil {
		return nil
	}
	tables := make([]ResultTable, len(raws))
	for i, t := range raws {
		var cols []ResultColumn
		if t.Columns != nil {
			cols = make([]ResultColumn, len(t.Columns))
			for j, c := range t.Columns {
				cols[j] = ResultColumn(c)
			}
		}
		tables[i] = ResultTable{
			TableName: t.TableName,
			TableKind: TableKind(t.TableKind),
			TableID:   t.TableID,
			Columns:   cols,
			Rows:      t.Rows,
		}
	}
	return tables
}

// Package wire is the hand-written HTTP client and wire types for the Edelbyte query
// (/v2/rest/query) and management (/v1/rest/mgmt) REST endpoints, shared by the query and
// ingest clients.
//
// It covers the part of the engine's REST contract that the clients use: the v2 frame-based query protocol, the v1
// table-based management protocol, the request envelopes, and the error model.
// It uses only net/http and encoding/json, like the hand-written ingest client. The query
// client has its own public copies of RequestProperties, ResultTable, ResultColumn and
// TableKind and converts at the boundary.
package wire

import "encoding/json"

// --- Request envelopes ---

// RequestPropertiesParameters carries named query parameter values, JSON-encoded.
type RequestPropertiesParameters map[string]json.RawMessage

// RequestOptions carries client request options that modify query execution
// behaviour. The contract defines this as a free-form object (additionalProperties),
// so it is modeled as a map; unknown keys are passed through verbatim.
type RequestOptions map[string]any

// RequestProperties controls how a query or command executes. Empty fields are not sent.
type RequestProperties struct {
	Options    RequestOptions              `json:"Options,omitempty"`
	Parameters RequestPropertiesParameters `json:"Parameters,omitempty"`
}

// QueryRequest is the body for POST /v2/rest/query. Dialect selects a non-default
// query-language dialect (a top-level field, never inside Properties). Empty fields are not sent.
type QueryRequest struct {
	Db         string             `json:"db,omitempty"`
	Csl        string             `json:"csl"`
	Dialect    string             `json:"dialect,omitempty"`
	Properties *RequestProperties `json:"properties,omitempty"`
}

// ManagementRequest is the body for POST /v1/rest/mgmt. Empty fields are not sent.
type ManagementRequest struct {
	Db         string             `json:"db,omitempty"`
	Csl        string             `json:"csl"`
	Properties *RequestProperties `json:"properties,omitempty"`
}

// Headers are the tracing headers of one request; an empty one is not sent. The app and user headers belong to the
// client (WithClientDetails), not to a call.
type Headers struct {
	ClientRequestID string
}

// --- v1 result model ---

// ResultColumn describes a column in a v1 result table.
type ResultColumn struct {
	ColumnName string `json:"ColumnName"`
	DataType   string `json:"DataType,omitempty"`
	ColumnType string `json:"ColumnType,omitempty"`
}

// ResultTable is a single rectangular result table. TableKind and TableID carry the
// v2 frame's semantic role and ordinal; they are empty/nil for v1 (management) tables,
// which the wire does not tag.
type ResultTable struct {
	TableName string              `json:"TableName"`
	TableKind TableKind           `json:"TableKind,omitempty"`
	TableID   *int                `json:"TableId,omitempty"`
	Columns   []ResultColumn      `json:"Columns"`
	Rows      [][]json.RawMessage `json:"Rows"`
}

// ManagementResponse is the top-level management response wrapper.
type ManagementResponse struct {
	Tables []ResultTable `json:"Tables"`
}

// --- v2 frame model ---

// FrameType is the discriminator for a v2 frame.
type FrameType string

// Frame type discriminator values.
const (
	FrameTypeDataSetHeader     FrameType = "DataSetHeader"
	FrameTypeTableHeader       FrameType = "TableHeader"
	FrameTypeTableFragment     FrameType = "TableFragment"
	FrameTypeTableProgress     FrameType = "TableProgress"
	FrameTypeTableCompletion   FrameType = "TableCompletion"
	FrameTypeDataTable         FrameType = "DataTable"
	FrameTypeDataSetCompletion FrameType = "DataSetCompletion"
)

// TableKind is the semantic role of a table within a result set, as the wire names it. The
// values are the query client's TableKind constants.
type TableKind string

// V2Column describes a column in a v2 frame.
type V2Column struct {
	ColumnName string `json:"ColumnName"`
	ColumnType string `json:"ColumnType"`
}

// V2Frame is a single frame in a v2 response stream. Inspect FrameType to
// determine which fields are populated.
type V2Frame struct {
	FrameType FrameType `json:"FrameType"`
	// TableHeader / DataTable fields.
	TableID   *int                `json:"TableId,omitempty"`
	TableKind *TableKind          `json:"TableKind,omitempty"`
	TableName *string             `json:"TableName,omitempty"`
	Columns   []V2Column          `json:"Columns,omitempty"`
	Rows      [][]json.RawMessage `json:"Rows,omitempty"`
	// DataSetCompletion fields.
	HasErrors    *bool           `json:"HasErrors,omitempty"`
	Cancelled    *bool           `json:"Cancelled,omitempty"`
	OneAPIErrors []ErrorEnvelope `json:"OneApiErrors,omitempty"`
}

// QueryResponseV2 is the ordered sequence of frames that constitute a v2 response.
type QueryResponseV2 []V2Frame

// --- Error model ---

// ErrorEnvelope is the JSON wrapper of an error inside a 200 answer.
type ErrorEnvelope struct {
	Error *ErrorDetail `json:"error,omitempty"`
}

// ErrorDetail is the structured error detail (optionally nested via innererror).
type ErrorDetail struct {
	Code       string       `json:"code"`
	Message    string       `json:"message"`
	ErrorType  string       `json:"@type,omitempty"`
	Permanent  *bool        `json:"@permanent,omitempty"`
	InnerError *ErrorDetail `json:"innererror,omitempty"`
}

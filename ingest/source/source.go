package source

import (
	"io"

	"github.com/google/uuid"
)

// IngestionFormat identifies the data format of an ingest payload.
// Only engine-supported formats are exposed; blocked formats (singlejson, apacheavro,
// sstream, orc, raw, w3clogfile) are intentionally omitted.
type IngestionFormat string

const (
	// Text / delimited formats
	IngestionFormatCSV   IngestionFormat = "csv"
	IngestionFormatTSV   IngestionFormat = "tsv"
	IngestionFormatTSVe  IngestionFormat = "tsve"
	IngestionFormatPSV   IngestionFormat = "psv"
	IngestionFormatSCSV  IngestionFormat = "scsv"
	IngestionFormatSOHSV IngestionFormat = "sohsv"
	IngestionFormatTxt   IngestionFormat = "txt"

	// JSON formats, all read alike: one object per line, or one array of objects (may be
	// pretty-printed). Pretty-printed objects outside an array ingest as all-null rows.
	IngestionFormatJSON      IngestionFormat = "json"
	IngestionFormatMultiJSON IngestionFormat = "multijson"
	IngestionFormatJSONL     IngestionFormat = "jsonl"

	// Binary formats
	IngestionFormatAvro IngestionFormat = "avro"
	// IngestionFormatBson is BSON documents, back to back, as mongodump writes them.
	IngestionFormatBson IngestionFormat = "bson"
)

// Formats the engine does not accept for stream ingestion, so the SDK has no constant for them:
// singlejson, apacheavro, sstream, orc, raw and w3clogfile. parquet is answered with 501: it is not
// supported for in-memory ingestion.

// IngestionCompression specifies the compression applied to the ingest payload.
// Snappy is intentionally omitted — the wire contract lists it but the engine rejects it.
type IngestionCompression string

const (
	// CompressionNone indicates no compression.
	CompressionNone IngestionCompression = "none"
	// CompressionGZip uses gzip compression (default for compressible formats).
	CompressionGZip IngestionCompression = "gzip"
)

// IngestionSource is the data payload for a single ingest call. Implement it to ingest from a
// source of your own; NewStreamSource and NewFileSource cover a reader and a file.
//
// The client gzips the payload unless the format is Avro or the source declares a compression.
// To declare one, also implement
//
//	DeclaredCompression() IngestionCompression
//
// The payload is then sent unchanged.
type IngestionSource interface {
	Format() IngestionFormat
	// Data opens the payload. The client closes what it returns.
	Data() (io.ReadCloser, error)
	// SourceID is the id of the source, sent as the request's id: the request's row in the ingestion
	// status is stored under it. It is also carried by an *IngestError of the source as SourceID and
	// logged as sourceId, so a failed source can be found among many.
	SourceID() uuid.UUID
}

// SourceOptions are the optional settings of a StreamSource or FileSource. The zero value takes
// every default.
type SourceOptions struct {
	// Compression is the compression the data already carries. Gzip is sent
	// unchanged; CompressionNone is gzipped by the client unless the format is Avro. Empty: none, or
	// for a FileSource the one its extension names; a value set here replaces the extension. Content
	// is not sniffed. Any other value fails the ingest call before any request.
	Compression IngestionCompression
	// SourceID is the source's id; uuid.Nil gives a random one. To look the request up later, keep
	// it, or read it from the ingest result.
	SourceID uuid.UUID
}

// base builds the fields every local source shares from opts.
func (o SourceOptions) base(format IngestionFormat, declared IngestionCompression) localBase {
	id := o.SourceID
	if id == uuid.Nil {
		id = uuid.New()
	}
	if o.Compression != "" {
		declared = o.Compression
	}
	return localBase{format: format, sourceID: id, declared: declared}
}

// localBase holds the fields common to StreamSource and FileSource.
type localBase struct {
	format   IngestionFormat
	sourceID uuid.UUID
	// declared is the compression the payload carries; empty means none.
	declared IngestionCompression
}

func (b *localBase) Format() IngestionFormat { return b.format }
func (b *localBase) SourceID() uuid.UUID     { return b.sourceID }

// DeclaredCompression is the compression the payload carries: SourceOptions.Compression, else for a
// file the one of its extension, else CompressionNone.
func (b *localBase) DeclaredCompression() IngestionCompression {
	if b.declared == "" {
		return CompressionNone
	}
	return b.declared
}

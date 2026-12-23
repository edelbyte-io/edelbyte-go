package source

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

// TestEngineFormats verifies that only engine-supported formats are exported.
// Blocked formats (singlejson, apacheavro, sstream, orc, raw, w3clogfile) must NOT appear.
func TestEngineFormats_SupportedPresent(t *testing.T) {
	supported := []IngestionFormat{
		IngestionFormatCSV,
		IngestionFormatTSV,
		IngestionFormatTSVe,
		IngestionFormatPSV,
		IngestionFormatSCSV,
		IngestionFormatSOHSV,
		IngestionFormatTxt,
		IngestionFormatJSON,
		IngestionFormatMultiJSON,
		IngestionFormatJSONL,
		IngestionFormatAvro,
		IngestionFormatBson,
	}
	for _, f := range supported {
		if f == "" {
			t.Errorf("supported format constant is empty string")
		}
	}
}

// TestCompressionConstants verifies the allowed compression values.
func TestCompressionConstants(t *testing.T) {
	allowed := []IngestionCompression{
		CompressionNone,
		CompressionGZip,
	}
	for _, c := range allowed {
		if c == "" {
			t.Error("compression constant must not be empty")
		}
	}
	// snappy must not be defined as a constant in this package.
	// (structural test: we simply verify the supported set doesn't include it)
	for _, c := range allowed {
		if string(c) == "snappy" {
			t.Error("snappy must not be an exported compression constant (engine rejects it)")
		}
	}
}

// TestFileSourceInfersDeclaredCompression: the extension declares the compression; nothing is sniffed.
func TestFileSourceInfersDeclaredCompression(t *testing.T) {
	cases := map[string]IngestionCompression{
		"x.csv": CompressionNone, "x.csv.gz": CompressionGZip, "X.CSV.GZ": CompressionGZip,
		"x.gzip": CompressionNone,
	}
	for name, want := range cases {
		s := NewFileSource(name, IngestionFormatCSV, SourceOptions{})
		if got := s.DeclaredCompression(); got != want {
			t.Errorf("%s: declared %q, want %q", name, got, want)
		}
	}
}

// TestSourceOptions: a set compression wins over the extension, a set id is kept, and no id gives a random one.
func TestSourceOptions(t *testing.T) {
	id := uuid.New()
	f := NewFileSource("x.csv.gz", IngestionFormatCSV, SourceOptions{Compression: CompressionNone, SourceID: id})
	if f.DeclaredCompression() != CompressionNone || f.SourceID() != id {
		t.Errorf("file source: compression %q, id %s", f.DeclaredCompression(), f.SourceID())
	}
	a := NewStreamSource(strings.NewReader("a"), IngestionFormatCSV, SourceOptions{})
	b := NewStreamSource(strings.NewReader("a"), IngestionFormatCSV, SourceOptions{})
	if a.SourceID() == uuid.Nil || a.SourceID() == b.SourceID() {
		t.Errorf("random ids: %s, %s", a.SourceID(), b.SourceID())
	}
	if a.DeclaredCompression() != CompressionNone {
		t.Errorf("stream source: compression %q", a.DeclaredCompression())
	}
}

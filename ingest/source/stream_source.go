package source

import "io"

// StreamSource wraps an io.Reader as an IngestionSource. The reader stays the caller's: the
// client reads it once and never closes it.
type StreamSource struct {
	localBase
	stream io.Reader
}

// NewStreamSource creates a StreamSource from an io.Reader. The client gzips the data unless the
// format is Avro. If r is already compressed, declare it, or it is compressed twice:
//
//	source.NewStreamSource(r, source.IngestionFormatCSV,
//		source.SourceOptions{Compression: source.CompressionGZip})
func NewStreamSource(r io.Reader, format IngestionFormat, opts SourceOptions) *StreamSource {
	return &StreamSource{localBase: opts.base(format, CompressionNone), stream: r}
}

// Data returns the wrapped reader. Closing the result does not close the reader.
func (s *StreamSource) Data() (io.ReadCloser, error) { return io.NopCloser(s.stream), nil }

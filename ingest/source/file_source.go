package source

import (
	"io"
	"os"
	"path/filepath"
	"strings"
)

// FileSource reads ingestion data from a file on disk. The declared compression comes from
// SourceOptions.Compression or the extension (.gz), never from the content.
type FileSource struct {
	localBase
	path string
}

// NewFileSource creates a FileSource for the given path and format. The extension .gz declares
// gzip unless SourceOptions.Compression says otherwise.
func NewFileSource(path string, format IngestionFormat, opts SourceOptions) *FileSource {
	return &FileSource{localBase: opts.base(format, declaredFromExtension(path)), path: path}
}

// Data opens the file.
func (s *FileSource) Data() (io.ReadCloser, error) {
	return os.Open(s.path)
}

func declaredFromExtension(path string) IngestionCompression {
	name := strings.ToLower(filepath.Base(path))
	switch {
	case strings.HasSuffix(name, ".gz"):
		return CompressionGZip
	}
	return CompressionNone
}

package ingestclient

import (
	"bytes"
	"io"
)

const (
	// firstChunkBytes is the first chunk's size; most bodies are small.
	firstChunkBytes = 32 << 10
	// maxChunkBytes caps a chunk, so at most this much is allocated beyond the body: a 4 MiB cap left up to 4 MiB
	// unused at the end of every body.
	maxChunkBytes = 256 << 10
)

// chunkBuffer holds a request body in chunks that are never copied as it grows. A bytes.Buffer
// doubles and copies: a 95 MiB body held about 3x its size at its peak.
//
//	[32 KiB][64 KiB] ... [4 MiB][4 MiB] --Reader--> one stream, Len bytes
type chunkBuffer struct {
	chunks [][]byte
	size   int64
}

func (b *chunkBuffer) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		if b.full() {
			b.chunks = append(b.chunks, make([]byte, 0, b.nextChunkSize()))
		}

		last := &b.chunks[len(b.chunks)-1]
		n := copy((*last)[len(*last):cap(*last)], p)
		*last = (*last)[:len(*last)+n]
		p = p[n:]
	}

	b.size += int64(written)
	return written, nil
}

// Len is the number of bytes written.
func (b *chunkBuffer) Len() int64 { return b.size }

// Reader reads the body from its start. Call it once the body is complete; each call starts over.
func (b *chunkBuffer) Reader() io.Reader {
	readers := make([]io.Reader, len(b.chunks))
	for i, chunk := range b.chunks {
		readers[i] = bytes.NewReader(chunk)
	}
	return io.MultiReader(readers...)
}

// full reports whether the last chunk has no room left, or there is none.
func (b *chunkBuffer) full() bool {
	if len(b.chunks) == 0 {
		return true
	}
	last := b.chunks[len(b.chunks)-1]
	return len(last) == cap(last)
}

// nextChunkSize doubles the last chunk's size, up to maxChunkBytes.
func (b *chunkBuffer) nextChunkSize() int {
	if len(b.chunks) == 0 {
		return firstChunkBytes
	}
	return min(2*cap(b.chunks[len(b.chunks)-1]), maxChunkBytes)
}

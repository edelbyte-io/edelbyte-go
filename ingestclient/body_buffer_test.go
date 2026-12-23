package ingestclient

import (
	"bytes"
	"io"
	"strconv"
	"testing"
)

// Writes that straddle chunk boundaries read back byte for byte, as often as asked, and the chunks hold little more
// than the body.
func TestChunkBufferRoundTrip(t *testing.T) {
	// 480 KiB + 1 is the 32, 64, 128 and 256 KiB ramp plus one byte: the last chunk is nearly all unused.
	for _, size := range []int{480<<10 + 1, 3*maxChunkBytes + 12345} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			want := make([]byte, size)
			for i := range want {
				want[i] = byte(i % 251)
			}

			var b chunkBuffer
			for rest := want; len(rest) > 0; {
				n := min(len(rest), 7919) // a prime, so writes rarely align with chunks
				_, _ = b.Write(rest[:n])
				rest = rest[n:]
			}

			if b.Len() != int64(len(want)) {
				t.Fatalf("Len = %d, want %d", b.Len(), len(want))
			}

			// The unused tail of the last chunk is memory beyond the body. 256 KiB is a literal: with a 1 MiB cap a
			// 10 MB CSV ingest allocates more than the benchmark allows.
			const tailBudget = 256 << 10
			unused := -int64(len(want))
			for _, c := range b.chunks {
				unused += int64(cap(c))
			}
			if unused > tailBudget {
				t.Errorf("chunks hold %d bytes beyond the body, want at most %d", unused, tailBudget)
			}
			for range 2 {
				got, _ := io.ReadAll(b.Reader())
				if !bytes.Equal(got, want) {
					t.Fatal("read back differs from what was written")
				}
			}
		})
	}
}

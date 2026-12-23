// Package transporttest holds the SDK's own test helpers: a cleartext HTTP/2 PING probe and a
// request-dropping HTTP/1.1 listener (Dropper), shared by the query and ingest tests.
//
// The probe is a cleartext HTTP/2 server that counts PING frames and can withhold their ack.
// Ordinary HTTP/2 servers answer PING internally.
// Clients need HTTP/2 prior knowledge. Every request gets an empty 200 after HoldResponse.
package transporttest

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"
)

// PingAck says whether the probe acknowledges a client PING.
type PingAck int

const (
	// Answer acknowledges every client PING.
	Answer PingAck = iota
	// Withhold never acknowledges a PING, so the client's ping timeout fires.
	Withhold
)

// Options configure a Probe.
type Options struct {
	HoldResponse time.Duration
	PingAck      PingAck
}

const (
	clientPrefaceSize = 24
	frameHeaderSize   = 9
	pingPayloadSize   = 8
	lenBytes          = 3
	streamIDMask      = 0x7fffffff

	typeHeaders  = 0x1
	typeSettings = 0x4
	typePing     = 0x6
	flagAck      = 0x1
	flagEndStrm  = 0x1
	flagEndHdrs  = 0x4
)

// status200 is HPACK static-table entry 8 (:status 200).
var status200 = []byte{0x88}

// Probe is a running PING probe.
type Probe struct {
	ln   net.Listener
	opts Options

	mu       sync.Mutex
	pings    []time.Time
	closedAt time.Time
	conns    []net.Conn
	accepted int
	open     int
	lastEnd  time.Time
}

// Start listens on a loopback port.
func Start(opts Options) (*Probe, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}

	p := &Probe{ln: ln, opts: opts}
	go p.accept()

	return p, nil
}

// URL is the base URL for prior-knowledge HTTP/2 clients.
func (p *Probe) URL() string { return "http://" + p.ln.Addr().String() }

// Pings returns the arrival time of each PING received (acks excluded).
func (p *Probe) Pings() []time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]time.Time(nil), p.pings...)
}

// ClosedAt is when the client closed a connection; zero if it has not.
func (p *Probe) ClosedAt() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.closedAt
}

// Accepted counts connections accepted so far.
func (p *Probe) Accepted() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.accepted
}

// Open counts connections currently open.
func (p *Probe) Open() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.open
}

// LastEnd is when the latest connection ended; zero if none has.
func (p *Probe) LastEnd() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.lastEnd
}

// Close stops the listener and drops all connections.
func (p *Probe) Close() {
	_ = p.ln.Close()

	p.mu.Lock()
	defer p.mu.Unlock()

	for _, c := range p.conns {
		_ = c.Close()
	}
}

func (p *Probe) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}

		p.mu.Lock()
		p.conns = append(p.conns, c)
		p.accepted++
		p.open++
		p.mu.Unlock()

		go p.serve(c)
	}
}

func (p *Probe) serve(c net.Conn) {
	defer c.Close()
	defer p.connEnded()

	w := &writer{c: c}
	if _, err := io.ReadFull(c, make([]byte, clientPrefaceSize)); err != nil {
		return
	}
	w.frame(typeSettings, 0, 0, nil)

	for {
		hdr := make([]byte, frameHeaderSize)
		if _, err := io.ReadFull(c, hdr); err != nil {
			p.markClosed()
			return
		}

		payload := make([]byte, int(binary.BigEndian.Uint32(append([]byte{0}, hdr[:lenBytes]...))))
		if _, err := io.ReadFull(c, payload); err != nil {
			p.markClosed()
			return
		}

		p.handle(w, hdr, payload)
	}
}

func (p *Probe) handle(w *writer, hdr, payload []byte) {
	flags := hdr[4]
	stream := binary.BigEndian.Uint32(hdr[5:]) & streamIDMask

	switch hdr[3] {
	case typeSettings:
		if flags&flagAck == 0 {
			w.frame(typeSettings, flagAck, 0, nil)
		}
	case typePing:
		if flags&flagAck != 0 {
			return
		}

		p.mu.Lock()
		p.pings = append(p.pings, time.Now())
		p.mu.Unlock()

		if p.opts.PingAck == Answer {
			w.frame(typePing, flagAck, 0, payload[:pingPayloadSize])
		}
	case typeHeaders:
		go func() {
			time.Sleep(p.opts.HoldResponse)
			w.frame(typeHeaders, flagEndHdrs|flagEndStrm, stream, status200)
		}()
	}
}

func (p *Probe) connEnded() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.open--
	p.lastEnd = time.Now()
}

func (p *Probe) markClosed() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closedAt.IsZero() {
		p.closedAt = time.Now()
	}
}

// writer serialises frames from several goroutines.
type writer struct {
	mu sync.Mutex
	c  net.Conn
}

func (w *writer) frame(typ, flags byte, stream uint32, payload []byte) {
	hdr := make([]byte, frameHeaderSize)
	n := len(payload)
	hdr[0], hdr[1], hdr[2] = byte(n>>16), byte(n>>8), byte(n)
	hdr[3], hdr[4] = typ, flags
	binary.BigEndian.PutUint32(hdr[5:], stream)

	w.mu.Lock()
	defer w.mu.Unlock()

	_, _ = w.c.Write(append(hdr, payload...))
}

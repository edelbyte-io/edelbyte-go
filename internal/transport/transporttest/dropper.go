package transporttest

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"sync/atomic"
)

// Dropper is a plain TCP listener that reads each full HTTP/1.1 request, counts it and
// closes without a response (KEEPALIVE-11: the outcome of the request is unknown).
type Dropper struct {
	ln          net.Listener
	requests    atomic.Int32
	conns       atomic.Int32
	answerFirst bool
}

// StartDropper listens on a loopback port.
func StartDropper() (*Dropper, error) { return startDropper(false) }

// StartDropperAfterFirst answers the first request with an empty keep-alive 200 and then
// drops every later request, so the second call meets a reused, now dead, pooled connection.
func StartDropperAfterFirst() (*Dropper, error) { return startDropper(true) }

func startDropper(answerFirst bool) (*Dropper, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}

	d := &Dropper{ln: ln, answerFirst: answerFirst}
	go d.accept()

	return d, nil
}

// URL is the base URL.
func (d *Dropper) URL() string { return "http://" + d.ln.Addr().String() }

// Requests is the number of full requests received.
func (d *Dropper) Requests() int { return int(d.requests.Load()) }

// Conns is the number of connections accepted, so a test can tell a reused connection from a new one.
func (d *Dropper) Conns() int { return int(d.conns.Load()) }

// Close stops the listener.
func (d *Dropper) Close() { _ = d.ln.Close() }

func (d *Dropper) accept() {
	for {
		c, err := d.ln.Accept()
		if err != nil {
			return
		}

		d.conns.Add(1)
		go d.serve(c)
	}
}

func (d *Dropper) serve(c net.Conn) {
	defer c.Close()

	r := bufio.NewReader(c)
	for {
		req, err := http.ReadRequest(r)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)

		if n := d.requests.Add(1); !d.answerFirst || n > 1 {
			return
		}
		_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
	}
}

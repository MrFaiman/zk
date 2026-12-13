package zk

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// staticHosts is a HostProvider that never touches DNS, so it can be used
// inside a synctest bubble.
type staticHosts struct{}

func (staticHosts) Init([]string) error  { return nil }
func (staticHosts) Len() int             { return 1 }
func (staticHosts) Next() (string, bool) { return "fake:2181", false }
func (staticHosts) Connected()           {}

// discardLogger drops everything.
type discardLogger struct{}

func (discardLogger) Printf(string, ...any) {}

// fakeConn is the server side of an in-memory connection to the client.
type fakeConn struct {
	net.Conn
	// n is the 1-based index of this connection.
	n int
}

// fakeDialer returns a Dialer that hands the server side of every new
// connection to handle. The connection is closed when handle returns.
func fakeDialer(handle func(c fakeConn)) Dialer {
	var n atomic.Int32
	return func(string, string, time.Duration) (net.Conn, error) {
		client, server := net.Pipe()
		fc := fakeConn{Conn: server, n: int(n.Add(1))}
		go func() {
			defer server.Close()
			handle(fc)
		}()
		return client, nil
	}
}

func (c fakeConn) readFrame() ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		return nil, err
	}
	buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
	_, err := io.ReadFull(c, buf)
	return buf, err
}

func (c fakeConn) writeFrame(payload []byte) error {
	buf := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	_, err := c.Write(append(buf, payload...))
	return err
}

func (c fakeConn) handshake() error {
	return c.handshakeWith(&connectResponse{TimeOut: 10000, SessionID: 1, Passwd: emptyPassword})
}

func (c fakeConn) handshakeWith(res *connectResponse) error {
	if _, err := c.readFrame(); err != nil {
		return err
	}
	buf := make([]byte, 256)
	n, err := encodePacket(buf, res)
	if err != nil {
		return err
	}
	return c.writeFrame(buf[:n])
}

// readRequest returns the next request that isn't a ping.
func (c fakeConn) readRequest() (requestHeader, []byte, error) {
	for {
		var hdr requestHeader
		buf, err := c.readFrame()
		if err != nil {
			return hdr, nil, err
		}
		n, err := decodePacket(buf, &hdr)
		if err != nil {
			return hdr, nil, err
		}
		if hdr.Opcode != opPing {
			return hdr, buf[n:], nil
		}
	}
}

func (c fakeConn) reply(xid int32, code ErrCode, body any) error {
	buf := make([]byte, 4096)
	n, err := encodePacket(buf, &responseHeader{Xid: xid, Zxid: 1, Err: code})
	if err != nil {
		return err
	}
	if body != nil {
		n2, err := encodePacket(buf[n:], body)
		if err != nil {
			return err
		}
		n += n2
	}
	return c.writeFrame(buf[:n])
}

// serve completes the handshake and answers every request successfully: reads
// return "ok", other bodies are left empty.
func (c fakeConn) serve() {
	if err := c.handshake(); err != nil {
		return
	}
	c.answer()
}

func (c fakeConn) answer() {
	for {
		hdr, _, err := c.readRequest()
		if err != nil {
			return
		}
		var body any
		if hdr.Opcode == opGetData {
			body = &getDataResponse{Data: []byte("ok")}
		}
		if err := c.reply(hdr.Xid, errOk, body); err != nil {
			return
		}
	}
}

// connectFake connects to a fake server; the connection is closed at the end of
// the test.
func connectFake(t *testing.T, dialer Dialer, options ...func(*Conn)) (*Conn, <-chan Event) {
	t.Helper()
	conn := func(c *Conn) {
		WithDialer(dialer)(c)
		WithHostProvider(staticHosts{})(c)
		WithLogger(discardLogger{})(c)
		for _, o := range options {
			o(c)
		}
	}
	c, events, err := Connect([]string{"fake:2181"}, 10*time.Second, conn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, events
}

// getEventually retries a Get while the client is reconnecting.
func getEventually(t *testing.T, c *Conn) {
	t.Helper()
	var err error
	for range 10 {
		var data []byte
		if data, _, err = c.Get("/x"); err == nil {
			if string(data) != "ok" {
				t.Fatalf("Get returned %q", data)
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal(fmt.Errorf("client never recovered: %w", err))
}

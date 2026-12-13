package zk

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// refusingEnsemble is a fake server that answers on the first connection. Then
// it is gone for a while, and afterwards hangs up on clients that have seen a
// zxid, like servers do whose own state is older.
type refusingEnsemble struct {
	// keepSession makes the server accept the old session later on, instead of
	// reporting it as expired.
	keepSession bool

	mu         sync.Mutex
	handshakes []connectRequest
	setWatches []setWatchesRequest
}

func (e *refusingEnsemble) handle(c fakeConn) {
	if c.n == 1 {
		if c.handshake() != nil {
			return
		}
		for range 2 {
			hdr, _, err := c.readRequest()
			if err != nil {
				return
			}
			c.reply(hdr.Xid, errOk, &getDataResponse{Data: []byte("ok")})
		}
		return
	}

	time.Sleep(100 * time.Millisecond)
	frame, err := c.readFrame()
	if err != nil {
		return
	}
	var req connectRequest
	if _, err := decodePacket(frame, &req); err != nil {
		return
	}
	e.mu.Lock()
	e.handshakes = append(e.handshakes, req)
	e.mu.Unlock()
	if req.LastZxidSeen != 0 {
		return
	}

	res := connectResponse{TimeOut: 10000, SessionID: 1, Passwd: emptyPassword}
	if req.SessionID != 0 && !e.keepSession {
		res = connectResponse{Passwd: emptyPassword} // expired
	}
	buf := make([]byte, 256)
	n, err := encodePacket(buf, &res)
	if err != nil || c.writeFrame(buf[:n]) != nil || res.SessionID == 0 {
		return
	}
	for {
		hdr, body, err := c.readRequest()
		if err != nil {
			return
		}
		var resBody any
		switch hdr.Opcode {
		case opSetWatches:
			var sw setWatchesRequest
			if _, err := decodePacket(body, &sw); err == nil {
				e.mu.Lock()
				e.setWatches = append(e.setWatches, sw)
				e.mu.Unlock()
			}
		case opGetData:
			resBody = &getDataResponse{Data: []byte("ok")}
		}
		if c.reply(hdr.Xid, errOk, resBody) != nil {
			return
		}
	}
}

// If no server knows the last zxid the client has seen, the client must not
// insist on it forever.
func TestRecoverFromLostData(t *testing.T) {
	for _, keepSession := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			server := &refusingEnsemble{keepSession: keepSession}
			c, _ := connectFake(t, fakeDialer(server.handle))
			getEventually(t, c)
			_, _, watch, err := c.GetW("/x")
			if err != nil {
				t.Fatal(err)
			}
			lost := time.Now()

			time.Sleep(9 * time.Second) // less than the session timeout
			server.mu.Lock()
			for _, h := range server.handshakes {
				if h.LastZxidSeen == 0 {
					t.Errorf("gave up on the zxid %v after losing the connection", time.Since(lost))
				}
			}
			server.mu.Unlock()

			time.Sleep(3 * time.Second)
			getEventually(t, c)

			server.mu.Lock()
			defer server.mu.Unlock()
			for _, h := range server.handshakes {
				if h.LastZxidSeen == 0 {
					if h.SessionID != 1 {
						t.Errorf("session ID is %d without trying to resume the session", h.SessionID)
					}
					break
				}
			}
			if keepSession {
				// The server would regard watches as up to date if they were
				// relative to a zxid that it has not reached yet.
				if len(server.setWatches) != 1 || server.setWatches[0].RelativeZxid != 0 {
					t.Errorf("watches not restored relative to 0: %+v", server.setWatches)
				}
			} else if ev := <-watch; !errors.Is(ev.Err, ErrSessionExpired) {
				t.Errorf("got watch event %+v, want %v", ev, ErrSessionExpired)
			}
		})
	}
}

func TestIntegration_ServerLosesData(t *testing.T) {
	ts, err := StartTestCluster(t, 1, nil, logWriter{t: t, p: "[ZKERR] "})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Stop()
	zk, _, err := ts.ConnectAllTimeout(4 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer zk.Close()
	for _, p := range []string{"/a", "/b", "/c", "/d", "/e"} {
		if _, err := zk.Create(p, nil, 0, WorldACL(PermAll)); err != nil {
			t.Fatal(err)
		}
	}

	ts.StopAllServers()
	if err := os.RemoveAll(filepath.Join(ts.Servers[0].Path, "version-2")); err != nil {
		t.Fatal(err)
	}
	if err := ts.StartAllServers(); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	for {
		exists, _, err := zk.Exists("/a")
		if err == nil {
			if exists {
				t.Error("/a still exists, the server didn't lose its data")
			}
			t.Logf("recovered after %v", time.Since(start))
			return
		}
		if time.Since(start) > 20*time.Second {
			t.Fatalf("client did not recover: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// The handshake carries the readOnly flag, or servers log a warning about old
// clients. Servers may or may not answer with one.
func TestHandshakeReadOnly(t *testing.T) {
	for _, flag := range [][]byte{nil, {0}} {
		synctest.Test(t, func(t *testing.T) {
			var frame []byte
			c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
				var err error
				if frame, err = c.readFrame(); err != nil {
					return
				}
				buf := make([]byte, 256)
				n, err := encodePacket(buf, &connectResponse{TimeOut: 10000, SessionID: 1, Passwd: emptyPassword})
				if err != nil {
					t.Error(err)
				}
				if c.writeFrame(append(buf[:n], flag...)) == nil {
					c.answer()
				}
			}))
			getEventually(t, c)
			// 4+8+4+8 for the numbers, 4+16 for the password
			if len(frame) != 45 || frame[44] != 0 {
				t.Errorf("unexpected connect request, %d bytes: %v", len(frame), frame)
			}
		})
	}
}

func TestNilLogger(t *testing.T) {
	for _, opt := range []ConnOption{WithLogger(nil), WithSlog(nil), func(c *Conn) { c.SetLogger(nil) }} {
		c := &Conn{logInfo: true}
		opt(c)
		if got := *c.logger.Load(); got != DefaultLogger {
			t.Errorf("logger is %v, want the default", got)
		}
		c.infof("logged by %s", t.Name())
	}
}

func TestFindZookeeper(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if path, skip, err := findZookeeper(dir); path != dir || skip || err != nil {
		t.Errorf("configured: got %q, %v, %v", path, skip, err)
	}
	if _, skip, err := findZookeeper(filepath.Join(dir, "missing")); skip || err == nil {
		t.Errorf("configured but missing must fail, not skip: got %v, %v", skip, err)
	}
	if _, skip, err := findZookeeper(""); !skip || err == nil {
		t.Errorf("neither configured nor present must skip: got %v, %v", skip, err)
	}
	if err := os.MkdirAll("zookeeper/bin", 0o700); err != nil {
		t.Fatal(err)
	}
	if path, skip, err := findZookeeper(""); path != "zookeeper/bin" || skip || err != nil {
		t.Errorf("default location: got %q, %v, %v", path, skip, err)
	}
}

// A server that accepts the connection but never answers the handshake must not
// hold up the client for longer than the session lives.
func TestHandshakeTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
			if c.n == 1 {
				io.Copy(io.Discard, c)
				return
			}
			c.serve()
		}))
		start := time.Now()
		getEventually(t, c)
		if d := time.Since(start); d > 10*time.Second {
			t.Errorf("first request took %v, with a session timeout of 10s", d)
		}
	})

	for recv, want := range map[time.Duration]time.Duration{
		100 * time.Millisecond: time.Second,
		time.Second:            5 * time.Second,
		20 * time.Second:       20 * time.Second,
	} {
		if got := handshakeTimeout(recv); got != want {
			t.Errorf("handshakeTimeout(%v) = %v, want %v", recv, got, want)
		}
	}
}

// resetConn reports a reset connection where the server only closed it.
type resetConn struct{ net.Conn }

func (c resetConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if errors.Is(err, io.EOF) {
		err = &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	}
	return n, err
}

// It must not matter how exactly the server's refusal reaches the client.
func TestRecoverFromLostDataAfterReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &refusingEnsemble{}
		dial := fakeDialer(server.handle)
		c, _ := connectFake(t, func(network, addr string, timeout time.Duration) (net.Conn, error) {
			conn, err := dial(network, addr, timeout)
			return resetConn{conn}, err
		})
		getEventually(t, c)
		_, _, watch, err := c.GetW("/x")
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(12 * time.Second) // more than the session timeout
		getEventually(t, c)
		if ev := <-watch; !errors.Is(ev.Err, ErrSessionExpired) {
			t.Errorf("got watch event %+v, want %v", ev, ErrSessionExpired)
		}
	})
}

func TestIsHangup(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{io.EOF, true},
		{io.ErrUnexpectedEOF, true},
		{&net.OpError{Err: syscall.ECONNRESET}, true},
		{&net.OpError{Err: os.ErrDeadlineExceeded}, false},
		{ErrSessionExpired, false},
		{ErrShortBuffer, false},
	} {
		if got := isHangup(tt.err); got != tt.want {
			t.Errorf("isHangup(%v) = %v, want %v", tt.err, got, tt.want)
		}
	}
}

// watchServer is a fake server that drops the first connection on a getACL
// request and records which watches are restored later.
type watchServer struct {
	code ErrCode // the response to setWatches

	mu       sync.Mutex
	restored []string
}

func (s *watchServer) handle(c fakeConn) {
	if c.handshake() != nil {
		return
	}
	for {
		hdr, body, err := c.readRequest()
		if err != nil || (hdr.Opcode == opGetAcl && c.n == 1) {
			return
		}
		code := ErrCode(errOk)
		switch hdr.Opcode {
		case opSetWatches:
			var sw setWatchesRequest
			if _, err := decodePacket(body, &sw); err != nil {
				return
			}
			s.mu.Lock()
			s.restored = append(s.restored, sw.DataWatches...)
			s.mu.Unlock()
			code = s.code
		}
		if c.reply(hdr.Xid, code, &getDataResponse{Data: []byte("ok")}) != nil {
			return
		}
	}
}

// reconnectWithWatches sets n data watches and then loses the connection once.
func (s *watchServer) reconnectWithWatches(t *testing.T, n int, options ...func(*Conn)) []<-chan Event {
	t.Helper()
	c, _ := connectFake(t, fakeDialer(s.handle), options...)
	var watches []<-chan Event
	for i := range n {
		_, _, watch, err := c.GetW(fmt.Sprintf("/%060d", i))
		if err != nil {
			t.Fatal(err)
		}
		watches = append(watches, watch)
	}
	c.GetACL("/")
	time.Sleep(5 * time.Second)
	getEventually(t, c)
	return watches
}

// All watches used to be lost if they didn't fit into the send buffer at once.
func TestRestoreWatchesWithSmallBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var server watchServer
		watches := server.reconnectWithWatches(t, 100, WithMaxConnBufferSize(1024))
		server.mu.Lock()
		defer server.mu.Unlock()
		if len(server.restored) != len(watches) {
			t.Errorf("%d of %d watches restored", len(server.restored), len(watches))
		}
	})
}

// Owners of watches that can't be restored must hear about it.
func TestRestoreWatchesFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := watchServer{code: errNoAuth}
		// Several requests, to see that the first failure isn't the end.
		watches := server.reconnectWithWatches(t, 20, WithMaxConnBufferSize(512))
		for i, watch := range watches {
			select {
			case ev := <-watch:
				if ev.Type != EventNotWatching || !errors.Is(ev.Err, ErrNoAuth) {
					t.Errorf("watch %d: unexpected event %+v", i, ev)
				}
			default:
				t.Errorf("watch %d: not told", i)
			}
		}
	})
}

package zk

import (
	"encoding/binary"
	"errors"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// failingWriteConn fails every write after the first ok ones.
type failingWriteConn struct {
	net.Conn
	mu sync.Mutex
	ok int
}

func (c *failingWriteConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ok == 0 {
		return 0, errors.New("injected write failure")
	}
	c.ok--
	return c.Conn.Write(b)
}

// A failed write while re-sending credentials used to deliver two responses to
// a channel with room for one, blocking forever with requestsLock held.
func TestReauthWriteFailureDoesNotDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pipe := fakeDialer(func(c fakeConn) {
			if c.n != 1 {
				c.serve()
				return
			}
			// Accept the credentials, then drop the connection.
			if c.handshake() != nil {
				return
			}
			if hdr, _, err := c.readRequest(); err == nil {
				c.reply(hdr.Xid, errOk, nil)
			}
		})
		dials := 0
		dialer := func(network, addr string, timeout time.Duration) (net.Conn, error) {
			dials++
			conn, err := pipe(network, addr, timeout)
			if dials == 2 {
				// Let the handshake through and fail the credentials.
				conn = &failingWriteConn{Conn: conn, ok: 1}
			}
			return conn, err
		}

		c, _ := connectFake(t, dialer)
		if err := c.AddAuth("digest", []byte("user:password")); err != nil {
			t.Fatal(err)
		}
		getEventually(t, c)
	})
}

// Malformed frames must drop the connection rather than crash the process.
func TestMalformedFrames(t *testing.T) {
	frame := func(parts ...uint32) (b []byte) {
		for _, p := range parts {
			b = binary.BigEndian.AppendUint32(b, p)
		}
		return b
	}
	tests := map[string][]byte{
		"short watcher event": frame(4, 0xffffffff),
		"empty":               frame(0),
		"negative length":     frame(0xffffffff),
		"header only event":   frame(16, 0xffffffff, 0, 0, 0),
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
					if c.n != 1 {
						c.serve()
						return
					}
					if c.handshake() == nil {
						c.Write(raw)
						c.readFrame() // wait for the client to hang up
					}
				}))
				time.Sleep(time.Second)
				getEventually(t, c)
			})
		})
	}
}

// The recovery path has to cope with foreign names that merely start with the
// protected prefix, and with nodes directly below the root.
func TestCreateProtectedRecovery(t *testing.T) {
	for _, dir := range []string{"", "/dir"} {
		t.Run("in "+dir+"/", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var created string
				c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
					if c.handshake() != nil {
						return
					}
					hdr, body, err := c.readRequest()
					if err != nil {
						return
					}
					if c.n == 1 {
						// "Crash" after creating the node.
						var req CreateRequest
						if _, err := decodePacket(body, &req); err != nil {
							t.Errorf("decoding create: %v", err)
						}
						created = req.Path + "0000000007"
						return
					}
					var req getChildren2Request
					if _, err := decodePacket(body, &req); err != nil {
						t.Errorf("decoding getChildren2: %v", err)
					}
					if want := max(dir, "/"); req.Path != want {
						t.Errorf("listed %q, want %q", req.Path, want)
					}
					c.reply(hdr.Xid, errOk, &getChildren2Response{
						Children: []string{"_c_short", strings.TrimPrefix(created, dir+"/")},
					})
					c.answer()
				}))

				got, err := c.CreateProtectedEphemeralSequential(dir+"/lock-", nil, WorldACL(PermAll))
				if err != nil {
					t.Fatal(err)
				}
				if got != created {
					t.Errorf("got %q, want %q", got, created)
				}
			})
		})
	}
}

// The event callback must run without watchersLock held.
func TestEventCallbackMayTouchWatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		called := false
		var c *Conn
		c = &Conn{
			watchers: make(map[watchPathType][]chan Event),
			eventCallback: func(Event) {
				called = true
				c.addWatcher("/b", watchTypeData)
			},
		}
		ch := c.addWatcher("/a", watchTypeData)
		c.invalidateWatches(ErrSessionExpired)
		if !called {
			t.Error("callback was not called")
		}
		if ev := <-ch; ev.Err != ErrSessionExpired || ev.Path != "/a" {
			t.Errorf("unexpected event %+v", ev)
		}
	})
}

// Once Close returns, the client's goroutines are gone and the event channel is
// closed.
func TestCloseWaitsForShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, events := connectFake(t, fakeDialer(fakeConn.serve))
		getEventually(t, c)
		c.Close()
		for {
			select {
			case _, ok := <-events:
				if !ok {
					return
				}
			default:
				t.Fatal("event channel still open after Close")
			}
		}
	})
}

// Requests that race with reconnects, watch resets and SetLogger. Only
// interesting with -race.
func TestReconnectRaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
			if c.handshake() != nil {
				return
			}
			for range 3 {
				hdr, _, err := c.readRequest()
				if err != nil {
					return
				}
				var body any
				if hdr.Opcode == opGetData {
					body = &getDataResponse{Data: []byte("ok")}
				}
				if c.reply(hdr.Xid, errOk, body) != nil {
					return
				}
			}
		}))
		c.AddAuth("digest", []byte("user:password"))
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for range 50 {
					c.GetW("/x")
					c.SetLogger(discardLogger{})
				}
			})
		}
		wg.Wait()
	})
}

// A timeout that isn't positive used to crash the process in the send loop.
func TestInvalidGrantedTimeout(t *testing.T) {
	for _, timeout := range []int32{0, -1} {
		synctest.Test(t, func(t *testing.T) {
			c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
				if c.n > 1 {
					c.serve()
					return
				}
				if c.handshakeWith(&connectResponse{TimeOut: timeout, SessionID: 2, Passwd: emptyPassword}) == nil {
					c.answer()
				}
			}))
			getEventually(t, c)
			if id := c.SessionID(); id != 1 {
				t.Errorf("session ID is %d, want that of the valid session", id)
			}
		})
	}
}

func TestConnectInvalidArguments(t *testing.T) {
	tests := []struct {
		name    string
		timeout time.Duration
		option  ConnOption
	}{
		{"zero timeout", 0, WithLogInfo(false)},
		{"negative timeout", -time.Second, WithLogInfo(false)},
		{"too short timeout", time.Microsecond, WithLogInfo(false)},
		{"no buffer", time.Second, WithMaxConnBufferSize(0)},
		{"negative buffer", time.Second, WithMaxConnBufferSize(-1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _, err := Connect([]string{"fake:2181"}, tt.timeout, tt.option,
				WithDialer(fakeDialer(fakeConn.serve)), WithHostProvider(staticHosts{}), WithLogger(discardLogger{}))
			if err == nil {
				c.Close()
				t.Error("Connect accepted it")
			}
		})
	}
}

// More milliseconds than fit into the protocol's field used to wrap around.
func TestHugeSessionTimeout(t *testing.T) {
	got := make(chan int32, 1)
	c, _, err := Connect([]string{"fake:2181"}, 30*24*time.Hour,
		WithHostProvider(staticHosts{}), WithLogger(discardLogger{}),
		WithDialer(fakeDialer(func(c fakeConn) {
			var req connectRequest
			if frame, err := c.readFrame(); err == nil {
				decodePacket(frame, &req)
			}
			select {
			case got <- req.TimeOut:
			default:
			}
		})))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if timeout := <-got; timeout != math.MaxInt32 {
		t.Errorf("asked for a timeout of %d ms, want %d", timeout, math.MaxInt32)
	}
}

// With several servers there used to be no pause at all between attempts if every
// server accepts the session and then drops it.
func TestNoReconnectStorm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var healthy atomic.Bool
		var dials atomic.Int32
		connectFake(t, fakeDialer(func(c fakeConn) {
			dials.Add(1)
			if c.handshake() == nil && healthy.Load() {
				c.SetReadDeadline(time.Now().Add(2 * time.Second))
				c.readRequest()
			}
		}))
		time.Sleep(10 * time.Second)
		if n := dials.Load(); n < 10 || n > 30 {
			t.Errorf("%d connections in 10 s", n)
		}

		// A server that worked for a while is replaced right away.
		healthy.Store(true)
		time.Sleep(5 * time.Second)
		dials.Store(0)
		time.Sleep(20 * time.Second)
		if n := dials.Load(); n != 10 {
			t.Errorf("%d connections in 20 s that last 2 s each", n)
		}
	})
}

// Callers have to be able to tell that the connection is the problem.
func TestWriteFailureIsConnectionClosed(t *testing.T) {
	dial := fakeDialer(fakeConn.serve)
	c, _ := connectFake(t, func(network, addr string, timeout time.Duration) (net.Conn, error) {
		conn, err := dial(network, addr, timeout)
		return &failingWriteConn{Conn: conn, ok: 1}, err // only the handshake
	})
	children, stat, err := c.Children("/x")
	if !errors.Is(err, ErrConnectionClosed) || !strings.Contains(err.Error(), "injected write failure") {
		t.Errorf("got error %v, want %v with the cause", err, ErrConnectionClosed)
	}
	if children != nil || stat != nil {
		t.Errorf("got a result without a response: %v, %v", children, stat)
	}
}

func TestExistsFailure(t *testing.T) {
	c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
		if c.handshake() != nil {
			return
		}
		for {
			hdr, _, err := c.readRequest()
			if err != nil || c.reply(hdr.Xid, errNoAuth, nil) != nil {
				return
			}
		}
	}))
	if exists, _, err := c.Exists("/x"); exists || !errors.Is(err, ErrNoAuth) {
		t.Errorf("got %v, %v, want false, %v", exists, err, ErrNoAuth)
	}
}

func TestAddAuthRemembersOnce(t *testing.T) {
	c, _ := connectFake(t, fakeDialer(fakeConn.serve))
	auth := []byte("user:password")
	for range 3 {
		if err := c.AddAuth("digest", auth); err != nil {
			t.Fatal(err)
		}
	}
	clear(auth)
	if err := c.AddAuth("digest", []byte("other:password")); err != nil {
		t.Fatal(err)
	}
	c.credsMu.Lock()
	defer c.credsMu.Unlock()
	if len(c.creds) != 2 || string(c.creds[0].auth) != "user:password" {
		t.Errorf("remembered %q", c.creds)
	}
}

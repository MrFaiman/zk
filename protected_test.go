package zk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// laggingServer is a fake server for nodes below /l. It accepts the first create
// request, but hangs up instead of replying. From then on it behaves like a server
// that hasn't heard of that node, until it is asked to sync or catches up by itself
// after the first listing.
type laggingServer struct {
	mu      sync.Mutex
	nodes   []string // names, in the order of their creation
	created int
	synced  bool
}

func (s *laggingServer) handle(c fakeConn) {
	if c.handshake() != nil {
		return
	}
	for {
		hdr, body, err := c.readRequest()
		if err != nil || !s.answer(c, hdr, body) {
			return
		}
	}
}

func (s *laggingServer) answer(c fakeConn, hdr requestHeader, body []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	code, res := ErrCode(errOk), any(nil)
	switch hdr.Opcode {
	case opCreate, opCreate2:
		var req CreateRequest
		if _, err := decodePacket(body, &req); err != nil {
			return false
		}
		s.created++
		path := req.Path + "000000000" + string(rune('0'+s.created))
		s.nodes = append(s.nodes, strings.TrimPrefix(path, "/l/"))
		if s.created == 1 {
			return false
		}
		res = &createResponse{Path: path}
	case opSync:
		s.synced = true
		res = &syncResponse{Path: "/l"}
	case opGetChildren2:
		children := &getChildren2Response{Children: s.nodes}
		if !s.synced {
			children.Children = s.nodes[1:]
			s.synced = true
		}
		res = children
	case opDelete:
		var req DeleteRequest
		if _, err := decodePacket(body, &req); err != nil {
			return false
		}
		i := slices.Index(s.nodes, strings.TrimPrefix(req.Path, "/l/"))
		if i < 0 {
			code = errNoNode
		} else {
			s.nodes = slices.Delete(s.nodes, i, i+1)
		}
	case opGetData:
		res = &getDataResponse{}
	}
	return c.reply(hdr.Xid, code, res) == nil
}

// A lock must not end up waiting for a node of its own that it doesn't know about.
func TestLockOnLaggingServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var server laggingServer
		c, _ := connectFake(t, fakeDialer(server.handle))
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		l := NewLock(c, "/l", nil)
		if err := l.LockContext(ctx); err != nil {
			t.Errorf("nobody else wants the lock, but Lock failed: %v", err)
		}
		server.mu.Lock()
		defer server.mu.Unlock()
		if server.created != 1 {
			t.Errorf("created %d nodes, want 1", server.created)
		}
	})
}

// Cleaning up must not mistake a server that lags behind for a job done.
func TestAbandonOnLaggingServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var server laggingServer
		c, _ := connectFake(t, func() Dialer {
			dial := fakeDialer(server.handle)
			first := true
			return func(network, address string, timeout time.Duration) (conn net.Conn, err error) {
				if !first {
					time.Sleep(2 * time.Second) // so that ctx is done before the client is back
				}
				first = false
				return dial(network, address, timeout)
			}
		}())
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := c.CreateProtectedEphemeralSequentialContext(ctx, "/l/lock-", nil, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
		}
		time.Sleep(5 * time.Second)
		server.mu.Lock()
		defer server.mu.Unlock()
		if server.created != 1 || len(server.nodes) != 0 {
			t.Errorf("%d nodes created, left behind: %q", server.created, server.nodes)
		}
	})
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
					if hdr.Opcode != opSync {
						t.Errorf("listed the nodes without a sync: opcode %d", hdr.Opcode)
					}
					c.reply(hdr.Xid, errOk, &syncResponse{Path: max(dir, "/")})
					if hdr, body, err = c.readRequest(); err != nil {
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

// deleteServer answers delete requests with the given codes, one after the other,
// and everything else with success. It records all requests.
type deleteServer struct {
	mu       sync.Mutex
	codes    []ErrCode
	requests []string
}

func (s *deleteServer) handle(c fakeConn) {
	if c.handshake() == nil {
		s.answer(c)
	}
}

func (s *deleteServer) answer(c fakeConn) {
	for {
		hdr, body, err := c.readRequest()
		if err != nil {
			return
		}
		code, request := ErrCode(errOk), fmt.Sprintf("opcode %d", hdr.Opcode)
		s.mu.Lock()
		if hdr.Opcode == opDelete {
			var req DeleteRequest
			if _, err := decodePacket(body, &req); err == nil {
				request = "delete " + req.Path
			}
			if len(s.codes) > 0 {
				code, s.codes = s.codes[0], s.codes[1:]
			}
		}
		s.requests = append(s.requests, request)
		s.mu.Unlock()
		if c.reply(hdr.Xid, code, nil) != nil {
			return
		}
	}
}

// If the path is known, abandoning a node takes no search, and goes on until the
// node is gone or there is no hope.
func TestAbandonKnownNode(t *testing.T) {
	for _, tt := range []struct {
		name  string
		codes []ErrCode
		want  int
	}{
		{"success", nil, 1},
		{"already gone", []ErrCode{errNoNode}, 1},
		{"not allowed", []ErrCode{errNoAuth}, 1},
		{"temporary failures", []ErrCode{errOperationTimeout, errOperationTimeout}, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := deleteServer{codes: tt.codes}
				c, _ := connectFake(t, fakeDialer(server.handle))
				getSession(t, c)
				n := &protectedNode{c: c, dir: "/l", prefix: "x-", path: "/l/x-0000000001"}
				n.abandon()
				time.Sleep(5 * time.Second)

				server.mu.Lock()
				defer server.mu.Unlock()
				if want := slices.Repeat([]string{"delete " + n.path}, tt.want); !slices.Equal(server.requests, want) {
					t.Errorf("got requests %q, want %q", server.requests, want)
				}
			})
		})
	}
}

// getSession waits until c has a session.
func getSession(t *testing.T, c *Conn) {
	t.Helper()
	for start := time.Now(); c.State() != StateHasSession; time.Sleep(time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("no session")
		}
	}
}

// The session, and the node with it, can survive for longer than its timeout if all
// servers were down. Only a new session proves that the node is gone.
func TestAbandonGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := deleteServer{codes: slices.Repeat([]ErrCode{errOperationTimeout}, 1000)}
		expire := make(chan struct{})
		c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
			switch c.n {
			case 1:
				go func() {
					<-expire
					c.Close()
				}()
				server.handle(c)
			case 2:
				c.handshakeWith(&connectResponse{Passwd: emptyPassword})
			default:
				if c.handshakeWith(&connectResponse{TimeOut: 10000, SessionID: 2, Passwd: emptyPassword}) == nil {
					server.answer(c)
				}
			}
		}))
		getSession(t, c)
		(&protectedNode{c: c, dir: "/l", path: "/l/x"}).abandon()
		count := func() int {
			server.mu.Lock()
			defer server.mu.Unlock()
			return len(server.requests)
		}
		time.Sleep(time.Minute) // the session timeout is 10 s
		before := count()
		time.Sleep(time.Minute)
		if after := count(); before < 10 || after-before < 10 {
			t.Errorf("%d attempts in the first minute, %d in the second", before, after-before)
		}

		close(expire)
		time.Sleep(10 * time.Second)
		before = count()
		time.Sleep(time.Minute)
		if after := count(); after != before {
			t.Errorf("%d attempts in a new session", after-before)
		}
	})
}

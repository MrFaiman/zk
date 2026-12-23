package zk

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// lockServer is a fake server for a single lock at /l.
type lockServer struct {
	mu        sync.Mutex
	seq       string
	nodes     []string // names of the nodes in line
	noParent  int      // so many attempts to create a lock node fail with ErrNoNode
	forbidden string   // a path that may not be read
	created   []string // paths of all other nodes that were created

	// called when a lock node was created
	beforeReply func()
	afterReply  func(fakeConn)
}

func (s *lockServer) handle(c fakeConn) {
	if c.handshake() == nil {
		s.answer(c)
	}
}

func (s *lockServer) answer(c fakeConn) {
	for {
		hdr, body, err := c.readRequest()
		if err != nil {
			return
		}
		code, res, isLockNode := s.process(hdr, body)
		if isLockNode && s.beforeReply != nil {
			s.beforeReply()
		}
		if c.reply(hdr.Xid, code, res) != nil {
			return
		}
		if isLockNode && s.afterReply != nil {
			s.afterReply(c)
		}
	}
}

func (s *lockServer) process(hdr requestHeader, body []byte) (code ErrCode, res any, isLockNode bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch hdr.Opcode {
	case opCreate:
		var req CreateRequest
		decodePacket(body, &req)
		if req.Flags != FlagEphemeralSequential {
			s.created = append(s.created, req.Path)
			return errOk, &createResponse{Path: req.Path}, false
		}
		if s.noParent > 0 {
			s.noParent--
			return errNoNode, nil, false
		}
		path := req.Path + s.seq
		s.nodes = append(s.nodes, path[strings.LastIndex(path, "/")+1:])
		return errOk, &createResponse{Path: path}, true
	case opExists:
		var req existsRequest
		decodePacket(body, &req)
		if req.Path == s.forbidden {
			return errNoAuth, nil, false
		}
		return errNoNode, nil, false
	case opSync:
		return errOk, &syncResponse{Path: "/l"}, false
	case opGetChildren2:
		return errOk, &getChildren2Response{Children: slices.Clone(s.nodes)}, false
	case opGetData:
		return errOk, &getDataResponse{}, false
	case opDelete:
		var req DeleteRequest
		decodePacket(body, &req)
		n := len(s.nodes)
		s.nodes = slices.DeleteFunc(s.nodes, func(name string) bool { return "/l/"+name == req.Path })
		if len(s.nodes) == n {
			return errNoNode, nil, false
		}
	}
	return errOk, nil, false
}

// A lock must not be granted if its node has vanished, since others can get it then.
func TestLockNodeVanished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := lockServer{seq: "0000000005"}
		server.beforeReply = func() {
			server.mu.Lock()
			defer server.mu.Unlock()
			server.nodes = []string{"x-lock-0000000006"}
		}
		c, _ := connectFake(t, fakeDialer(server.handle))
		l := NewLock(c, "/l", nil)
		if err := l.Lock(); !errors.Is(err, ErrNoNode) {
			t.Errorf("got error %v, want %v", err, ErrNoNode)
		}
		if err := l.Unlock(); !errors.Is(err, ErrNotLocked) {
			t.Errorf("Unlock returned %v, want %v", err, ErrNotLocked)
		}
	})
}

// The same if the session expires right after the node was created. Requests that
// are waiting to be sent then go out in the next session.
func TestLockSessionExpires(t *testing.T) {
	for range 50 { // it depends on the scheduler what happens first
		synctest.Test(t, func(t *testing.T) {
			server := lockServer{seq: "0000000005", afterReply: func(c fakeConn) {
				if c.n == 1 {
					c.Close()
				}
			}}
			c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
				switch c.n {
				case 1:
					server.handle(c)
				case 2:
					server.mu.Lock()
					server.nodes = []string{"x-lock-0000000006"}
					server.mu.Unlock()
					c.handshakeWith(&connectResponse{Passwd: emptyPassword})
				default:
					if c.handshakeWith(&connectResponse{TimeOut: 10000, SessionID: 2, Passwd: emptyPassword}) == nil {
						server.answer(c)
					}
				}
			}))
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			l := NewLock(c, "/l", nil)
			if err := l.LockContext(ctx); err == nil {
				t.Fatalf("got the lock with node %q, but in line are %q", l.node.path, server.nodes)
			}
		})
	}
}

// Somebody else may keep deleting the parent. That used to cause a panic.
func TestLockParentKeepsVanishing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := lockServer{seq: "0000000005", noParent: 3}
		c, _ := connectFake(t, fakeDialer(server.handle))
		l := NewLock(c, "/l", nil)
		if err := l.Lock(); !errors.Is(err, ErrNoNode) {
			t.Errorf("got error %v, want %v", err, ErrNoNode)
		}
		if err := l.Lock(); err != nil {
			t.Errorf("trying again: %v", err)
		}
	})
}

// Creating nodes below a node doesn't take permission to read it.
func TestLockParentNotReadable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := lockServer{seq: "0000000005", noParent: 1, forbidden: "/secret"}
		c, _ := connectFake(t, fakeDialer(server.handle))
		// The fake server lists all nodes for any path.
		if err := NewLock(c, "/secret/l", nil).Lock(); err != nil {
			t.Error(err)
		}
		if want := []string{"/secret/l"}; !slices.Equal(server.created, want) {
			t.Errorf("created %q, want %q", server.created, want)
		}
	})
}

func TestLockInvalidPath(t *testing.T) {
	c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
		if c.handshake() != nil {
			return
		}
		if hdr, _, err := c.readRequest(); err == nil && hdr.Opcode != opClose {
			t.Errorf("sent a request with opcode %d", hdr.Opcode)
		}
	}))
	for _, path := range []string{"", "/", "l", "/l/"} {
		if err := NewLock(c, path, nil).Lock(); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("%q: got error %v, want %v", path, err, ErrInvalidPath)
		}
	}
}

package zk

import (
	"context"
	"errors"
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

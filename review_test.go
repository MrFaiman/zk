package zk

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// changedNodesServer is a fake server for which all nodes change while the client is
// away after its first connection, which ends on a getACL request. The second
// connection ends after the first reply.
type changedNodesServer struct {
	mu       sync.Mutex
	restores []string // what the client asked for
}

func (s *changedNodesServer) handle(c fakeConn) {
	const before, change, after = 10, 50, 100
	if c.handshake() != nil {
		return
	}
	send := func(hdr responseHeader, body any) error {
		buf := make([]byte, 1024)
		n, _ := encodePacket(buf, &hdr)
		n2, _ := encodePacket(buf[n:], body)
		return c.writeFrame(buf[:n+n2])
	}
	zxid := int64(before)
	if c.n > 1 {
		zxid = after
	}
	for {
		hdr, body, err := c.readRequest()
		if err != nil || (c.n == 1 && hdr.Opcode == opGetAcl) {
			return
		}
		if hdr.Opcode == opSetWatches {
			var req setWatchesRequest
			decodePacket(body, &req)
			s.mu.Lock()
			s.restores = append(s.restores, fmt.Sprintf("connection %d: %d since %d", c.n, len(req.DataWatches), req.RelativeZxid))
			s.mu.Unlock()
			if req.RelativeZxid < change {
				for _, path := range req.DataWatches {
					send(responseHeader{Xid: -1, Zxid: -1}, &watcherEvent{Type: EventNodeDataChanged, State: StateSyncConnected, Path: path})
				}
			}
		}
		if send(responseHeader{Xid: hdr.Xid, Zxid: zxid}, &getDataResponse{Data: []byte("ok")}) != nil || c.n == 2 {
			return
		}
	}
}

func (s *changedNodesServer) checkDelivered(t *testing.T, watches []<-chan Event) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, watch := range watches {
		if ev, waiting := pending(watch); waiting || ev.Type != EventNodeDataChanged {
			t.Errorf("watch %d missed the change; restored were %q", i, s.restores)
		}
	}
}

// The connection drops when only some watches are restored.
func TestRestoreWatchesCutShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var server changedNodesServer
		c, _ := connectFake(t, fakeDialer(server.handle), WithMaxConnBufferSize(512))
		var watches []<-chan Event
		for i := range 10 {
			_, _, watch, err := c.GetW(fmt.Sprintf("/%060d", i))
			if err != nil {
				t.Fatal(err)
			}
			watches = append(watches, watch)
		}
		c.GetACL("/")
		time.Sleep(time.Minute)
		server.checkDelivered(t, watches)
	})
}

// The connection drops when the server has only answered another request that was
// ahead in the queue.
func TestRestoreWatchesAfterOtherRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var server changedNodesServer
		latch := make(chan struct{})
		c, _ := connectFake(t, fakeDialer(server.handle), func(c *Conn) { c.reconnectLatch = latch })
		_, _, watch, err := c.GetW("/w")
		if err != nil {
			t.Fatal(err)
		}
		c.GetACL("/")
		synctest.Wait()
		go c.Get("/other")
		synctest.Wait()
		close(latch)
		time.Sleep(time.Minute)
		server.checkDelivered(t, []<-chan Event{watch})
	})
}

// If credentials are rejected on reconnect, requests must not wait forever, and
// watches must survive in case it was temporary.
func TestRejectedCredentials(t *testing.T) {
	for _, delay := range []time.Duration{0, 20 * time.Millisecond} { // until the server hangs up
		synctest.Test(t, func(t *testing.T) {
			var mu sync.Mutex
			var states []State
			drop := make(chan struct{})
			var recovered atomic.Bool
			c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
				if c.handshake() != nil {
					return
				}
				if c.n == 1 {
					go func() {
						<-drop
						c.Close()
					}()
				}
				for {
					hdr, _, err := c.readRequest()
					if err != nil {
						return
					}
					if hdr.Opcode == opSetAuth && c.n > 1 && !recovered.Load() {
						c.reply(hdr.Xid, errAuthFailed, nil)
						time.Sleep(delay)
						return
					}
					c.reply(hdr.Xid, errOk, &getDataResponse{Data: []byte("ok")})
				}
			}), WithEventCallback(func(ev Event) {
				mu.Lock()
				defer mu.Unlock()
				states = append(states, ev.State)
			}))
			if err := c.AddAuth("token", []byte("x")); err != nil {
				t.Fatal(err)
			}
			_, _, watch, err := c.GetW("/w")
			if err != nil {
				t.Fatal(err)
			}
			close(drop)
			synctest.Wait()

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if _, _, err := c.GetContext(ctx, "/x"); !errors.Is(err, ErrAuthFailed) {
				t.Errorf("got error %v, want %v", err, ErrAuthFailed)
			}
			time.Sleep(time.Minute)
			mu.Lock()
			if !slices.Contains(states, StateAuthFailed) {
				t.Errorf("no %v among %v", StateAuthFailed, states)
			}
			mu.Unlock()
			if ev, waiting := pending(watch); !waiting {
				t.Errorf("watch ended: %+v", ev)
			}

			recovered.Store(true)
			time.Sleep(5 * time.Second)
			getEventually(t, c)
		})
	}
}

// slowPacket is a request that takes its time to be encoded.
type slowPacket struct{ encoding, proceed chan struct{} }

func (p *slowPacket) Encode(buf []byte) (int, error) {
	close(p.encoding)
	<-p.proceed
	return 0, nil
}

func (p *slowPacket) Decode([]byte) (int, error) { return 0, nil }

// Once the caller has given up it may reuse its data, so a request that was being
// encoded at that time must not be sent.
func TestGiveUpWhileEncoding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var opcodes []int32
		c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
			if c.handshake() != nil {
				return
			}
			for {
				hdr, _, err := c.readRequest()
				if err != nil {
					return
				}
				mu.Lock()
				opcodes = append(opcodes, hdr.Opcode)
				mu.Unlock()
				c.reply(hdr.Xid, errOk, &getDataResponse{Data: []byte("ok")})
			}
		}))
		ctx, cancel := context.WithCancel(t.Context())
		packet := &slowPacket{make(chan struct{}), make(chan struct{})}
		go func() {
			<-packet.encoding
			cancel()
			synctest.Wait()
			close(packet.proceed)
		}()
		if _, err := c.request(ctx, opSetData, packet, &setDataResponse{}, nil); !errors.Is(err, context.Canceled) {
			t.Errorf("got error %v, want %v", err, context.Canceled)
		}
		getEventually(t, c)
		mu.Lock()
		defer mu.Unlock()
		if slices.Contains(opcodes, opSetData) {
			t.Error("the request was sent")
		}
	})
}

// The connection may drop as soon as the reply to AddAuth has arrived.
func TestAddAuthRemembersBeforeReturning(t *testing.T) {
	c := &Conn{sendChan: make(chan *request, 1), shouldQuit: make(chan struct{})}
	go func() {
		req := <-c.sendChan
		req.settle()
		req.recvFunc(req, &responseHeader{}, nil)
		c.credsMu.Lock()
		defer c.credsMu.Unlock()
		if len(c.creds) != 1 || c.creds[0].scheme != "digest" || string(c.creds[0].auth) != "u:p" {
			t.Errorf("credentials are %v when the reply is handled", c.creds)
		}
		req.recvChan <- nil
	}()
	auth := []byte("u:p")
	if err := c.AddAuth("digest", auth); err != nil {
		t.Error(err)
	}
}

// Another protocol's greeting must not be taken for the length of a packet.
func TestHandshakeWithOtherProtocol(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	dialed := make(chan struct{}, 100)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			dialed <- struct{}{}
			go func() {
				defer conn.Close()
				io.WriteString(conn, "SSH-2.0-OpenSSH_9.6\r\n")
				io.Copy(io.Discard, conn)
			}()
		}
	}()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	c, _, err := Connect([]string{l.Addr().String()}, time.Second, WithLogger(discardLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	<-dialed
	<-dialed // the first handshake is over
	runtime.ReadMemStats(&after)
	if n := after.TotalAlloc - before.TotalAlloc; n > 100<<20 {
		t.Errorf("allocated %d MB", n>>20)
	}
}

// What follows a truncated packet in the buffer must not be taken for a part of it.
func TestDecodeTruncated(t *testing.T) {
	buf := binary.BigEndian.AppendUint32(nil, 6)
	n := len(buf)
	buf = append(buf, "SECRET"...)
	var res syncResponse
	if _, err := decodePacket(buf[:n], &res); !errors.Is(err, ErrShortBuffer) || res.Path != "" {
		t.Errorf("got %q, %v, want %v", res.Path, err, ErrShortBuffer)
	}
}

// blockingHosts is a HostProvider that takes its time to find the first server.
type blockingHosts struct {
	staticHosts
	next, proceed chan struct{}
}

func (h blockingHosts) Next() (string, bool) {
	h.next <- struct{}{}
	<-h.proceed
	return h.staticHosts.Next()
}

func TestServerDuringLookup(t *testing.T) {
	h := blockingHosts{next: make(chan struct{}, 100), proceed: make(chan struct{})}
	c, _ := connectFake(t, fakeDialer(fakeConn.serve), WithHostProvider(h))
	defer c.Close()
	<-h.next
	done := make(chan struct{})
	go func() {
		c.Server()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("Server waits for the host provider")
	}
	close(h.proceed)
}

func TestNilDialer(t *testing.T) {
	c := new(Conn)
	WithDialer(nil)(c)
	if c.dialer == nil {
		t.Error("no dialer")
	}
}

func TestConnectInvalidAddress(t *testing.T) {
	lookup := withLookupHost(func(context.Context, string) ([]string, error) { return []string{"192.0.2.1"}, nil })
	for _, server := range []string{"h:2181/chroot", "h:", "h:0", "h:99999"} {
		c, _, err := Connect([]string{server}, time.Second, WithHostProvider(NewDNSHostProvider(lookup)), WithDialer(unreachable), WithLogger(discardLogger{}))
		if err == nil {
			c.Close()
			t.Errorf("%q was accepted", server)
		} else if !strings.Contains(err.Error(), server) {
			t.Errorf("%q: error doesn't mention the address: %v", server, err)
		}
	}
}

func TestExistsW(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fire := make(chan struct{})
		c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
			if c.handshake() != nil {
				return
			}
			event := func(typ EventType, path string) {
				buf := make([]byte, 256)
				n, _ := encodePacket(buf, &responseHeader{Xid: -1, Zxid: -1})
				n2, _ := encodePacket(buf[n:], &watcherEvent{Type: typ, State: StateSyncConnected, Path: path})
				c.writeFrame(buf[:n+n2])
			}
			for range 2 {
				hdr, body, err := c.readRequest()
				if err != nil {
					return
				}
				var req existsRequest
				decodePacket(body, &req)
				if !req.Watch {
					t.Error("asked for no watch")
				}
				if req.Path == "/present" {
					c.reply(hdr.Xid, errOk, &existsResponse{Stat{Version: 7}})
				} else {
					c.reply(hdr.Xid, errNoNode, nil)
				}
			}
			<-fire
			event(EventNodeDeleted, "/present")
			event(EventNodeCreated, "/missing")
			c.answer()
		}))
		ok, stat, present, err := c.ExistsW("/present")
		if !ok || err != nil || stat.Version != 7 {
			t.Fatalf("got %v, %+v, %v for a node that exists", ok, stat, err)
		}
		ok, _, missing, err := c.ExistsW("/missing")
		if ok || err != nil {
			t.Fatalf("got %v, %v for a node that doesn't exist", ok, err)
		}
		close(fire)
		if ev := <-present; ev.Type != EventNodeDeleted {
			t.Errorf("got %+v, want %v", ev, EventNodeDeleted)
		}
		if ev := <-missing; ev.Type != EventNodeCreated {
			t.Errorf("got %+v, want %v", ev, EventNodeCreated)
		}
	})
}

func TestMultiInvalidPath(t *testing.T) {
	c := &Conn{shouldQuit: make(chan struct{})}
	close(c.shouldQuit) // so that nothing is sent
	for _, op := range []any{
		&CreateRequest{Path: "x"}, &CreateRequest{Path: "/x/"}, &SetDataRequest{Path: "x"},
		&DeleteRequest{Path: "x"}, &CheckVersionRequest{Path: "x"},
	} {
		if _, err := c.Multi(op); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("%T: got error %v, want %v", op, err, ErrInvalidPath)
		}
	}
	for _, op := range []any{(*CreateRequest)(nil), (*SetDataRequest)(nil), (*DeleteRequest)(nil), (*CheckVersionRequest)(nil)} {
		if _, err := c.Multi(op); !errors.Is(err, errNilOp) {
			t.Errorf("%T: got error %v, want %v", op, err, errNilOp)
		}
	}
	if _, err := c.Multi(&CreateRequest{Path: "/x/", Flags: FlagSequence}); !errors.Is(err, ErrConnectionClosed) {
		t.Errorf("valid sequential path: got error %v", err)
	}
}

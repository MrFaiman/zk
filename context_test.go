package zk

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestConnectContextClosesOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		opts := func(c *Conn) {
			WithDialer(fakeDialer(fakeConn.serve))(c)
			WithHostProvider(staticHosts{})(c)
			WithLogger(discardLogger{})(c)
		}
		c, events, err := ConnectContext(ctx, []string{"fake:2181"}, 10*time.Second, opts)
		if err != nil {
			t.Fatal(err)
		}
		getEventually(t, c)
		cancel()
		for range events { // closed once the client has shut down
		}
		if _, _, err := c.Get("/x"); !errors.Is(err, ErrConnectionClosed) {
			t.Errorf("Get after cancel: got error %v, want %v", err, ErrConnectionClosed)
		}

		if _, _, err := ConnectContext(ctx, []string{"fake:2181"}, time.Second); !errors.Is(err, context.Canceled) {
			t.Errorf("connecting with a done context: got error %v", err)
		}
	})
}

// Giving up on a request must not disturb later ones, nor leave a watch behind,
// even if the response does arrive.
func TestRequestContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
			if c.handshake() != nil {
				return
			}
			hdr, _, err := c.readRequest()
			if err != nil {
				return
			}
			time.Sleep(2 * time.Second)
			c.reply(hdr.Xid, errOk, &getDataResponse{Data: []byte("late")})
			c.answer()
		}))

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, _, _, err := c.GetWContext(ctx, "/x")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got error %v, want %v", err, context.DeadlineExceeded)
		}
		if d := time.Since(start); d != time.Second {
			t.Errorf("gave up after %v, want 1s", d)
		}
		getEventually(t, c)

		c.watchersLock.Lock()
		defer c.watchersLock.Unlock()
		if len(c.watchers) != 0 {
			t.Errorf("abandoned request registered a watch: %v", c.watchers)
		}
	})
}

// However many parties try to finish a request, it gets one outcome and none of
// them blocks.
func TestRequestSettlesOnce(t *testing.T) {
	first := errors.New("first")
	rq := newRequest(1, opGetData, nil, nil, nil)
	rq.fail(first)
	rq.fail(errors.New("second"))
	rq.fail(errors.New("third"))
	if err := <-rq.recvChan; err != first {
		t.Errorf("got %v, want %v", err, first)
	}
	if len(rq.recvChan) != 0 {
		t.Error("more than one outcome delivered")
	}
}

// Close doesn't hang on a server that stopped responding, and takes the
// connection down regardless.
func TestCloseUnresponsiveServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, events := connectFake(t, fakeDialer(func(c fakeConn) {
			if c.handshake() == nil {
				for {
					if _, err := c.readFrame(); err != nil {
						return
					}
				}
			}
		}))
		synctest.Wait()
		start := time.Now()
		c.Close()
		for range events {
		}
		if d := time.Since(start); d != time.Second {
			t.Errorf("shutdown took %v, want 1s", d)
		}
	})
}

func TestWithSlog(t *testing.T) {
	for _, logInfo := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			var buf bytes.Buffer
			c, _ := connectFake(t, fakeDialer(func(c fakeConn) {
				if c.n == 1 {
					c.handshake() // and disconnect, which is nothing to warn about
					return
				}
				c.serve()
			}), WithSlog(slog.New(slog.NewTextHandler(&buf, nil))), WithLogInfo(logInfo))
			time.Sleep(time.Second)
			getEventually(t, c)
			c.Close()

			out := buf.String()
			if got := strings.Contains(out, `level=INFO msg="recv loop terminated: failed to read from connection: EOF"`); got != logInfo {
				t.Errorf("logInfo=%v: disconnect logged: %v\n%s", logInfo, got, out)
			}
			if strings.Contains(out, `level=WARN msg="recv loop terminated`) {
				t.Errorf("regular disconnect logged as a problem:\n%s", out)
			}
		})
	}
}

func TestDecodeBadCounts(t *testing.T) {
	var res getChildrenResponse
	if _, err := decodePacket([]byte{0x7f, 0xff, 0xff, 0xff}, &res); !errors.Is(err, ErrShortBuffer) {
		t.Errorf("huge count: got error %v, want %v", err, ErrShortBuffer)
	}
	if _, err := decodePacket([]byte{0xff, 0xff, 0xff, 0xff}, &res); err != nil || res.Children != nil {
		t.Errorf("null vector: got %v, %v", res.Children, err)
	}
	if _, err := decodePacket([]byte{0, 0, 0, 1}, &multiHeader{}); !errors.Is(err, ErrShortBuffer) {
		t.Errorf("truncated bool: got error %v, want %v", err, ErrShortBuffer)
	}
}

// A waiter that gives up must leave the queue, or it blocks everybody behind it
// for as long as its session lives.
func TestIntegration_LockContext(t *testing.T) {
	ts, err := StartTestCluster(t, 1, nil, logWriter{t: t, p: "[ZKERR] "})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Stop()
	zk, _, err := ts.ConnectAll()
	if err != nil {
		t.Fatal(err)
	}
	defer zk.Close()

	holder := NewLock(zk, "/lock-ctx", WorldACL(PermAll))
	if err := holder.Lock(); err != nil {
		t.Fatal(err)
	}

	waiter := NewLock(zk, "/lock-ctx", WorldACL(PermAll))
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if err := waiter.LockContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got error %v, want %v", err, context.DeadlineExceeded)
	}
	if err := waiter.Unlock(); !errors.Is(err, ErrNotLocked) {
		t.Errorf("waiter holds the lock: %v", err)
	}

	// The next in line must get the lock as soon as it's released.
	if err := holder.Unlock(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := waiter.LockContext(ctx); err != nil {
		t.Fatalf("lock is still blocked: %v", err)
	}
	if err := waiter.Unlock(); err != nil {
		t.Fatal(err)
	}
}

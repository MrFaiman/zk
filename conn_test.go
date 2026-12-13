package zk

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestIntegration_RecurringReAuthHang(t *testing.T) {
	zkC, err := StartTestCluster(t, 3, io.Discard, io.Discard)
	if err != nil {
		panic(err)
	}
	defer zkC.Stop()

	conn, evtC, err := zkC.ConnectAll()
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	waitForSession(ctx, evtC)
	// Add auth.
	conn.AddAuth("digest", []byte("test:test"))

	var reauthCloseOnce sync.Once
	reauthSig := make(chan struct{}, 1)
	conn.resendZkAuthFn = func(ctx context.Context, c *Conn) error {
		// in current implimentation the reauth might be called more than once based on various conditions
		reauthCloseOnce.Do(func() { close(reauthSig) })
		return resendZkAuth(ctx, c)
	}

	conn.debugCloseRecvLoop = true
	currentServer := conn.Server()
	zkC.StopServer(currentServer)
	// wait connect to new zookeeper.
	ctx, cancel = context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	waitForSession(ctx, evtC)

	select {
	case _, ok := <-reauthSig:
		if !ok {
			return // we closed the channel as expected
		}
		t.Fatal("reauth testing channel should have been closed")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestConcurrentReadAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The server accepts the connection, but never says a word.
		conn, _ := connectFake(t, fakeDialer(func(c fakeConn) {
			io.Copy(io.Discard, c)
		}))

		go func() {
			time.Sleep(1 * time.Second)
			conn.Close()
		}()

		start := time.Now()
		_, err := conn.Create("/test-path", []byte("test data"), 0, WorldACL(PermAll))
		if !errors.Is(err, ErrConnectionClosed) {
			t.Fatalf("unexpected error returned from Create %v", err)
		}
		if d := time.Since(start); d != time.Second {
			t.Errorf("Create returned after %v, want 1s", d)
		}
	})
}

func TestDeadlockInClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Conn{
			shouldQuit:     make(chan struct{}),
			closed:         make(chan struct{}),
			abort:          func() {},
			connectTimeout: 1 * time.Second,
			sendChan:       make(chan *request, sendChanSize),
		}
		c.SetLogger(discardLogger{})

		for range sendChanSize {
			c.sendChan <- &request{}
		}

		c.Close() // synctest reports a deadlock
	})
}

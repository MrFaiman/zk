package zk

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// flakyNetwork is a slow and unreliable link between clients and servers. It
// delays data, hands it over in small pieces, cuts connections in the middle of
// a packet, and lets others go silent without closing them.
type flakyNetwork struct {
	seed     uint64
	maxDelay time.Duration // for each piece of data
	cut      float64       // probability of cutting the connection, for each piece
	stall    float64       // likewise of going silent

	healthy       atomic.Bool // stop injecting faults
	conns         atomic.Uint64
	cuts, stalled atomic.Int32
}

// dialer returns a Dialer that connects through the network using dial.
func (f *flakyNetwork) dialer(dial Dialer) Dialer {
	return func(network, addr string, timeout time.Duration) (net.Conn, error) {
		server, err := dial(network, addr, timeout)
		if err != nil {
			return nil, err
		}
		client, proxy := net.Pipe()
		n := f.conns.Add(1)
		go f.pump(server, proxy, rand.New(rand.NewPCG(f.seed, 2*n)))
		go f.pump(proxy, server, rand.New(rand.NewPCG(f.seed, 2*n+1)))
		return client, nil
	}
}

func (f *flakyNetwork) pump(dst, src net.Conn, rng *rand.Rand) {
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 256)
	silent := false
	for {
		n, err := src.Read(buf[:1+rng.IntN(len(buf))])
		if n > 0 && !silent {
			piece := buf[:n]
			if !f.healthy.Load() {
				time.Sleep(time.Duration(rng.Int64N(int64(f.maxDelay))))
				switch p := rng.Float64(); {
				case p < f.cut:
					f.cuts.Add(1)
					dst.Write(piece[:n/2])
					return
				case p < f.cut+f.stall:
					f.stalled.Add(1)
					silent = true
					continue
				}
			}
			if _, err := dst.Write(piece); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// Over a bad network requests may fail, but must not hang, get somebody else's
// response, or leave the client in a state it doesn't recover from. Runs on fake
// time, with different faults for every seed.
func TestFlakyNetwork(t *testing.T) {
	const opTimeout = 3 * time.Second
	echo := func(c fakeConn) {
		if c.handshake() != nil {
			return
		}
		for {
			hdr, body, err := c.readRequest()
			if err != nil {
				return
			}
			var res any
			if hdr.Opcode == opGetData {
				var req getDataRequest
				if _, err := decodePacket(body, &req); err != nil {
					t.Errorf("server received garbage: %v", err)
					return
				}
				res = &getDataResponse{Data: []byte(req.Path)}
			}
			if c.reply(hdr.Xid, errOk, res) != nil {
				return
			}
		}
	}

	var succeeded, failed, cuts, stalled atomic.Int32
	for seed := range uint64(25) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				link := &flakyNetwork{seed: seed, maxDelay: 300 * time.Millisecond, cut: 0.03, stall: 0.01}
				c, events := connectFake(t, link.dialer(fakeDialer(echo)))

				get := func(path string) error {
					ctx, cancel := context.WithTimeout(t.Context(), opTimeout)
					defer cancel()
					start := time.Now()
					data, _, _, err := c.GetWContext(ctx, path)
					if d := time.Since(start); d > opTimeout {
						t.Errorf("Get took %v, despite a timeout of %v", d, opTimeout)
					}
					if err == nil && string(data) != path {
						t.Errorf("Get(%q) got the response for %q", path, data)
					}
					return err
				}

				c.AddAuth("digest", []byte("user:password")) // to be re-sent, if it succeeds
				var wg sync.WaitGroup
				for w := range 5 {
					wg.Go(func() {
						for i := range 40 {
							if get(fmt.Sprintf("/%d/%d", w, i)) == nil {
								succeeded.Add(1)
							} else {
								failed.Add(1)
							}
						}
					})
				}
				wg.Wait()
				cuts.Add(link.cuts.Load())
				stalled.Add(link.stalled.Load())

				link.healthy.Store(true)
				healed := time.Now()
				for get("/recovered") != nil {
					// A connection that went silent is noticed by the read
					// timeout, two thirds of the session timeout.
					if time.Since(healed) > 15*time.Second {
						t.Fatal("client did not recover")
					}
					time.Sleep(100 * time.Millisecond)
				}
				c.Close()
				for range events {
				}
				time.Sleep(link.maxDelay) // let the network deliver what is in flight
			})
		})
	}
	t.Logf("%d requests succeeded, %d failed; %d connections cut, %d gone silent",
		succeeded.Load(), failed.Load(), cuts.Load(), stalled.Load())
	if succeeded.Load() == 0 || failed.Load() == 0 || cuts.Load() == 0 || stalled.Load() == 0 {
		t.Error("the network was not flaky, but either perfect or useless")
	}
}

// The same with a real cluster: acknowledged writes are not lost, locks exclude
// each other, and watches survive.
func TestIntegration_FlakyNetwork(t *testing.T) {
	const (
		clients   = 4
		opTimeout = 3 * time.Second
		duration  = 15 * time.Second
	)
	ts, err := StartTestCluster(t, 3, nil, logWriter{t: t, p: "[ZKERR] "})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Stop()

	// The referee has a good connection.
	referee, _, err := ts.ConnectAll()
	if err != nil {
		t.Fatal(err)
	}
	defer referee.Close()
	for _, p := range []string{"/data", "/locks", "/watched"} {
		if _, err := referee.Create(p, nil, 0, WorldACL(PermAll)); err != nil {
			t.Fatal(err)
		}
	}

	link := &flakyNetwork{seed: rand.Uint64(), maxDelay: 20 * time.Millisecond, cut: 0.01, stall: 0.001}
	t.Logf("seed %d", link.seed)

	var (
		lockHolders          atomic.Int32
		locked, acknowledged atomic.Int32
		expired              atomic.Int32
		workers              sync.WaitGroup
		conns                [clients]*Conn
		watches              [clients]<-chan Event
		written              [clients][]string
	)
	for i := range conns {
		c, _, err := ts.ConnectWithOptions(10*time.Second,
			WithDialer(link.dialer(net.DialTimeout)),
			WithLogger(discardLogger{}),
			WithEventCallback(func(ev Event) {
				if ev.Type == EventSession && ev.State == StateExpired {
					expired.Add(1)
				}
			}))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		conns[i] = c
	}

	// op runs f with a timeout, and checks that it is obeyed.
	op := func(name string, f func(ctx context.Context) error) error {
		ctx, cancel := context.WithTimeout(t.Context(), opTimeout)
		defer cancel()
		start := time.Now()
		err := f(ctx)
		if d := time.Since(start); d > opTimeout+time.Second {
			t.Errorf("%s took %v, despite a timeout of %v", name, d, opTimeout)
		}
		return err
	}
	// retry calls f until it succeeds.
	retry := func(name string, f func() error) bool {
		start := time.Now()
		for {
			err := f()
			if err == nil {
				return true
			}
			if time.Since(start) > 30*time.Second {
				t.Errorf("%s still fails: %v", name, err)
				return false
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// eventually is like retry, with a timeout for each attempt.
	eventually := func(name string, f func(ctx context.Context) error) bool {
		return retry(name, func() error { return op(name, f) })
	}

	stop := time.Now().Add(duration)
	for i, c := range conns {
		workers.Go(func() {
			if !eventually("setting a watch", func(ctx context.Context) (err error) {
				_, _, watches[i], err = c.GetWContext(ctx, "/watched")
				return err
			}) {
				return
			}
			for n := 0; time.Now().Before(stop); n++ {
				path := fmt.Sprintf("/data/%d-%d", i, n)
				if op("Create", func(ctx context.Context) error {
					_, err := c.CreateContext(ctx, path, []byte(path), 0, WorldACL(PermAll))
					return err
				}) == nil {
					acknowledged.Add(1)
					written[i] = append(written[i], path)
				}

				lock := NewLock(c, "/locks", WorldACL(PermAll))
				if op("Lock", lock.LockContext) != nil {
					continue
				}
				locked.Add(1)
				// An expired session loses its locks, that can't be helped.
				if lockHolders.Add(1) != 1 && expired.Load() == 0 {
					t.Error("lock held by more than one client")
				}
				time.Sleep(5 * time.Millisecond)
				lockHolders.Add(-1)
				// Unlock takes no context. If the connection has gone silent, it
				// only returns once the client notices that.
				retry("Unlock", func() error {
					if err := lock.Unlock(); !errors.Is(err, ErrNoNode) {
						return err
					}
					return nil // an earlier attempt got through
				})
			}
		})
	}
	workers.Wait()
	t.Logf("%d writes acknowledged, %d locks acquired; %d connections, %d cut, %d gone silent, %d sessions expired",
		acknowledged.Load(), locked.Load(), link.conns.Load(), link.cuts.Load(), link.stalled.Load(), expired.Load())
	if link.cuts.Load() == 0 || acknowledged.Load() == 0 || locked.Load() == 0 {
		t.Error("the network was not flaky, but either perfect or useless")
	}

	link.healthy.Store(true)
	for i, c := range conns {
		eventually("Get after recovery", func(ctx context.Context) error {
			_, _, err := c.GetContext(ctx, "/watched")
			return err
		})
		if watches[i] == nil {
			continue
		}
		select {
		case ev := <-watches[i]:
			if !errors.Is(ev.Err, ErrSessionExpired) {
				t.Errorf("client %d: watch fired without a change: %+v", i, ev)
			}
			watches[i] = nil
		default:
		}
	}

	if _, err := referee.Set("/watched", []byte("changed"), -1); err != nil {
		t.Fatal(err)
	}
	for i, ch := range watches {
		if ch == nil {
			continue
		}
		select {
		case ev := <-ch:
			if ev.Type != EventNodeDataChanged || ev.Path != "/watched" {
				t.Errorf("client %d: unexpected watch event %+v", i, ev)
			}
		case <-time.After(15 * time.Second):
			t.Errorf("client %d: watch was lost", i)
		}
	}

	if _, err := referee.Sync("/data"); err != nil {
		t.Fatal(err)
	}
	for _, paths := range written {
		for _, p := range paths {
			if data, _, err := referee.Get(p); err != nil || string(data) != p {
				t.Errorf("acknowledged write of %s is lost: %q, %v", p, data, err)
			}
		}
	}

	// Nobody is waiting anymore, so the lock must be free soon.
	eventually("Lock after recovery", NewLock(referee, "/locks", WorldACL(PermAll)).LockContext)
}

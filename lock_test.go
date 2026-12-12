package zk

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestIntegration_Lock(t *testing.T) {
	ts, err := StartTestCluster(t, 1, nil, logWriter{t: t, p: "[ZKERR] "})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Stop()
	zk, _, err := ts.ConnectAll()
	if err != nil {
		t.Fatalf("Connect returned error: %+v", err)
	}
	defer zk.Close()

	acls := WorldACL(PermAll)

	l := NewLock(zk, "/test", acls)
	if err := l.Lock(); err != nil {
		t.Fatal(err)
	}
	if err := l.Unlock(); err != nil {
		t.Fatal(err)
	}

	val := make(chan int, 3)

	if err := l.Lock(); err != nil {
		t.Fatal(err)
	}

	l2 := NewLock(zk, "/test", acls)
	go func() {
		defer close(val)
		if err := l2.Lock(); err != nil {
			t.Error(err)
			return
		}
		val <- 2
		if err := l2.Unlock(); err != nil {
			t.Error(err)
			return
		}
		val <- 3
	}()
	time.Sleep(time.Millisecond * 100)

	val <- 1
	if err := l.Unlock(); err != nil {
		t.Fatal(err)
	}
	if x := <-val; x != 1 {
		t.Fatalf("Expected 1 instead of %d", x)
	}
	if x := <-val; x != 2 {
		t.Fatalf("Expected 2 instead of %d", x)
	}
	if x := <-val; x != 3 {
		t.Fatalf("Expected 3 instead of %d", x)
	}
}

// This tests creating a lock with a path that's more than 1 node deep (e.g. "/test-multi-level/lock"),
// when a part of that path already exists (i.e. "/test-multi-level" node already exists).
func TestIntegration_MultiLevelLock(t *testing.T) {
	ts, err := StartTestCluster(t, 1, nil, logWriter{t: t, p: "[ZKERR] "})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Stop()

	zk, _, err := ts.ConnectAll()
	if err != nil {
		t.Fatalf("Connect returned error: %+v", err)
	}
	defer zk.Close()

	acls := WorldACL(PermAll)
	path := "/test-multi-level"
	if p, err := zk.Create(path, []byte{1, 2, 3, 4}, 0, WorldACL(PermAll)); err != nil {
		t.Fatalf("Create returned error: %+v", err)
	} else if p != path {
		t.Fatalf("Create returned different path '%s' != '%s'", p, path)
	}
	l := NewLock(zk, "/test-multi-level/lock", acls)
	defer zk.Delete("/test-multi-level", -1) // Clean up what we've created for this test
	defer zk.Delete("/test-multi-level/lock", -1)
	if err := l.Lock(); err != nil {
		t.Fatal(err)
	}
	if err := l.Unlock(); err != nil {
		t.Fatal(err)
	}
}

func TestParseSeq(t *testing.T) {
	const (
		goLock       = "_c_38553bd6d1d57f710ae70ddcc3d24715-lock-0000000000"
		negativeLock = "_c_38553bd6d1d57f710ae70ddcc3d24715-lock--2147483648"
		pyLock       = "da5719988c244fc793f49ec3aa29b566__lock__0000000003"
	)

	seq, err := parseSeq(goLock)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 0 {
		t.Fatalf("Expected 0 instead of %d", seq)
	}

	seq, err = parseSeq(negativeLock)
	if err != nil {
		t.Fatal(err)
	}
	if seq != -2147483648 {
		t.Fatalf("Expected -2147483648 instead of %d", seq)
	}

	seq, err = parseSeq(pyLock)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 3 {
		t.Fatalf("Expected 3 instead of %d", seq)
	}
}

func TestParseSeqRejectsForeignNodes(t *testing.T) {
	for _, name := range []string{"", "5", "config", "block-5", "lock-", "lock-x", "a__5", "lock-5-info"} {
		if seq, err := parseSeq(name); err == nil {
			t.Errorf("%q parsed as lock node %d", name, seq)
		}
	}
}

func TestIntegration_TryLock(t *testing.T) {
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

	const path = "/try/lock"
	holder := NewLock(zk, path, WorldACL(PermAll))
	if err := holder.TryLock(); err != nil {
		t.Fatalf("TryLock on a free lock: %v", err)
	}
	if err := holder.TryLock(); !errors.Is(err, ErrDeadlock) {
		t.Errorf("TryLock twice: got error %v, want %v", err, ErrDeadlock)
	}

	other := NewLock(zk, path, WorldACL(PermAll))
	if err := other.TryLock(); !errors.Is(err, ErrLockHeld) {
		t.Fatalf("TryLock on a held lock: got error %v, want %v", err, ErrLockHeld)
	}
	if children, _, err := zk.Children(path); err != nil || len(children) != 1 {
		t.Errorf("failed TryLock left its node behind: %v, %v", children, err)
	}
	if err := other.Unlock(); !errors.Is(err, ErrNotLocked) {
		t.Errorf("Unlock after failed TryLock: got error %v, want %v", err, ErrNotLocked)
	}

	if err := holder.Unlock(); err != nil {
		t.Fatal(err)
	}
	if err := other.TryLock(); err != nil {
		t.Fatalf("TryLock after release: %v", err)
	}
	if err := other.Unlock(); err != nil {
		t.Fatal(err)
	}
}

// Children that aren't lock nodes neither fail the lock nor hold it. Those of
// the python client do.
func TestIntegration_LockForeignChildren(t *testing.T) {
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

	const python = "/locks/da5719988c244fc793f49ec3aa29b566__lock__0000000000"
	for _, p := range []string{"/locks", python, "/locks/config", "/locks/0"} {
		if _, err := zk.Create(p, nil, 0, WorldACL(PermAll)); err != nil {
			t.Fatal(err)
		}
	}

	l := NewLock(zk, "/locks", WorldACL(PermAll))
	if err := l.TryLock(); !errors.Is(err, ErrLockHeld) {
		t.Errorf("held by python client: got error %v, want %v", err, ErrLockHeld)
	}
	if err := zk.Delete(python, -1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := l.LockContext(ctx); err != nil {
		t.Fatalf("blocked by foreign children: %v", err)
	}
	if err := l.Unlock(); err != nil {
		t.Fatal(err)
	}
}

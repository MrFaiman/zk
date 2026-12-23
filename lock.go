package zk

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

var (
	// ErrDeadlock is returned by Lock when trying to lock twice without unlocking first
	ErrDeadlock = errors.New("zk: trying to acquire a lock twice")
	// ErrNotLocked is returned by Unlock when trying to release a lock that has not first be acquired.
	ErrNotLocked = errors.New("zk: not locked")
	// ErrLockHeld is returned by TryLock when somebody else holds the lock, or is ahead in line for it.
	ErrLockHeld = errors.New("zk: lock is held by another client")
)

// Lock is a mutual exclusion lock.
type Lock struct {
	c    *Conn
	path string
	acl  []ACL
	node *protectedNode // nil unless this instance holds the lock
}

// NewLock creates a new lock instance using the provided connection, path, and acl.
// The path must be a node that is only used by this lock. A lock instances starts
// unlocked until Lock() is called.
func NewLock(c *Conn, path string, acl []ACL) *Lock {
	return &Lock{
		c:    c,
		path: path,
		acl:  acl,
	}
}

// parseSeq returns the sequence number of a lock node. It turns negative when the
// counter overflows.
func parseSeq(path string) (int, error) {
	prefix := strings.TrimRight(path, "0123456789")
	hasDigits := len(prefix) < len(path)
	if p, ok := strings.CutSuffix(prefix, "-"); ok && isLockPrefix(p) {
		prefix = p // the dash is a minus sign
	}
	if !hasDigits || !isLockPrefix(prefix) {
		return 0, fmt.Errorf("zk: %q is not a lock node", path)
	}
	return strconv.Atoi(path[len(prefix):])
}

// isLockPrefix reports whether s is what the path of a lock node looks like up to
// the sequence number. The last two forms are what the python client (kazoo) uses
// for its exclusive and shared locks.
func isLockPrefix(s string) bool {
	if p, ok := strings.CutSuffix(s, "lock-"); ok {
		return p == "" || strings.HasSuffix(p, "-") || strings.HasSuffix(p, "/")
	}
	return strings.HasSuffix(s, "__lock__") || strings.HasSuffix(s, "__rlock__")
}

// Lock attempts to acquire the lock. It works like LockWithData, but it doesn't
// write any data to the lock node.
func (l *Lock) Lock() error {
	return l.LockContext(context.Background())
}

// LockContext is like Lock, but gives up waiting for the lock when ctx is done.
func (l *Lock) LockContext(ctx context.Context) error {
	return l.LockWithDataContext(ctx, []byte{})
}

// LockWithData attempts to acquire the lock, writing data into the lock node.
// It will wait to return until the lock is acquired or an error occurs. If
// this instance already has the lock then ErrDeadlock is returned.
func (l *Lock) LockWithData(data []byte) error {
	return l.LockWithDataContext(context.Background(), data)
}

// LockWithDataContext is like LockWithData, but gives up waiting for the lock
// when ctx is done. The lock is not held if an error is returned; what is left
// of the attempt on the server is removed in the background.
func (l *Lock) LockWithDataContext(ctx context.Context, data []byte) error {
	return l.lock(ctx, data, true)
}

// TryLock acquires the lock if it is free, and returns ErrLockHeld right away if
// it isn't. If this instance already has the lock then ErrDeadlock is returned.
func (l *Lock) TryLock() error {
	return l.TryLockContext(context.Background())
}

// TryLockContext is like TryLock, but gives up when ctx is done.
func (l *Lock) TryLockContext(ctx context.Context) error {
	return l.lock(ctx, []byte{}, false)
}

// lock queues up for the lock. Unless wait is set, it only succeeds if there is
// no queue.
func (l *Lock) lock(ctx context.Context, data []byte, wait bool) error {
	if l.node != nil {
		return ErrDeadlock
	}

	if err := validatePath(l.path, false); err != nil {
		return err
	}
	prefix := l.path + "/lock-"

	var node *protectedNode
	var err error
	for range 3 {
		node, err = l.c.createProtected(ctx, prefix, data, l.acl)
		if !errors.Is(err, ErrNoNode) {
			break
		}
		if err := l.createParents(ctx); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}

	seq, err := parseSeq(node.path)
	if err != nil {
		return err
	}

	if err := l.wait(ctx, node, seq, wait); err != nil {
		if errors.Is(err, ErrLockHeld) {
			// Don't return before the node is gone if that's possible, for the
			// sake of others that only try.
			if err := node.remove(ctx); err == nil || errors.Is(err, ErrNoNode) {
				return ErrLockHeld
			}
		}
		// Leave the queue, or everybody behind this node waits for a lock that
		// nobody holds.
		node.abandon()
		return err
	}

	l.node = node
	return nil
}

// createParents creates the node of the lock and those above it, unless they exist.
func (l *Lock) createParents(ctx context.Context) error {
	var pth strings.Builder
	for p := range strings.SplitSeq(l.path[1:], "/") {
		pth.WriteString("/" + p)
		exists, _, err := l.c.ExistsContext(ctx, pth.String())
		if errors.Is(err, ErrNoAuth) {
			continue // only a node that exists can be off limits
		}
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		_, err = l.c.CreateContext(ctx, pth.String(), []byte{}, 0, l.acl)
		if err != nil && !errors.Is(err, ErrNodeExists) {
			return err
		}
	}
	return nil
}

// wait blocks until node, which has the given sequence number, is the first in
// line for the lock. If it isn't and block is false, wait returns ErrLockHeld.
func (l *Lock) wait(ctx context.Context, node *protectedNode, seq int, block bool) error {
	name := strings.TrimPrefix(node.path, l.path+"/")
	for {
		children, _, err := l.c.ChildrenContext(ctx, l.path)
		if err != nil {
			return err
		}

		// The session may have expired since the last request, or somebody may have
		// deleted the node. Without it, others can get the lock as well.
		if !slices.Contains(children, name) {
			return fmt.Errorf("zk: lock node %q is gone: %w", node.path, ErrNoNode)
		}

		lowestSeq := seq
		prevSeq := 0
		prevSeqPath := ""
		for _, p := range children {
			s, err := parseSeq(p)
			if err != nil {
				continue // not a lock node, so not in line
			}
			if s < lowestSeq {
				lowestSeq = s
			}
			if s < seq && (prevSeqPath == "" || s > prevSeq) {
				prevSeq = s
				prevSeqPath = p
			}
		}

		if seq == lowestSeq {
			// Acquired the lock
			return nil
		}

		if !block {
			return ErrLockHeld
		}

		// Wait on the node next in line for the lock
		prevPath := l.path + "/" + prevSeqPath
		_, _, ch, err := l.c.GetWContext(ctx, prevPath)
		if errors.Is(err, ErrNoNode) {
			// try again
			continue
		}
		if err != nil {
			return err
		}

		select {
		case ev := <-ch:
			if ev.Err != nil {
				return ev.Err
			}
		case <-ctx.Done():
			// The node may stay for long, so don't let watches pile up.
			l.c.watches.forget(prevPath, ch)
			return ctx.Err()
		}
	}
}

// Unlock releases an acquired lock. If the lock is not currently acquired by
// this Lock instance than ErrNotLocked is returned.
//
// ErrNoNode means that the lock node was already gone, for example because the
// session has expired: the lock was lost some time ago and somebody else may have
// held it since. This instance is unlocked then and can be used again. After any
// other error Unlock has to be called again. If the connection was lost, the lock may
// already have been released, in which case the next call returns ErrNoNode.
func (l *Lock) Unlock() error {
	if l.node == nil {
		return ErrNotLocked
	}
	err := l.node.remove(context.Background())
	if err != nil && !errors.Is(err, ErrNoNode) {
		return err
	}
	l.node = nil
	return err
}

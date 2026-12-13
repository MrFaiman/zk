package zk

import (
	"context"
	"errors"
	"fmt"
	"regexp"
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
	c        *Conn
	path     string
	acl      []ACL
	lockPath string
	seq      int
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

// lockNodeRegexp matches the names of lock nodes, up to the sequence number. The
// second form is what the python client (kazoo) uses for its exclusive and
// shared locks. The sequence number turns negative when the counter overflows.
var lockNodeRegexp = regexp.MustCompile(`(?:(?:^|[-/])lock-|__r?lock__)(-?\d+)$`)

// parseSeq returns the sequence number of a lock node.
func parseSeq(path string) (int, error) {
	m := lockNodeRegexp.FindStringSubmatch(path)
	if m == nil {
		return 0, fmt.Errorf("zk: %q is not a lock node", path)
	}
	return strconv.Atoi(m[1])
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
	if l.lockPath != "" {
		return ErrDeadlock
	}

	prefix := l.path + "/lock-"

	path := ""
	var err error
	for range 3 {
		path, err = l.c.CreateProtectedEphemeralSequentialContext(ctx, prefix, data, l.acl)
		if errors.Is(err, ErrNoNode) {
			// Create parent node.
			parts := strings.Split(l.path, "/")
			var pth strings.Builder
			for _, p := range parts[1:] {
				var exists bool
				pth.WriteString("/" + p)
				exists, _, err = l.c.ExistsContext(ctx, pth.String())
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
		} else if err == nil {
			break
		} else {
			return err
		}
	}
	if err != nil {
		return err
	}

	seq, err := parseSeq(path)
	if err != nil {
		return err
	}

	if err := l.wait(ctx, seq, wait); err != nil {
		if errors.Is(err, ErrLockHeld) {
			// Don't return before the node is gone if that's possible, for the
			// sake of others that only try.
			if err := l.c.DeleteContext(ctx, path, -1); err == nil || errors.Is(err, ErrNoNode) {
				return ErrLockHeld
			}
		}
		// Leave the queue, or everybody behind this node waits for a lock that
		// nobody holds.
		l.c.removeAbandoned(l.path, strings.TrimPrefix(path, l.path+"/"))
		return err
	}

	l.seq = seq
	l.lockPath = path
	return nil
}

// wait blocks until the node with the given sequence number is the first in
// line for the lock. If it isn't and block is false, wait returns ErrLockHeld.
func (l *Lock) wait(ctx context.Context, seq int, block bool) error {
	for {
		children, _, err := l.c.ChildrenContext(ctx, l.path)
		if err != nil {
			return err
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
			l.c.removeWatcher(prevPath, watchTypeData, ch)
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
// other error the lock is still held.
func (l *Lock) Unlock() error {
	if l.lockPath == "" {
		return ErrNotLocked
	}
	err := l.c.Delete(l.lockPath, -1)
	if err != nil && !errors.Is(err, ErrNoNode) {
		return err
	}
	l.lockPath = ""
	l.seq = 0
	return err
}

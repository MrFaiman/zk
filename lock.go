package zk

import (
	"context"
	"errors"
	"strconv"
	"strings"
)

var (
	// ErrDeadlock is returned by Lock when trying to lock twice without unlocking first
	ErrDeadlock = errors.New("zk: trying to acquire a lock twice")
	// ErrNotLocked is returned by Unlock when trying to release a lock that has not first be acquired.
	ErrNotLocked = errors.New("zk: not locked")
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

func parseSeq(path string) (int, error) {
	parts := strings.Split(path, "lock-")
	// python client uses a __LOCK__ prefix
	if len(parts) == 1 {
		parts = strings.Split(path, "__")
	}
	return strconv.Atoi(parts[len(parts)-1])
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

	if err := l.wait(ctx, seq); err != nil {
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
// line for the lock.
func (l *Lock) wait(ctx context.Context, seq int) error {
	for {
		children, _, err := l.c.ChildrenContext(ctx, l.path)
		if err != nil {
			return err
		}

		lowestSeq := seq
		prevSeq := -1
		prevSeqPath := ""
		for _, p := range children {
			s, err := parseSeq(p)
			if err != nil {
				return err
			}
			if s < lowestSeq {
				lowestSeq = s
			}
			if s < seq && s > prevSeq {
				prevSeq = s
				prevSeqPath = p
			}
		}

		if seq == lowestSeq {
			// Acquired the lock
			return nil
		}

		// Wait on the node next in line for the lock
		_, _, ch, err := l.c.GetWContext(ctx, l.path+"/"+prevSeqPath)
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
			return ctx.Err()
		}
	}
}

// Unlock releases an acquired lock. If the lock is not currently acquired by
// this Lock instance than ErrNotLocked is returned.
func (l *Lock) Unlock() error {
	if l.lockPath == "" {
		return ErrNotLocked
	}
	if err := l.c.Delete(l.lockPath, -1); err != nil {
		return err
	}
	l.lockPath = ""
	l.seq = 0
	return nil
}

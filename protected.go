package zk

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

// protectedNode is an ephemeral, sequential node whose name contains a random ID.
// By that its creator recognizes it if the connection was lost before the server's
// reply to the create request arrived.
type protectedNode struct {
	c      *Conn
	dir    string // path of the parent, but empty if that is the root
	prefix string // the name without the sequence number
	path   string // empty as long as it is unknown whether the node exists
}

// parent returns the path of the parent in a form that is valid by itself.
func (n *protectedNode) parent() string {
	if n.dir == "" {
		return "/"
	}
	return n.dir
}

// createProtected creates a node at path, with the ID inserted before the last
// element and the sequence number appended. If it fails although the node may have
// been created, the node is abandoned.
func (c *Conn) createProtected(ctx context.Context, path string, data []byte, acl []ACL) (*protectedNode, error) {
	if err := validatePath(path, true); err != nil {
		return nil, err
	}

	var guid [16]byte
	crand.Read(guid[:]) // never fails

	// path is valid, so it contains at least one slash.
	slash := strings.LastIndex(path, "/")
	n := &protectedNode{
		c:      c,
		dir:    path[:slash],
		prefix: protectedPrefix + hex.EncodeToString(guid[:]) + "-" + path[slash+1:],
	}

	var err error
	for range 3 {
		n.path, err = c.CreateContext(ctx, n.dir+"/"+n.prefix, data, FlagEphemeral|FlagSequence, acl)
		switch {
		case err == nil:
			return n, nil
		case errors.Is(err, ErrSessionExpired):
			// No need to search for the node since it can't exist. Just try again.
		case errors.Is(err, ErrConnectionClosed):
			if err := n.find(ctx); err != nil {
				n.abandon()
				return nil, err
			}
			if n.path != "" {
				return n, nil
			}
		case ctx.Err() != nil:
			n.abandon()
			return nil, err
		default:
			return nil, err
		}
	}
	return nil, err
}

// find sets n.path if the node exists.
func (n *protectedNode) find(ctx context.Context) error {
	// A server that lags behind may not know about the node yet.
	if _, err := n.c.SyncContext(ctx, n.parent()); err != nil {
		return err
	}
	children, _, err := n.c.ChildrenContext(ctx, n.parent())
	if err != nil {
		return err
	}
	for _, child := range children {
		if strings.HasPrefix(child, n.prefix) {
			n.path = n.dir + "/" + child
			break
		}
	}
	return nil
}

// remove deletes the node, which must have been created successfully.
func (n *protectedNode) remove(ctx context.Context) error {
	return n.c.DeleteContext(ctx, n.path, -1)
}

// abandon deletes the node in the background, if it exists at all. Otherwise it
// would stay around for as long as the session does. The node must not be used
// anymore.
func (n *protectedNode) abandon() {
	attempt := func(ctx context.Context) error {
		if n.path == "" {
			if err := n.find(ctx); err != nil || n.path == "" {
				return err
			}
		}
		return n.remove(ctx)
	}

	// Time alone doesn't tell whether the server has removed the node: a new leader
	// gives every session its full timeout again. Only a new session does.
	session := n.c.SessionID()
	go func() {
		const maxDelay = 5 * time.Second
		for delay := 100 * time.Millisecond; ; delay = min(2*delay, maxDelay) {
			err := attempt(context.Background())
			if err == nil || errors.Is(err, ErrNoNode) || errors.Is(err, ErrNoAuth) || errors.Is(err, ErrSessionExpired) {
				return
			}
			if id := n.c.SessionID(); id != session && id != 0 {
				return
			}
			if delay == maxDelay {
				n.c.logf("failed to remove abandoned node %q below %q, trying again: %v", n.prefix, n.parent(), err)
			}
			select {
			case <-time.After(delay):
			case <-n.c.shouldQuit:
				return // ends the session, and the node with it
			}
		}
	}()
}

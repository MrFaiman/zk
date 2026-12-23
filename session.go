package zk

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"
)

// session is what the client knows about its session, and the rules for resuming
// it on another connection. It doesn't talk to the server itself.
//
// For each connection, call handshake, then either accepted or failed. After accepted
// follow restored, unless the connection ends too early for that, and disconnected.
// These methods must not be called concurrently, but all others may be called at any
// time.
type session struct {
	id        atomic.Int64
	lastZxid  atomic.Int64
	timeoutMs atomic.Int32 // as granted by the server

	requestedMs  int32 // the timeout to ask for
	passwd       []byte
	lastUsed     time.Time // when the last accepted connection ended
	withholdZxid bool      // don't tell servers about lastZxid, see refusedZxid
	restoring    bool      // not all watches have been restored since the last handshake
	restoreFrom  int64     // what they have to be restored from, if restoring is set
}

// newSession returns a session that asks for the given timeout in milliseconds.
func newSession(timeoutMs int32) *session {
	s := &session{passwd: emptyPassword, requestedMs: timeoutMs}
	s.timeoutMs.Store(timeoutMs)
	return s
}

// timeout returns how long the session survives without a connection.
func (s *session) timeout() time.Duration {
	return time.Duration(s.timeoutMs.Load()) * time.Millisecond
}

// recvTimeout returns after which silence a connection is regarded as dead. That
// leaves some time to find another server before the session expires.
func (s *session) recvTimeout() time.Duration {
	return s.timeout() * 2 / 3
}

// pingInterval returns how often to ping the server.
func (s *session) pingInterval() time.Duration {
	return s.recvTimeout() / 2
}

// handshakeTimeout returns how long to wait for a server to accept the session.
// With a very short session timeout a slow server needs some extra time. Apart
// from that, waiting for longer than recvTimeout means to hang on to a dead
// connection while the session expires.
func (s *session) handshakeTimeout() time.Duration {
	recvTimeout := s.recvTimeout()
	return min(recvTimeout*10, max(recvTimeout, 5*time.Second))
}

// saw records the zxid of a reply.
func (s *session) saw(zxid int64) {
	if zxid > 0 {
		s.lastZxid.Store(zxid)
	}
}

// handshake returns the request that creates or resumes the session.
func (s *session) handshake() *connectRequest {
	req := &connectRequest{
		ProtocolVersion: protocolVersion,
		LastZxidSeen:    s.lastZxid.Load(),
		TimeOut:         s.requestedMs,
		SessionID:       s.id.Load(),
		Passwd:          s.passwd,
	}
	if s.withholdZxid {
		req.LastZxidSeen = 0
	}
	return req
}

// accepted handles the reply to a handshake. It returns the zxid that watches have
// to be restored from; call restored once that is done. An error means that there is
// no session after all; like any other failure it must be passed to failed.
func (s *session) accepted(r *connectResponse) (restoreFrom int64, err error) {
	if r.SessionID == 0 {
		return 0, ErrSessionExpired
	}
	if r.TimeOut <= 0 {
		return 0, fmt.Errorf("server granted an invalid session timeout of %d ms", r.TimeOut)
	}

	s.id.Store(r.SessionID)
	s.timeoutMs.Store(r.TimeOut)
	s.passwd = r.Passwd
	if s.withholdZxid {
		// The server may have an older state than the client has seen, so it can't
		// tell what has changed since then. Restoring watches relative to 0 makes
		// those fire that might have missed something.
		s.lastZxid.Store(0)
		s.withholdZxid = false
	}
	// Any reply moves lastZxid forward, even while watches are still waiting to be
	// restored. If that was cut short, the server must be asked about the changes
	// since the earlier zxid again.
	from := s.lastZxid.Load()
	if s.restoring {
		from = min(from, s.restoreFrom)
	}
	s.restoring, s.restoreFrom = true, from
	return from, nil
}

// restored records that the server knows about all watches again.
func (s *session) restored() {
	s.restoring = false
}

// failed handles the failure of a handshake. If the session has expired, the next
// handshake asks for a new one. The result is true if the client has just given up
// on finding a server that knows the last zxid.
func (s *session) failed(err error) (gaveUpZxid bool) {
	if errors.Is(err, ErrSessionExpired) {
		s.id.Store(0)
		s.passwd = emptyPassword
		s.lastZxid.Store(0)
		s.restoring = false // all watches have ended
		return false
	}
	if s.withholdZxid || !s.refusedZxid(err) {
		return false
	}
	s.withholdZxid = true
	return true
}

// disconnected records that an accepted connection has ended.
func (s *session) disconnected() {
	s.lastUsed = time.Now()
}

// refusedZxid reports whether servers probably keep refusing the client because
// of the last zxid it has seen, given the error of the latest handshake.
//
// A server whose state is older than what the client has seen hangs up without
// a reply, so that the client looks for one that is up to date. If the ensemble
// lost its data there is no such server, and the client would go on forever. So
// after trying in vain for longer than the session timeout, it stops mentioning
// the zxid. In the normal case the server then reports the session as expired,
// and everything starts afresh. The price is that, if the session did survive
// such an outage, the client may end up on a server that is lagging behind and
// briefly see older data than before, and watches fire without a change.
func (s *session) refusedZxid(err error) bool {
	return isHangup(err) && s.lastZxid.Load() != 0 && time.Since(s.lastUsed) > s.timeout()
}

// isHangup reports whether err means that the other side ended the connection,
// in whatever way. Servers close it properly, but a proxy in between may well
// reset it.
func isHangup(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && !opErr.Timeout()
}

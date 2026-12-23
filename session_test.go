package zk

import (
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

var testPassword = slices.Repeat([]byte{7}, 16)

// resumableSession returns a session that asked for a timeout of 4 s and was granted
// 10 s, that has seen zxid 42 and has just lost its connection.
func resumableSession(t *testing.T) *session {
	t.Helper()
	s := newSession(4000)
	if from, err := s.accepted(&connectResponse{TimeOut: 10000, SessionID: 1, Passwd: testPassword}); from != 0 || err != nil {
		t.Fatalf("accepted returned %d, %v", from, err)
	}
	s.restored()
	s.saw(42)
	s.disconnected()
	return s
}

func checkHandshake(t *testing.T, s *session, want connectRequest) {
	t.Helper()
	got := s.handshake()
	if got.SessionID != want.SessionID || got.LastZxidSeen != want.LastZxidSeen ||
		got.TimeOut != want.TimeOut || !slices.Equal(got.Passwd, want.Passwd) {
		t.Errorf("handshake is %+v, want %+v", *got, want)
	}
}

func TestSessionResume(t *testing.T) {
	s := newSession(4000)
	checkHandshake(t, s, connectRequest{TimeOut: 4000, Passwd: emptyPassword})

	s = resumableSession(t)
	resume := connectRequest{SessionID: 1, LastZxidSeen: 42, TimeOut: 4000, Passwd: testPassword}
	checkHandshake(t, s, resume)
	s.saw(0) // some replies have no zxid
	s.saw(-1)
	checkHandshake(t, s, resume)

	from, err := s.accepted(&connectResponse{TimeOut: 6000, SessionID: 1, Passwd: testPassword})
	if from != 42 || err != nil {
		t.Errorf("accepted returned %d, %v, want 42", from, err)
	}
	if s.timeout() != 6*time.Second || s.recvTimeout() != 4*time.Second || s.pingInterval() != 2*time.Second {
		t.Errorf("timeouts are %v, %v, %v", s.timeout(), s.recvTimeout(), s.pingInterval())
	}
}

func TestSessionExpired(t *testing.T) {
	s := resumableSession(t)
	_, err := s.accepted(&connectResponse{Passwd: emptyPassword})
	if !errors.Is(err, ErrSessionExpired) {
		t.Fatalf("got error %v, want %v", err, ErrSessionExpired)
	}
	if s.failed(err) {
		t.Error("expiry was mistaken for a refusal")
	}
	checkHandshake(t, s, connectRequest{TimeOut: 4000, Passwd: emptyPassword})
}

func TestSessionInvalidTimeout(t *testing.T) {
	for _, timeout := range []int32{0, -1} {
		s := resumableSession(t)
		_, err := s.accepted(&connectResponse{TimeOut: timeout, SessionID: 2, Passwd: emptyPassword})
		if err == nil || s.failed(err) {
			t.Errorf("timeout of %d ms: got error %v", timeout, err)
		}
		checkHandshake(t, s, connectRequest{SessionID: 1, LastZxidSeen: 42, TimeOut: 4000, Passwd: testPassword})
	}
}

// If the ensemble has lost its data, every server hangs up on a client that has
// seen more. After the session timeout the client stops mentioning its zxid.
func TestSessionRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := resumableSession(t)
		resume := connectRequest{SessionID: 1, LastZxidSeen: 42, TimeOut: 4000, Passwd: testPassword}

		time.Sleep(10 * time.Second)
		if s.failed(io.EOF) {
			t.Error("gave up before the session timeout had passed")
		}
		time.Sleep(time.Second)
		if s.failed(os.ErrDeadlineExceeded) {
			t.Error("gave up although no server has refused the session")
		}
		checkHandshake(t, s, resume)

		if !s.failed(io.EOF) {
			t.Error("didn't give up")
		}
		withheld := resume
		withheld.LastZxidSeen = 0
		checkHandshake(t, s, withheld)
		if s.failed(io.EOF) {
			t.Error("gave up twice")
		}
		checkHandshake(t, s, withheld)

		// The server has rolled back, so everything may have changed.
		from, err := s.accepted(&connectResponse{TimeOut: 10000, SessionID: 1, Passwd: testPassword})
		if from != 0 || err != nil {
			t.Errorf("accepted returned %d, %v, want 0", from, err)
		}
		s.saw(5) // less than before, but that is history
		s.disconnected()
		resume.LastZxidSeen = 5
		checkHandshake(t, s, resume)
		if s.failed(io.EOF) {
			t.Error("the time without a connection didn't start afresh")
		}
	})
}

// If restoring watches is cut short, replies that arrived in the meantime must not
// make the client skip the changes before them.
func TestSessionRestoreCutShort(t *testing.T) {
	s := resumableSession(t)
	accept := func(want int64) {
		t.Helper()
		from, err := s.accepted(&connectResponse{TimeOut: 10000, SessionID: 1, Passwd: testPassword})
		if from != want || err != nil {
			t.Errorf("accepted returned %d, %v, want %d", from, err, want)
		}
	}
	accept(42)
	s.saw(100)
	s.disconnected()
	accept(42)
	s.restored()
	s.disconnected()
	accept(100)

	s.failed(ErrSessionExpired)
	accept(0)
	s.restored()
	s.saw(200)
	accept(200)
}

// Without a zxid there is nothing to give up on.
func TestSessionRefusedWithoutZxid(t *testing.T) {
	if s := newSession(4000); s.failed(io.EOF) {
		t.Error("gave up on a zxid that was never seen")
	}
}

func TestSessionHandshakeTimeout(t *testing.T) {
	for ms, want := range map[int32]time.Duration{
		150:   time.Second,
		1500:  5 * time.Second,
		30000: 20 * time.Second,
	} {
		if got := newSession(ms).handshakeTimeout(); got != want {
			t.Errorf("session timeout of %d ms: got %v, want %v", ms, got, want)
		}
	}
}

func TestIsHangup(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{io.EOF, true},
		{io.ErrUnexpectedEOF, true},
		{&net.OpError{Err: syscall.ECONNRESET}, true},
		{&net.OpError{Err: os.ErrDeadlineExceeded}, false},
		{ErrSessionExpired, false},
		{ErrShortBuffer, false},
	} {
		if got := isHangup(tt.err); got != tt.want {
			t.Errorf("isHangup(%v) = %v, want %v", tt.err, got, tt.want)
		}
	}
}

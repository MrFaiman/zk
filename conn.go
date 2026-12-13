// Package zk is a native Go client library for the ZooKeeper orchestration service.
//
// Every operation of [Conn] has a variant that takes a context. When the
// context is done these return its error right away, but a request that was
// already sent can't be recalled: the server may still process it.
package zk

/*
TODO:
* make sure a ping response comes back in a reasonable time

Possible watcher events:
* Event{Type: EventNotWatching, State: StateDisconnected, Path: path, Err: err}
*/

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ErrNoServer indicates that an operation cannot be completed
// because attempts to connect to all servers in the list failed.
var ErrNoServer = errors.New("zk: could not connect to a server")

// ErrInvalidPath indicates that an operation was being attempted on
// an invalid path. (e.g. empty path).
var ErrInvalidPath = errors.New("zk: invalid path")

// DefaultLogger uses the stdlib log package for logging.
var DefaultLogger Logger = defaultLogger{}

const (
	bufferSize = 1536 * 1024
	// minConnBufferSize is the size of a ping: the packet's length and a requestHeader.
	minConnBufferSize = 4 + 8
	eventChanSize     = 6
	sendChanSize      = 16
	protectedPrefix   = "_c_"
)

type watchType int

const (
	watchTypeData watchType = iota
	watchTypeExist
	watchTypeChild
)

type watchPathType struct {
	path  string
	wType watchType
}

// Dialer is a function to be used to establish a connection to a single host.
type Dialer func(network, address string, timeout time.Duration) (net.Conn, error)

// Logger is an interface that can be implemented to provide custom log output.
type Logger interface {
	Printf(string, ...any)
}

type authCreds struct {
	scheme string
	auth   []byte
}

// Conn is the client connection and tracks all details for communication with the server.
type Conn struct {
	lastZxid         atomic.Int64
	sessionID        atomic.Int64
	state            atomic.Int32 // holds a State
	xid              atomic.Uint32
	lastConnected    time.Time    // when the last authenticated connection ended
	shortLived       int          // number of connections in a row that ended right after they were accepted
	withholdZxid     bool         // don't tell servers about lastZxid, see refusedZxid
	sessionTimeoutMs atomic.Int32 // session timeout in milliseconds
	passwd           []byte

	dialer         Dialer
	hostProvider   HostProvider
	serverMu       sync.Mutex // protects server
	server         string     // remember the address/port of the current server
	conn           net.Conn
	eventChan      chan Event
	eventCallback  EventCallback // may be nil
	shouldQuit     chan struct{} // closed by Close
	shouldQuitOnce sync.Once
	closed         chan struct{}      // closed when the first call to Close returns
	abort          context.CancelFunc // tears the connection down without waiting for the server
	done           chan struct{}      // closed once all background goroutines have exited
	pingInterval   time.Duration
	recvTimeout    time.Duration
	connectTimeout time.Duration
	maxBufferSize  int

	creds   []authCreds
	credsMu sync.Mutex // protects creds

	sendChan     chan *request
	requests     map[int32]*request // Xid -> pending request
	requestsLock sync.Mutex
	watchers     map[watchPathType][]chan Event
	watchersLock sync.Mutex

	// Debug (used by unit tests)
	reconnectLatch   chan struct{}
	setWatchLimit    int
	setWatchCallback func([]*setWatchesRequest)

	// Debug (for recurring re-auth hang)
	debugCloseRecvLoop bool
	resendZkAuthFn     func(context.Context, *Conn) error

	logger  atomic.Pointer[Logger]
	logInfo bool // true if information messages are logged; false if only errors are logged

	buf []byte
}

// ConnOption represents a connection option.
type ConnOption = func(c *Conn)

type request struct {
	xid        int32
	opcode     int32
	pkt        any
	recvStruct any
	recvChan   chan error // receives exactly one value, has room for it
	settled    atomic.Bool

	// Because sending and receiving happen in separate go routines, there's
	// a possible race condition when creating watches from outside the read
	// loop. We must ensure that a watcher gets added to the list synchronously
	// with the response from the server on any request that creates a watch.
	// In order to not hard code the watch logic for each opcode in the recv
	// loop the caller can use recvFunc to insert some synchronously code
	// after a response.
	recvFunc func(*request, *responseHeader, error)
}

func newRequest(xid, opcode int32, pkt, recvStruct any, recvFunc func(*request, *responseHeader, error)) *request {
	return &request{
		xid:        xid,
		opcode:     opcode,
		pkt:        pkt,
		recvStruct: recvStruct,
		recvChan:   make(chan error, 1),
		recvFunc:   recvFunc,
	}
}

// settle claims the right to decide the outcome of the request and reports
// whether the caller got it. Several goroutines can race to finish a request
// (the server's response, a connection loss, a caller giving up); only the one
// that settles it may touch recvStruct or send on recvChan.
func (r *request) settle() bool {
	return r.settled.CompareAndSwap(false, true)
}

// fail finishes the request with err, unless it is already settled.
func (r *request) fail(err error) {
	if r.settle() {
		r.recvChan <- err
	}
}

// Event is an Znode event sent by the server.
// Refer to EventType for more details.
type Event struct {
	Type   EventType
	State  State
	Path   string // For non-session events, the path of the watched node.
	Err    error
	Server string // For connection events
}

// HostProvider is used to represent a set of hosts a ZooKeeper client should connect to.
// It is an analog of the Java equivalent:
// http://svn.apache.org/viewvc/zookeeper/trunk/src/java/main/org/apache/zookeeper/client/HostProvider.java?view=markup
type HostProvider interface {
	// Init is called first, with the servers specified in the connection string.
	Init(servers []string) error
	// Len returns the number of servers.
	Len() int
	// Next returns the next server to connect to. retryStart will be true if we've looped through
	// all known servers without Connected() being called.
	Next() (server string, retryStart bool)
	// Notify the HostProvider of a successful connection.
	Connected()
}

// ConnectWithDialer establishes a new connection to a pool of zookeeper servers
// using a custom Dialer. See Connect for further information about session timeout.
//
// Deprecated: use Connect with the WithDialer option instead.
func ConnectWithDialer(servers []string, sessionTimeout time.Duration, dialer Dialer) (*Conn, <-chan Event, error) {
	return Connect(servers, sessionTimeout, WithDialer(dialer))
}

// Connect establishes a new connection to a pool of zookeeper
// servers. The provided session timeout sets the amount of time for which
// a session is considered valid after losing connection to a server. Within
// the session timeout it's possible to reestablish a connection to a different
// server and keep the same session. This is means any ephemeral nodes and
// watches are maintained.
//
// If the session expires, all watches end with an EventNotWatching event whose Err
// is ErrSessionExpired, and the ephemeral nodes are gone. The connection goes on
// with a new session; there is no need to connect again. While the client is merely
// disconnected, watches stay silent. They are restored on the next connection and
// report what has changed in the meantime.
//
// The returned channel gets all session and watch events. It only has room for a
// few, and events are dropped while it is full. So either keep reading from it or
// use WithEventCallback, which doesn't miss any.
func Connect(servers []string, sessionTimeout time.Duration, options ...ConnOption) (*Conn, <-chan Event, error) {
	return ConnectContext(context.Background(), servers, sessionTimeout, options...)
}

// ConnectContext is like Connect, but ties the lifetime of the connection to
// ctx: when ctx is done the connection is closed as if by calling Close.
//
// Use Connect, or a context without a deadline, for a connection that should
// live until Close is called.
func ConnectContext(ctx context.Context, servers []string, sessionTimeout time.Duration, options ...ConnOption) (*Conn, <-chan Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if len(servers) == 0 {
		return nil, nil, errors.New("zk: server list must not be empty")
	}

	if sessionTimeout < time.Millisecond {
		return nil, nil, fmt.Errorf("zk: session timeout %v is shorter than a millisecond", sessionTimeout)
	}
	// The server has the last word on the timeout, so it is fine to ask for less
	// than an enormous value that the protocol has no room for.
	sessionTimeoutMs := int32(min(sessionTimeout.Milliseconds(), math.MaxInt32))

	srvs := FormatServers(servers)

	// Randomize the order of the servers to avoid creating hotspots
	stringShuffle(srvs)

	ec := make(chan Event, eventChanSize)
	conn := &Conn{
		dialer:         net.DialTimeout,
		hostProvider:   NewDNSHostProvider(),
		eventChan:      ec,
		shouldQuit:     make(chan struct{}),
		closed:         make(chan struct{}),
		done:           make(chan struct{}),
		connectTimeout: 1 * time.Second,
		sendChan:       make(chan *request, sendChanSize),
		requests:       make(map[int32]*request),
		watchers:       make(map[watchPathType][]chan Event),
		passwd:         emptyPassword,
		logInfo:        true, // default is true for backwards compatibility
		buf:            make([]byte, bufferSize),
		resendZkAuthFn: resendZkAuth,
	}

	conn.state.Store(int32(StateDisconnected))
	conn.SetLogger(DefaultLogger)

	// Set provided options.
	for _, option := range options {
		option(conn)
	}
	if len(conn.buf) < minConnBufferSize {
		return nil, nil, fmt.Errorf("zk: connection buffer size %d is less than %d", len(conn.buf), minConnBufferSize)
	}

	var err error
	if hp, ok := conn.hostProvider.(*DNSHostProvider); ok {
		err = hp.initContext(ctx, srvs)
	} else {
		err = conn.hostProvider.Init(srvs)
	}
	if err != nil {
		return nil, nil, err
	}

	conn.setTimeouts(sessionTimeoutMs)

	// The loop must outlive ctx, so that Close can still end the session
	// properly.
	loopCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	conn.abort = abort
	stop := context.AfterFunc(ctx, conn.Close)

	go func() {
		defer close(conn.done)
		defer abort()
		defer stop()
		conn.loop(loopCtx)
		conn.flushRequests(ErrClosing)
		conn.invalidateWatches(ErrClosing)
		close(conn.eventChan)
	}()
	return conn, ec, nil
}

// WithDialer returns a connection option specifying a non-default Dialer.
func WithDialer(dialer Dialer) ConnOption {
	return func(c *Conn) {
		c.dialer = dialer
	}
}

// WithHostProvider returns a connection option specifying a non-default HostProvider.
func WithHostProvider(hostProvider HostProvider) ConnOption {
	return func(c *Conn) {
		c.hostProvider = hostProvider
	}
}

// WithLogger returns a connection option specifying a non-default Logger.
func WithLogger(logger Logger) ConnOption {
	return func(c *Conn) {
		c.SetLogger(logger)
	}
}

// WithSlog returns a connection option that sends log output to logger.
// Informational messages are logged at slog.LevelInfo, unless disabled with
// WithLogInfo, and problems at slog.LevelWarn. A nil logger selects
// DefaultLogger.
func WithSlog(logger *slog.Logger) ConnOption {
	if logger == nil {
		return WithLogger(nil)
	}
	return WithLogger(slogLogger{logger})
}

// WithLogInfo returns a connection option specifying whether or not information messages
// should be logged.
func WithLogInfo(logInfo bool) ConnOption {
	return func(c *Conn) {
		c.logInfo = logInfo
	}
}

// EventCallback is a function that is called when an Event occurs.
type EventCallback func(Event)

// WithEventCallback returns a connection option that specifies an event
// callback.
// The callback must not block - doing so would delay the ZK go routines.
func WithEventCallback(cb EventCallback) ConnOption {
	return func(c *Conn) {
		c.eventCallback = cb
	}
}

// WithMaxBufferSize sets the maximum buffer size used to read and decode
// packets received from the Zookeeper server. The standard Zookeeper client for
// Java defaults to a limit of 1mb. For backwards compatibility, this Go client
// defaults to unbounded unless overridden via this option. A value that is zero
// or negative indicates that no limit is enforced.
//
// This is meant to prevent resource exhaustion in the face of potentially
// malicious data in ZK. It should generally match the server setting (which
// also defaults ot 1mb) so that clients and servers agree on the limits for
// things like the size of data in an individual znode and the total size of a
// transaction.
//
// For production systems, this should be set to a reasonable value (ideally
// that matches the server configuration). For ops tooling, it is handy to use a
// much larger limit, in order to do things like clean-up problematic state in
// the ZK tree. For example, if a single znode has a huge number of children, it
// is possible for the response to a "list children" operation to exceed this
// buffer size and cause errors in clients. The only way to subsequently clean
// up the tree (by removing superfluous children) is to use a client configured
// with a larger buffer size that can successfully query for all of the child
// names and then remove them. (Note there are other tools that can list all of
// the child names without an increased buffer size in the client, but they work
// by inspecting the servers' transaction logs to enumerate children instead of
// sending an online request to a server.
func WithMaxBufferSize(maxBufferSize int) ConnOption {
	return func(c *Conn) {
		c.maxBufferSize = maxBufferSize
	}
}

// WithMaxConnBufferSize sets maximum buffer size used to send and encode
// packets to Zookeeper server. The standard Zookeeper client for java defaults
// to a limit of 1mb. This option should be used for non-standard server setup
// where znode is bigger than default 1mb.
func WithMaxConnBufferSize(maxBufferSize int) ConnOption {
	return func(c *Conn) {
		c.buf = make([]byte, max(maxBufferSize, 0))
	}
}

// Close will submit a close request with ZK and signal the connection to stop
// sending and receiving packets. It waits a limited time for the server to
// acknowledge the request and for the background goroutines to exit; an
// EventCallback that blocks can keep them running for longer.
func (c *Conn) Close() {
	first := false
	c.shouldQuitOnce.Do(func() {
		close(c.shouldQuit)
		first = true
	})
	if !first {
		<-c.closed
		return
	}
	defer close(c.closed)
	defer c.abort()

	rq := newRequest(c.nextXid(), opClose, &closeRequest{}, &closeResponse{}, nil)
	select {
	case c.sendChan <- rq:
	case <-c.done:
		return
	case <-time.After(c.connectTimeout * 2):
		c.logf("gave up trying to send opClose to server")
		return
	}

	// The client shuts itself down once it has the server's response.
	select {
	case <-c.done:
	case <-time.After(time.Second):
	}
}

// State returns the current state of the connection.
func (c *Conn) State() State {
	return State(c.state.Load())
}

// SessionID returns the current session id of the connection.
func (c *Conn) SessionID() int64 {
	return c.sessionID.Load()
}

// SetLogger sets the logger to be used for printing errors.
// Logger is an interface provided by this package. It is safe to call
// SetLogger while the connection is in use. A nil logger selects DefaultLogger.
func (c *Conn) SetLogger(l Logger) {
	if l == nil {
		l = DefaultLogger
	}
	c.logger.Store(&l)
}

// logf logs a problem.
func (c *Conn) logf(format string, args ...any) {
	(*c.logger.Load()).Printf(format, args...)
}

// infof logs an informational message, if those are enabled.
func (c *Conn) infof(format string, args ...any) {
	if !c.logInfo {
		return
	}
	if l, ok := (*c.logger.Load()).(slogLogger); ok {
		l.Infof(format, args...)
		return
	}
	c.logf(format, args...)
}

func (c *Conn) setTimeouts(sessionTimeoutMs int32) {
	c.sessionTimeoutMs.Store(sessionTimeoutMs)
	sessionTimeout := time.Duration(sessionTimeoutMs) * time.Millisecond
	c.recvTimeout = sessionTimeout * 2 / 3
	c.pingInterval = c.recvTimeout / 2
}

func (c *Conn) setState(state State) {
	c.state.Store(int32(state))
	c.sendEvent(Event{Type: EventSession, State: state, Server: c.Server()})
}

func (c *Conn) sendEvent(evt Event) {
	if c.eventCallback != nil {
		c.eventCallback(evt)
	}

	select {
	case c.eventChan <- evt:
	default:
		// panic("zk: event channel full - it must be monitored and never allowed to be full")
	}
}

func (c *Conn) connect(ctx context.Context) error {
	closing := func() error {
		c.setState(StateDisconnected)
		c.flushUnsentRequests(ErrClosing)
		return ErrClosing
	}

	pause := reconnectDelay(c.shortLived)
	var retryStart bool
	for {
		if ctx.Err() != nil {
			return closing()
		}

		c.serverMu.Lock()
		c.server, retryStart = c.hostProvider.Next()
		c.serverMu.Unlock()

		c.setState(StateConnecting)

		if retryStart {
			c.flushUnsentRequests(ErrNoServer)
			pause = time.Second
		}
		if pause > 0 {
			select {
			case <-time.After(pause):
				// pass
			case <-c.shouldQuit:
				return closing()
			}
			pause = 0
		}

		zkConn, err := c.dialer("tcp", c.Server(), c.connectTimeout)
		if err == nil {
			c.conn = zkConn
			c.setState(StateConnected)
			c.infof("connected to %s", c.Server())
			return nil
		}

		c.logf("failed to connect to %s: %v", c.Server(), err)
	}
}

// reconnectDelay returns how long to wait before connecting again after the
// given number of connections in a row turned out to be short-lived. Servers
// that accept the session only to drop it are probably in trouble already, and
// the HostProvider doesn't ask for a break since it has seen a success. The delay
// is random so that clients don't come back all at once.
func reconnectDelay(shortLived int) time.Duration {
	if shortLived == 0 {
		return 0
	}
	limit := min(50*time.Millisecond<<min(shortLived-1, 10), time.Second)
	return limit/2 + rand.N(limit/2)
}

// loop keeps the client connected until it is closed. Cancelling ctx drops the
// current connection and makes loop return.
func (c *Conn) loop(ctx context.Context) {
	for {
		if err := c.connect(ctx); err != nil {
			// c.Close() was called
			return
		}

		err := c.runConnection(ctx)
		c.setState(StateDisconnected)

		select {
		case <-c.shouldQuit:
			c.flushRequests(ErrClosing)
			return
		default:
		}

		if !errors.Is(err, ErrSessionExpired) {
			err = ErrConnectionClosed
		}
		c.flushRequests(err)

		if c.reconnectLatch != nil {
			select {
			case <-c.shouldQuit:
				return
			case <-c.reconnectLatch:
			}
		}
	}
}

// runConnection authenticates on the freshly dialed c.conn and serves requests
// until the connection ends. The error is non-nil if authentication failed.
func (c *Conn) runConnection(ctx context.Context) error {
	conn := c.conn
	defer conn.Close()

	// connCtx is done as soon as this connection is of no more use.
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	if err := c.authenticate(); err != nil {
		c.logf("authentication failed: %s", err)
		if errors.Is(err, ErrSessionExpired) {
			c.invalidateWatches(err)
		} else if !c.withholdZxid && c.refusedZxid(err) {
			c.logf("no server accepted the session for longer than its timeout, retrying without the last seen zxid")
			c.withholdZxid = true
		}
		return err
	}
	if c.withholdZxid {
		// The server may have an older state than the client has seen, so it can't
		// tell what has changed since then. Restoring watches relative to 0 makes
		// those fire that might have missed something.
		c.lastZxid.Store(0)
		c.withholdZxid = false
	}
	accepted := time.Now()
	defer func() {
		c.lastConnected = time.Now()
		if c.lastConnected.Sub(accepted) < time.Second {
			c.shortLived++
		} else {
			c.shortLived = 0
		}
	}()
	c.infof("authenticated: id=%d, timeout=%d", c.SessionID(), c.sessionTimeoutMs.Load())
	c.hostProvider.Connected() // mark success

	// Watches have to be restored relative to what was seen on the previous
	// connection, so build the requests before the receive loop moves lastZxid.
	setWatches := c.setWatchesRequests()

	var wg sync.WaitGroup
	wg.Go(func() {
		defer conn.Close() // causes recv loop to EOF/exit

		if err := c.resendZkAuthFn(connCtx, c); err != nil {
			c.logf("error in resending auth creds: %v", err)
			return
		}

		if err := c.sendLoop(connCtx); err != nil {
			c.logf("send loop terminated: %v", err)
		} else {
			c.infof("send loop terminated")
		}
	})
	wg.Go(func() {
		defer cancel() // tell send loop to exit

		var err error
		if c.debugCloseRecvLoop {
			err = errors.New("DEBUG: close recv loop")
		} else {
			err = c.recvLoop(conn)
		}
		switch {
		case err == nil:
			panic("zk: recvLoop should never return nil error")
		case errors.Is(err, io.EOF):
			// A regular disconnect.
			c.infof("recv loop terminated: %v", err)
		default:
			c.logf("recv loop terminated: %v", err)
		}
	})
	if len(setWatches) > 0 {
		wg.Go(func() { c.sendSetWatches(connCtx, setWatches) })
	}
	wg.Wait()
	return nil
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
func (c *Conn) refusedZxid(err error) bool {
	timeout := time.Duration(c.sessionTimeoutMs.Load()) * time.Millisecond
	return isHangup(err) && c.lastZxid.Load() != 0 && time.Since(c.lastConnected) > timeout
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

func (c *Conn) flushUnsentRequests(err error) {
	for {
		select {
		default:
			return
		case req := <-c.sendChan:
			req.fail(err)
		}
	}
}

// Send error to all pending requests and clear request map
func (c *Conn) flushRequests(err error) {
	c.requestsLock.Lock()
	requests := c.requests
	c.requests = make(map[int32]*request)
	c.requestsLock.Unlock()

	for _, req := range requests {
		req.fail(err)
	}
}

// takeRequest removes the pending request with the given xid and returns it.
func (c *Conn) takeRequest(xid int32) (*request, bool) {
	c.requestsLock.Lock()
	defer c.requestsLock.Unlock()
	req, ok := c.requests[xid]
	delete(c.requests, xid)
	return req, ok
}

// Send event to all interested watchers
func (c *Conn) notifyWatches(ev Event) {
	var wTypes []watchType
	switch ev.Type {
	case EventNodeCreated:
		wTypes = []watchType{watchTypeExist}
	case EventNodeDataChanged:
		wTypes = []watchType{watchTypeExist, watchTypeData}
	case EventNodeChildrenChanged:
		wTypes = []watchType{watchTypeChild}
	case EventNodeDeleted:
		wTypes = []watchType{watchTypeExist, watchTypeData, watchTypeChild}
	}

	var notify []chan Event
	c.watchersLock.Lock()
	for _, t := range wTypes {
		wpt := watchPathType{ev.Path, t}
		notify = append(notify, c.watchers[wpt]...)
		delete(c.watchers, wpt)
	}
	c.watchersLock.Unlock()

	for _, ch := range notify {
		ch <- ev
		close(ch)
	}
}

// Send error to all watchers and clear watchers map
func (c *Conn) invalidateWatches(err error) {
	// sendEvent runs user code, which must not happen with the lock held.
	c.watchersLock.Lock()
	invalidated := c.watchers
	c.watchers = make(map[watchPathType][]chan Event)
	c.watchersLock.Unlock()

	c.notifyNotWatching(invalidated, err)
}

// invalidateWatchesIn is like invalidateWatches for the watches in req only.
func (c *Conn) invalidateWatchesIn(req *setWatchesRequest, err error) {
	invalidated := make(map[watchPathType][]chan Event)
	c.watchersLock.Lock()
	for wType, paths := range map[watchType][]string{
		watchTypeData:  req.DataWatches,
		watchTypeExist: req.ExistWatches,
		watchTypeChild: req.ChildWatches,
	} {
		for _, path := range paths {
			wpt := watchPathType{path, wType}
			if watchers, ok := c.watchers[wpt]; ok {
				invalidated[wpt] = watchers
				delete(c.watchers, wpt)
			}
		}
	}
	c.watchersLock.Unlock()

	c.notifyNotWatching(invalidated, err)
}

// notifyNotWatching tells the owners of watches, which are not in c.watchers
// anymore, that there won't be another event.
func (c *Conn) notifyNotWatching(invalidated map[watchPathType][]chan Event, err error) {
	for pathType, watchers := range invalidated {
		ev := Event{Type: EventNotWatching, State: StateDisconnected, Path: pathType.path, Err: err}
		c.sendEvent(ev) // also publish globally
		for _, ch := range watchers {
			ch <- ev
			close(ch)
		}
	}
}

// setWatchesOverhead is the size of a packet with a setWatchesRequest without any
// paths: the header, the zxid and the lengths of three lists.
const setWatchesOverhead = 8 + 8 + 3*4

// setWatchesRequests returns the requests that restore all current watches.
func (c *Conn) setWatchesRequests() []*setWatchesRequest {
	c.watchersLock.Lock()
	defer c.watchersLock.Unlock()

	if len(c.watchers) == 0 {
		return nil
	}

	// NB: A ZK server, by default, rejects packets >1mb. So, if we have too
	// many watches to reset, we need to break this up into multiple packets
	// to avoid hitting that limit. Mirroring the Java client behavior: we are
	// conservative in that we limit requests to 128kb (since server limit is
	// is actually configurable and could conceivably be configured smaller
	// than default of 1mb).
	limit := min(128*1024, len(c.buf)-4) // the length of the packet comes on top
	if c.setWatchLimit > 0 {
		limit = c.setWatchLimit
	}

	var reqs []*setWatchesRequest
	var req *setWatchesRequest
	var sizeSoFar int

	lastZxid := c.lastZxid.Load()
	for pathType, watchers := range c.watchers {
		if len(watchers) == 0 {
			continue
		}
		addlLen := 4 + len(pathType.path)
		if req == nil || sizeSoFar+addlLen > limit {
			if req != nil {
				// add to set of requests that we'll send
				reqs = append(reqs, req)
			}
			sizeSoFar = setWatchesOverhead // fixed overhead of a set-watches packet
			req = &setWatchesRequest{
				RelativeZxid: lastZxid,
				DataWatches:  make([]string, 0),
				ExistWatches: make([]string, 0),
				ChildWatches: make([]string, 0),
			}
		}
		sizeSoFar += addlLen
		switch pathType.wType {
		case watchTypeData:
			req.DataWatches = append(req.DataWatches, pathType.path)
		case watchTypeExist:
			req.ExistWatches = append(req.ExistWatches, pathType.path)
		case watchTypeChild:
			req.ChildWatches = append(req.ChildWatches, pathType.path)
		}
	}
	if req != nil { // don't forget any trailing packet we were building
		reqs = append(reqs, req)
	}

	if c.setWatchCallback != nil && len(reqs) > 0 {
		c.setWatchCallback(reqs)
	}

	return reqs
}

// isConnectionLoss reports whether a request failed with err because there is no
// connection, rather than because of the request itself.
func isConnectionLoss(err error) bool {
	for _, target := range []error{ErrConnectionClosed, ErrSessionExpired, ErrNoServer, ErrClosing} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func (c *Conn) sendSetWatches(ctx context.Context, reqs []*setWatchesRequest) {
	// TODO: Pipeline these so queue all of them up before waiting on any
	// response. That will require some investigation to make sure there
	// aren't failure modes where a blocking write to the channel of requests
	// could hang indefinitely and cause this goroutine to leak...
	for _, req := range reqs {
		_, err := c.request(ctx, opSetWatches, req, &setWatchesResponse{}, nil)
		if err == nil {
			continue
		}
		c.logf("Failed to set previous watches: %v", err)
		if ctx.Err() != nil || isConnectionLoss(err) {
			return // they are restored on the next connection
		}
		// Trying again won't help, so don't let the owners wait forever.
		c.invalidateWatchesIn(req, err)
	}
}

// handshakeTimeout returns how long to wait for a server to accept the session.
// With a very short session timeout a slow server needs some extra time. Apart
// from that, waiting for longer than recvTimeout means to hang on to a dead
// connection while the session expires.
func handshakeTimeout(recvTimeout time.Duration) time.Duration {
	return min(recvTimeout*10, max(recvTimeout, 5*time.Second))
}

func (c *Conn) authenticate() error {
	buf := make([]byte, 256)

	lastZxid := c.lastZxid.Load()
	if c.withholdZxid {
		lastZxid = 0
	}

	// Encode and send a connect request.
	n, err := encodePacket(buf[4:], &connectRequest{
		ProtocolVersion: protocolVersion,
		LastZxidSeen:    lastZxid,
		TimeOut:         c.sessionTimeoutMs.Load(),
		SessionID:       c.SessionID(),
		Passwd:          c.passwd,
	})
	if err != nil {
		return err
	}

	binary.BigEndian.PutUint32(buf[:4], uint32(n))

	c.conn.SetDeadline(time.Now().Add(handshakeTimeout(c.recvTimeout)))
	defer c.conn.SetDeadline(time.Time{})
	_, err = c.conn.Write(buf[:n+4])
	if err != nil {
		return err
	}

	// Receive and decode a connect response.
	frame, err := c.readFrame(c.conn, buf)
	if err != nil {
		return err
	}

	r := connectResponse{}
	_, err = decodePacket(frame, &r)
	if err != nil {
		return err
	}
	if r.SessionID == 0 {
		c.sessionID.Store(0)
		c.passwd = emptyPassword
		c.lastZxid.Store(0)
		c.setState(StateExpired)
		return ErrSessionExpired
	}

	if r.TimeOut <= 0 {
		return fmt.Errorf("server granted an invalid session timeout of %d ms", r.TimeOut)
	}

	c.sessionID.Store(r.SessionID)
	c.setTimeouts(r.TimeOut)
	c.passwd = r.Passwd
	c.setState(StateHasSession)

	return nil
}

// sendData writes req to the connection. A non-nil error means the connection
// is no longer usable; problems with the request itself are only reported to
// whoever waits for it.
func (c *Conn) sendData(ctx context.Context, req *request) error {
	if req.settled.Load() {
		return nil // the caller gave up before the request was sent
	}

	header := &requestHeader{req.xid, req.opcode}
	n, err := encodePacket(c.buf[4:], header)
	if err != nil {
		req.fail(err)
		return nil
	}

	n2, err := encodePacket(c.buf[4+n:], req.pkt)
	if err != nil {
		req.fail(err)
		return nil
	}

	n += n2

	binary.BigEndian.PutUint32(c.buf[:4], uint32(n))

	if ctx.Err() != nil {
		req.fail(ErrConnectionClosed)
		return ErrConnectionClosed
	}
	c.requestsLock.Lock()
	c.requests[req.xid] = req
	c.requestsLock.Unlock()

	c.conn.SetWriteDeadline(time.Now().Add(c.recvTimeout))
	_, err = c.conn.Write(c.buf[:n+4])
	c.conn.SetWriteDeadline(time.Time{})
	if err != nil {
		c.takeRequest(req.xid)
		req.fail(fmt.Errorf("%w: %w", ErrConnectionClosed, err))
		c.conn.Close()
		return err
	}

	return nil
}

func (c *Conn) sendLoop(ctx context.Context) error {
	pingTicker := time.NewTicker(c.pingInterval)
	defer pingTicker.Stop()

	for {
		select {
		case req := <-c.sendChan:
			if err := c.sendData(ctx, req); err != nil {
				return err
			}
		case <-pingTicker.C:
			n, err := encodePacket(c.buf[4:], &requestHeader{Xid: -2, Opcode: opPing})
			if err != nil {
				panic("zk: opPing should never fail to serialize")
			}

			binary.BigEndian.PutUint32(c.buf[:4], uint32(n))

			c.conn.SetWriteDeadline(time.Now().Add(c.recvTimeout))
			_, err = c.conn.Write(c.buf[:n+4])
			c.conn.SetWriteDeadline(time.Time{})
			if err != nil {
				c.conn.Close()
				return err
			}
		case <-ctx.Done():
			return nil
		}
	}
}

// readFrame reads one length-prefixed packet, into buf if it fits. The result is
// only valid until buf is used again.
func (c *Conn) readFrame(conn net.Conn, buf []byte) ([]byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		return nil, fmt.Errorf("failed to read from connection: %w", err)
	}

	// The length is a signed integer on the wire.
	blen := int(int32(binary.BigEndian.Uint32(lenBuf[:])))
	if blen < 0 {
		return nil, fmt.Errorf("received packet from server with invalid length %d", blen)
	}
	if c.maxBufferSize > 0 && blen > c.maxBufferSize {
		return nil, fmt.Errorf("received packet from server with length %d, which exceeds max buffer size %d", blen, c.maxBufferSize)
	}
	if blen > cap(buf) {
		buf = make([]byte, blen)
	}
	buf = buf[:blen]

	if _, err := io.ReadFull(conn, buf); err != nil {
		return nil, fmt.Errorf("failed to read packet from connection: %w", err)
	}
	return buf, nil
}

// responseHeaderSize is the encoded size of a responseHeader.
const responseHeaderSize = 16

func (c *Conn) recvLoop(conn net.Conn) error {
	sz := bufferSize
	if c.maxBufferSize > 0 {
		sz = min(sz, c.maxBufferSize)
	}
	buf := make([]byte, sz)
	for {
		if err := conn.SetReadDeadline(time.Now().Add(c.recvTimeout)); err != nil {
			c.logf("failed to set connection deadline: %v", err)
		}
		frame, err := c.readFrame(conn, buf)
		conn.SetReadDeadline(time.Time{})
		if err != nil {
			return err
		}
		if cap(frame) > cap(buf) {
			buf = frame // keep the bigger buffer
		}
		if len(frame) < responseHeaderSize {
			return fmt.Errorf("received packet from server with length %d, which is too short for a response header", len(frame))
		}

		res := responseHeader{}
		if _, err := decodePacket(frame[:responseHeaderSize], &res); err != nil {
			return err
		}
		body := frame[responseHeaderSize:]

		switch {
		case res.Xid == -1:
			we := &watcherEvent{}
			if _, err := decodePacket(body, we); err != nil {
				return err
			}
			ev := Event{
				Type:  we.Type,
				State: we.State,
				Path:  we.Path,
				Err:   nil,
			}
			c.sendEvent(ev)
			c.notifyWatches(ev)
		case res.Xid == -2:
			// Ping response. Ignore.
		case res.Xid < 0:
			c.logf("Xid < 0 (%d) but not ping or watcher event", res.Xid)
		default:
			if res.Zxid > 0 {
				c.lastZxid.Store(res.Zxid)
			}

			req, ok := c.takeRequest(res.Xid)
			if !ok {
				c.logf("Response for unknown request with xid %d", res.Xid)
				continue
			}
			// Leave recvStruct alone if the caller has given up on the request.
			if req.settle() {
				if res.Err != 0 {
					err = res.Err.toError()
				} else {
					_, err = decodePacket(body, req.recvStruct)
				}
				if req.recvFunc != nil {
					req.recvFunc(req, &res, err)
				}
				req.recvChan <- err
			}
			if req.opcode == opClose {
				return io.EOF
			}
		}
	}
}

func (c *Conn) nextXid() int32 {
	return int32(c.xid.Add(1) & 0x7fffffff)
}

func (c *Conn) addWatcher(path string, watchType watchType) <-chan Event {
	c.watchersLock.Lock()
	defer c.watchersLock.Unlock()

	ch := make(chan Event, 1)
	wpt := watchPathType{path, watchType}
	c.watchers[wpt] = append(c.watchers[wpt], ch)
	return ch
}

// removeWatcher forgets about a channel returned by addWatcher, so that it can be
// garbage collected and isn't restored after reconnecting. The server isn't told;
// it has no more than one watch per path anyway.
func (c *Conn) removeWatcher(path string, watchType watchType, ch <-chan Event) {
	c.watchersLock.Lock()
	defer c.watchersLock.Unlock()

	wpt := watchPathType{path, watchType}
	watchers := slices.DeleteFunc(c.watchers[wpt], func(w chan Event) bool { return w == ch })
	if len(watchers) == 0 {
		delete(c.watchers, wpt)
	} else {
		c.watchers[wpt] = watchers
	}
}

// request sends a request and waits for its outcome. It gives up when ctx is
// done or the client is closed, in which case the server may or may not process
// the request.
//
// ok reports whether res was filled in by the server's response, if only
// partially because of an error.
func (c *Conn) request(ctx context.Context, opcode int32, req, res any, recvFunc func(*request, *responseHeader, error)) (ok bool, err error) {
	// Don't leave it to chance whether a request that can't succeed is sent.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	select {
	case <-c.shouldQuit:
		return false, ErrConnectionClosed
	default:
	}

	rq := newRequest(c.nextXid(), opcode, req, res, recvFunc)

	sendChan := c.sendChan
	for {
		var giveUp error
		select {
		case sendChan <- rq:
			sendChan = nil // sent, only wait from now on
			continue
		case err := <-rq.recvChan:
			return !errors.Is(err, ErrConnectionClosed), err
		case <-ctx.Done():
			giveUp = ctx.Err()
		case <-c.shouldQuit:
			giveUp = ErrConnectionClosed
		}
		if rq.settle() {
			return false, giveUp
		}
		// Too late to give up, the outcome is being delivered right now.
		err := <-rq.recvChan
		return !errors.Is(err, ErrConnectionClosed), err
	}
}

// AddAuth adds an authentication config to the connection.
func (c *Conn) AddAuth(scheme string, auth []byte) error {
	return c.AddAuthContext(context.Background(), scheme, auth)
}

// AddAuthContext is like AddAuth, but gives up when ctx is done.
func (c *Conn) AddAuthContext(ctx context.Context, scheme string, auth []byte) error {
	_, err := c.request(ctx, opSetAuth, &setAuthRequest{Type: 0, Scheme: scheme, Auth: auth}, &setAuthResponse{}, nil)

	if err != nil {
		return err
	}

	// Remember authdata so that it can be re-submitted on reconnect
	//
	// FIXME(prozlach): For now we treat "userfoo:passbar" and "userfoo:passbar2"
	// as two different entries, which will be re-submitted on reconnect. Some
	// research is needed on how ZK treats these cases and
	// then maybe switch to something like "map[username] = password" to allow
	// only single password for given user with users being unique.
	obj := authCreds{
		scheme: scheme,
		auth:   bytes.Clone(auth), // the caller may reuse it
	}

	c.credsMu.Lock()
	defer c.credsMu.Unlock()
	known := slices.ContainsFunc(c.creds, func(cred authCreds) bool {
		return cred.scheme == obj.scheme && bytes.Equal(cred.auth, obj.auth)
	})
	if !known {
		c.creds = append(c.creds, obj)
	}

	return nil
}

// Children returns the children of a znode.
func (c *Conn) Children(path string) ([]string, *Stat, error) {
	return c.ChildrenContext(context.Background(), path)
}

// ChildrenContext is like Children, but gives up when ctx is done.
func (c *Conn) ChildrenContext(ctx context.Context, path string) ([]string, *Stat, error) {
	if err := validatePath(path, false); err != nil {
		return nil, nil, err
	}

	res := &getChildren2Response{}
	ok, err := c.request(ctx, opGetChildren2, &getChildren2Request{Path: path, Watch: false}, res, nil)
	if !ok {
		return nil, nil, err
	}
	return res.Children, &res.Stat, err
}

// ChildrenW returns the children of a znode and sets a watch.
func (c *Conn) ChildrenW(path string) ([]string, *Stat, <-chan Event, error) {
	return c.ChildrenWContext(context.Background(), path)
}

// ChildrenWContext is like ChildrenW, but gives up when ctx is done.
func (c *Conn) ChildrenWContext(ctx context.Context, path string) ([]string, *Stat, <-chan Event, error) {
	if err := validatePath(path, false); err != nil {
		return nil, nil, nil, err
	}

	var ech <-chan Event
	res := &getChildren2Response{}
	_, err := c.request(ctx, opGetChildren2, &getChildren2Request{Path: path, Watch: true}, res, func(req *request, res *responseHeader, err error) {
		if err == nil {
			ech = c.addWatcher(path, watchTypeChild)
		}
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return res.Children, &res.Stat, ech, err
}

// Get gets the contents of a znode.
func (c *Conn) Get(path string) ([]byte, *Stat, error) {
	return c.GetContext(context.Background(), path)
}

// GetContext is like Get, but gives up when ctx is done.
func (c *Conn) GetContext(ctx context.Context, path string) ([]byte, *Stat, error) {
	if err := validatePath(path, false); err != nil {
		return nil, nil, err
	}

	res := &getDataResponse{}
	ok, err := c.request(ctx, opGetData, &getDataRequest{Path: path, Watch: false}, res, nil)
	if !ok {
		return nil, nil, err
	}
	return res.Data, &res.Stat, err
}

// GetW returns the contents of a znode and sets a watch
func (c *Conn) GetW(path string) ([]byte, *Stat, <-chan Event, error) {
	return c.GetWContext(context.Background(), path)
}

// GetWContext is like GetW, but gives up when ctx is done.
func (c *Conn) GetWContext(ctx context.Context, path string) ([]byte, *Stat, <-chan Event, error) {
	if err := validatePath(path, false); err != nil {
		return nil, nil, nil, err
	}

	var ech <-chan Event
	res := &getDataResponse{}
	_, err := c.request(ctx, opGetData, &getDataRequest{Path: path, Watch: true}, res, func(req *request, res *responseHeader, err error) {
		if err == nil {
			ech = c.addWatcher(path, watchTypeData)
		}
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return res.Data, &res.Stat, ech, err
}

// Set updates the contents of a znode.
func (c *Conn) Set(path string, data []byte, version int32) (*Stat, error) {
	return c.SetContext(context.Background(), path, data, version)
}

// SetContext is like Set, but gives up when ctx is done.
func (c *Conn) SetContext(ctx context.Context, path string, data []byte, version int32) (*Stat, error) {
	if err := validatePath(path, false); err != nil {
		return nil, err
	}

	res := &setDataResponse{}
	ok, err := c.request(ctx, opSetData, &SetDataRequest{path, data, version}, res, nil)
	if !ok {
		return nil, err
	}
	return &res.Stat, err
}

// Create creates a znode.
// The returned path is the new path assigned by the server, it may not be the
// same as the input, for example when creating a sequence znode the returned path
// will be the input path with a sequence number appended.
func (c *Conn) Create(path string, data []byte, flags int32, acl []ACL) (string, error) {
	return c.CreateContext(context.Background(), path, data, flags, acl)
}

// CreateContext is like Create, but gives up when ctx is done.
func (c *Conn) CreateContext(ctx context.Context, path string, data []byte, flags int32, acl []ACL) (string, error) {
	createMode, err := parseCreateMode(flags)
	if err != nil {
		return "", err
	}

	if err := validatePath(path, createMode.isSequential); err != nil {
		return "", err
	}

	if createMode.isTTL {
		return "", fmt.Errorf("Create with TTL flag disallowed: %w", ErrInvalidFlags)
	}

	res := &createResponse{}
	ok, err := c.request(ctx, createOpCode(createMode), &CreateRequest{path, data, acl, createMode.flag}, res, nil)
	if !ok {
		return "", err
	}
	return res.Path, err
}

// CreateContainer creates a container znode and returns the path.
//
// Containers cannot be ephemeral or sequential, or have TTLs.
// Ensure that we reject flags for TTL, Sequence, and Ephemeral.
func (c *Conn) CreateContainer(path string, data []byte, flag int32, acl []ACL) (string, error) {
	return c.CreateContainerContext(context.Background(), path, data, flag, acl)
}

// CreateContainerContext is like CreateContainer, but gives up when ctx is done.
func (c *Conn) CreateContainerContext(ctx context.Context, path string, data []byte, flag int32, acl []ACL) (string, error) {
	createMode, err := parseCreateMode(flag)
	if err != nil {
		return "", err
	}

	if err := validatePath(path, createMode.isSequential); err != nil {
		return "", err
	}

	if !createMode.isContainer {
		return "", fmt.Errorf("CreateContainer requires container flag: %w", ErrInvalidFlags)
	}

	res := &createResponse{}
	_, err = c.request(ctx, opCreateContainer, &CreateRequest{path, data, acl, createMode.flag}, res, nil)
	return res.Path, err
}

// CreateTTL creates a TTL znode, which will be automatically deleted by server after the TTL.
func (c *Conn) CreateTTL(path string, data []byte, flag int32, acl []ACL, ttl time.Duration) (string, error) {
	return c.CreateTTLContext(context.Background(), path, data, flag, acl, ttl)
}

// CreateTTLContext is like CreateTTL, but gives up when ctx is done.
func (c *Conn) CreateTTLContext(ctx context.Context, path string, data []byte, flag int32, acl []ACL, ttl time.Duration) (string, error) {
	createMode, err := parseCreateMode(flag)
	if err != nil {
		return "", err
	}

	if err := validatePath(path, createMode.isSequential); err != nil {
		return "", err
	}

	if !createMode.isTTL {
		return "", fmt.Errorf("CreateTTL requires TTL flag: %w", ErrInvalidFlags)
	}

	res := &createResponse{}
	_, err = c.request(ctx, opCreateTTL, &CreateTTLRequest{path, data, acl, createMode.flag, ttl.Milliseconds()}, res, nil)
	return res.Path, err
}

// CreateProtectedEphemeralSequential fixes a race condition if the server crashes
// after it creates the node. On reconnect the session may still be valid so the
// ephemeral node still exists. Therefore, on reconnect we need to check if a node
// with a GUID generated on create exists.
func (c *Conn) CreateProtectedEphemeralSequential(path string, data []byte, acl []ACL) (string, error) {
	return c.CreateProtectedEphemeralSequentialContext(context.Background(), path, data, acl)
}

// CreateProtectedEphemeralSequentialContext is like
// CreateProtectedEphemeralSequential, but gives up when ctx is done. If the
// node may have been created by then, it is removed in the background.
func (c *Conn) CreateProtectedEphemeralSequentialContext(ctx context.Context, path string, data []byte, acl []ACL) (string, error) {
	if err := validatePath(path, true); err != nil {
		return "", err
	}

	var guid [16]byte
	crand.Read(guid[:]) // never fails

	// path is valid, so it contains at least one slash.
	slash := strings.LastIndex(path, "/")
	dir, name := path[:slash], path[slash+1:]
	protectedName := protectedPrefix + hex.EncodeToString(guid[:]) + "-" + name
	// The parent in a form that is a valid path by itself.
	parent := dir
	if parent == "" {
		parent = "/"
	}

	var err error
	for range 3 {
		var newPath string
		newPath, err = c.CreateContext(ctx, dir+"/"+protectedName, data, FlagEphemeral|FlagSequence, acl)
		switch {
		case err == nil:
			return newPath, nil
		case errors.Is(err, ErrSessionExpired):
			// No need to search for the node since it can't exist. Just try again.
		case errors.Is(err, ErrConnectionClosed):
			children, _, err := c.ChildrenContext(ctx, parent)
			if err != nil {
				c.removeAbandoned(parent, protectedName)
				return "", err
			}
			for _, child := range children {
				if strings.HasPrefix(child, protectedName) {
					return dir + "/" + child, nil
				}
			}
		case ctx.Err() != nil:
			c.removeAbandoned(parent, protectedName)
			return "", err
		default:
			return "", err
		}
	}
	return "", err
}

// removeAbandoned deletes, in the background, the ephemeral children of parent
// whose names start with prefix. It is for nodes whose creator gave up on them,
// which would otherwise stay around for as long as the session does.
func (c *Conn) removeAbandoned(parent, prefix string) {
	remove := func(ctx context.Context) error {
		children, _, err := c.ChildrenContext(ctx, parent)
		if err != nil {
			return err
		}
		for _, child := range children {
			if !strings.HasPrefix(child, prefix) {
				continue
			}
			err := c.DeleteContext(ctx, strings.TrimSuffix(parent, "/")+"/"+child, -1)
			if err != nil && !errors.Is(err, ErrNoNode) {
				return err
			}
		}
		return nil
	}

	go func() {
		// If the server can't be reached for this long, it expires the session
		// and removes the nodes itself.
		timeout := time.Duration(c.sessionTimeoutMs.Load()) * time.Millisecond
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		for {
			err := remove(ctx)
			if err == nil || errors.Is(err, ErrNoNode) || errors.Is(err, ErrNoAuth) || errors.Is(err, ErrSessionExpired) {
				return
			}
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				c.logf("failed to remove abandoned node %q below %q: %v", prefix, parent, err)
				return
			case <-c.shouldQuit:
				return // ends the session, and the nodes with it
			}
		}
	}()
}

// Delete deletes a znode.
func (c *Conn) Delete(path string, version int32) error {
	return c.DeleteContext(context.Background(), path, version)
}

// DeleteContext is like Delete, but gives up when ctx is done.
func (c *Conn) DeleteContext(ctx context.Context, path string, version int32) error {
	if err := validatePath(path, false); err != nil {
		return err
	}

	_, err := c.request(ctx, opDelete, &DeleteRequest{path, version}, &deleteResponse{}, nil)
	return err
}

// Exists tells the existence of a znode.
func (c *Conn) Exists(path string) (bool, *Stat, error) {
	return c.ExistsContext(context.Background(), path)
}

// ExistsContext is like Exists, but gives up when ctx is done.
func (c *Conn) ExistsContext(ctx context.Context, path string) (bool, *Stat, error) {
	if err := validatePath(path, false); err != nil {
		return false, nil, err
	}

	res := &existsResponse{}
	ok, err := c.request(ctx, opExists, &existsRequest{Path: path, Watch: false}, res, nil)
	if !ok {
		return false, nil, err
	}
	if errors.Is(err, ErrNoNode) {
		return false, &res.Stat, nil
	}
	return err == nil, &res.Stat, err
}

// ExistsW tells the existence of a znode and sets a watch.
func (c *Conn) ExistsW(path string) (bool, *Stat, <-chan Event, error) {
	return c.ExistsWContext(context.Background(), path)
}

// ExistsWContext is like ExistsW, but gives up when ctx is done.
func (c *Conn) ExistsWContext(ctx context.Context, path string) (bool, *Stat, <-chan Event, error) {
	if err := validatePath(path, false); err != nil {
		return false, nil, nil, err
	}

	var ech <-chan Event
	res := &existsResponse{}
	_, err := c.request(ctx, opExists, &existsRequest{Path: path, Watch: true}, res, func(req *request, res *responseHeader, err error) {
		if err == nil {
			ech = c.addWatcher(path, watchTypeData)
		} else if errors.Is(err, ErrNoNode) {
			ech = c.addWatcher(path, watchTypeExist)
		}
	})
	exists := true
	if errors.Is(err, ErrNoNode) {
		exists = false
		err = nil
	}
	if err != nil {
		return false, nil, nil, err
	}
	return exists, &res.Stat, ech, err
}

// GetACL gets the ACLs of a znode.
func (c *Conn) GetACL(path string) ([]ACL, *Stat, error) {
	return c.GetACLContext(context.Background(), path)
}

// GetACLContext is like GetACL, but gives up when ctx is done.
func (c *Conn) GetACLContext(ctx context.Context, path string) ([]ACL, *Stat, error) {
	if err := validatePath(path, false); err != nil {
		return nil, nil, err
	}

	res := &getAclResponse{}
	ok, err := c.request(ctx, opGetAcl, &getAclRequest{Path: path}, res, nil)
	if !ok {
		return nil, nil, err
	}
	return res.Acl, &res.Stat, err
}

// SetACL updates the ACLs of a znode.
func (c *Conn) SetACL(path string, acl []ACL, version int32) (*Stat, error) {
	return c.SetACLContext(context.Background(), path, acl, version)
}

// SetACLContext is like SetACL, but gives up when ctx is done.
func (c *Conn) SetACLContext(ctx context.Context, path string, acl []ACL, version int32) (*Stat, error) {
	if err := validatePath(path, false); err != nil {
		return nil, err
	}

	res := &setAclResponse{}
	ok, err := c.request(ctx, opSetAcl, &setAclRequest{Path: path, Acl: acl, Version: version}, res, nil)
	if !ok {
		return nil, err
	}
	return &res.Stat, err
}

// Sync flushes the channel between process and the leader of a given znode,
// you may need it if you want identical views of ZooKeeper data for 2 client instances.
// Please refer to the "Consistency Guarantees" section of ZK document for more details.
func (c *Conn) Sync(path string) (string, error) {
	return c.SyncContext(context.Background(), path)
}

// SyncContext is like Sync, but gives up when ctx is done.
func (c *Conn) SyncContext(ctx context.Context, path string) (string, error) {
	if err := validatePath(path, false); err != nil {
		return "", err
	}

	res := &syncResponse{}
	ok, err := c.request(ctx, opSync, &syncRequest{Path: path}, res, nil)
	if !ok {
		return "", err
	}
	return res.Path, err
}

// MultiResponse is the result of a Multi call.
type MultiResponse struct {
	Stat   *Stat
	String string
	Error  error
}

// Multi executes multiple ZooKeeper operations or none of them. The provided
// ops must be one of *CreateRequest, *DeleteRequest, *SetDataRequest, or
// *CheckVersionRequest.
func (c *Conn) Multi(ops ...any) ([]MultiResponse, error) {
	return c.MultiContext(context.Background(), ops...)
}

// MultiContext is like Multi, but gives up when ctx is done.
func (c *Conn) MultiContext(ctx context.Context, ops ...any) ([]MultiResponse, error) {
	req := &multiRequest{
		Ops:        make([]multiRequestOp, 0, len(ops)),
		DoneHeader: multiHeader{Type: -1, Done: true, Err: -1},
	}
	for _, op := range ops {
		var opCode int32
		switch op := op.(type) {
		case *CreateRequest:
			if op == nil {
				return nil, errors.New("zk: nil operation")
			}
			createMode, err := parseCreateMode(op.Flags)
			if err != nil {
				return nil, err
			}
			if createMode.isTTL {
				return nil, fmt.Errorf("Multi can't create nodes with a TTL: %w", ErrInvalidFlags)
			}
			opCode = createOpCode(createMode)
		case *SetDataRequest:
			opCode = opSetData
		case *DeleteRequest:
			opCode = opDelete
		case *CheckVersionRequest:
			opCode = opCheck
		default:
			return nil, fmt.Errorf("unknown operation type %T", op)
		}
		req.Ops = append(req.Ops, multiRequestOp{multiHeader{opCode, false, -1}, op})
	}
	res := &multiResponse{}
	ok, err := c.request(ctx, opMulti, req, res, nil)
	if !ok {
		return nil, err
	}
	mr := make([]MultiResponse, len(res.Ops))
	for i, op := range res.Ops {
		mr[i] = MultiResponse{Stat: op.Stat, String: op.String, Error: op.Err.toError()}
	}
	return mr, err
}

// IncrementalReconfig is the zookeeper reconfiguration api that allows adding and removing servers
// by lists of members. For more info refer to the ZK documentation.
//
// An optional version allows for conditional reconfigurations, -1 ignores the condition.
//
// Returns the new configuration znode stat.
func (c *Conn) IncrementalReconfig(joining, leaving []string, version int64) (*Stat, error) {
	return c.IncrementalReconfigContext(context.Background(), joining, leaving, version)
}

// IncrementalReconfigContext is like IncrementalReconfig, but gives up when ctx is done.
func (c *Conn) IncrementalReconfigContext(ctx context.Context, joining, leaving []string, version int64) (*Stat, error) {
	// TODO: validate the shape of the member string to give early feedback.
	request := &reconfigRequest{
		JoiningServers: []byte(strings.Join(joining, ",")),
		LeavingServers: []byte(strings.Join(leaving, ",")),
		CurConfigId:    version,
	}

	return c.internalReconfig(ctx, request)
}

// Reconfig is the non-incremental update functionality for Zookeeper where the list provided
// is the entire new member list. For more info refer to the ZK documentation.
//
// An optional version allows for conditional reconfigurations, -1 ignores the condition.
//
// Returns the new configuration znode stat.
func (c *Conn) Reconfig(members []string, version int64) (*Stat, error) {
	return c.ReconfigContext(context.Background(), members, version)
}

// ReconfigContext is like Reconfig, but gives up when ctx is done.
func (c *Conn) ReconfigContext(ctx context.Context, members []string, version int64) (*Stat, error) {
	request := &reconfigRequest{
		NewMembers:  []byte(strings.Join(members, ",")),
		CurConfigId: version,
	}

	return c.internalReconfig(ctx, request)
}

func (c *Conn) internalReconfig(ctx context.Context, request *reconfigRequest) (*Stat, error) {
	response := &reconfigReponse{}
	_, err := c.request(ctx, opReconfig, request, response, nil)
	return &response.Stat, err
}

// Server returns the current or last-connected server name.
func (c *Conn) Server() string {
	c.serverMu.Lock()
	defer c.serverMu.Unlock()
	return c.server
}

// resendZkAuth re-submits all credentials. ctx is done when the current
// connection is lost.
func resendZkAuth(ctx context.Context, c *Conn) error {
	c.credsMu.Lock()
	defer c.credsMu.Unlock()

	c.infof("re-submitting `%d` credentials after reconnect", len(c.creds))

	for _, cred := range c.creds {
		select {
		case <-ctx.Done():
			return nil
		case <-c.shouldQuit:
			return nil
		default:
		}

		// do not use the public API for auth since it depends on the send/recv loops
		// that are waiting for this to return
		rq := newRequest(
			c.nextXid(),
			opSetAuth,
			&setAuthRequest{Type: 0, Scheme: cred.scheme, Auth: cred.auth},
			&setAuthResponse{},
			nil, /* recvFunc*/
		)
		if err := c.sendData(ctx, rq); err != nil {
			return fmt.Errorf("failed to send auth request: %w", err)
		}

		select {
		case err := <-rq.recvChan:
			if err != nil {
				return fmt.Errorf("failed connection setAuth request: %w", err)
			}
		case <-ctx.Done():
			c.logf("recv closed, cancel re-submitting credentials")
			return nil
		case <-c.shouldQuit:
			c.logf("should quit, cancel re-submitting credentials")
			return nil
		}
	}

	return nil
}

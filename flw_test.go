package zk

import (
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"time"
)

var (
	zkSrvrOut = `Zookeeper version: 3.4.6-1569965, built on 02/20/2014 09:09 GMT
Latency min/avg/max: 0/1/10
Received: 4207
Sent: 4220
Connections: 81
Outstanding: 1
Zxid: 0x110a7a8f37
Mode: leader
Node count: 306
`
	zkConsOut = ` /10.42.45.231:45361[1](queued=0,recved=9435,sent=9457,sid=0x94c2989e04716b5,lop=PING,est=1427238717217,to=20001,lcxid=0x55120915,lzxid=0xffffffffffffffff,lresp=1427259255908,llat=0,minlat=0,avglat=1,maxlat=17)
 /10.55.33.98:34342[1](queued=0,recved=9338,sent=9350,sid=0x94c2989e0471731,lop=PING,est=1427238849319,to=20001,lcxid=0x55120944,lzxid=0xffffffffffffffff,lresp=1427259252294,llat=0,minlat=0,avglat=1,maxlat=18)
 /10.44.145.114:46556[1](queued=0,recved=109253,sent=109617,sid=0x94c2989e0471709,lop=DELE,est=1427238791305,to=20001,lcxid=0x55139618,lzxid=0x110a7b187d,lresp=1427259257423,llat=2,minlat=0,avglat=1,maxlat=23)

`
)

func TestFLWRuok(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	go tcpServer(l, "")

	oks := FLWRuok([]string{l.Addr().String()}, time.Second*10)
	if len(oks) == 0 {
		t.Errorf("no values returned")
	}
	if !oks[0] {
		t.Errorf("instance should be marked as OK")
	}

	//
	// Confirm that it also returns false for dead instances
	//
	l, err = net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	go tcpServer(l, "dead")

	oks = FLWRuok([]string{l.Addr().String()}, time.Second*10)
	if len(oks) == 0 {
		t.Errorf("no values returned")
	}
	if oks[0] {
		t.Errorf("instance should be marked as not OK")
	}
}

func TestFLWSrvr(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	go tcpServer(l, "")

	statsSlice, ok := FLWSrvr([]string{l.Addr().String()}, time.Second*10)
	if !ok {
		t.Errorf("failure indicated on 'srvr' parsing")
	}
	if len(statsSlice) == 0 {
		t.Errorf("no *ServerStats instances returned")
	}

	stats := statsSlice[0]

	if stats.Error != nil {
		t.Fatalf("error seen in stats: %v", stats.Error)
	}

	if stats.Sent != 4220 {
		t.Errorf("Sent != 4220")
	}

	if stats.Received != 4207 {
		t.Errorf("Received != 4207")
	}

	if stats.NodeCount != 306 {
		t.Errorf("NodeCount != 306")
	}

	if stats.MinLatency != 0 {
		t.Errorf("MinLatency != 0")
	}

	if stats.AvgLatency != 1 {
		t.Errorf("AvgLatency != 1")
	}

	if stats.MaxLatency != 10 {
		t.Errorf("MaxLatency != 10")
	}

	if stats.Connections != 81 {
		t.Errorf("Connection != 81")
	}

	if stats.Outstanding != 1 {
		t.Errorf("Outstanding != 1")
	}

	if stats.Epoch != 17 {
		t.Errorf("Epoch != 17")
	}

	if stats.Counter != 175804215 {
		t.Errorf("Counter != 175804215")
	}

	if stats.Mode != ModeLeader {
		t.Errorf("Mode != ModeLeader")
	}

	if stats.Version != "3.4.6-1569965" {
		t.Errorf("Version expected: 3.4.6-1569965")
	}
}

// Current ZooKeeper releases print the build date in ISO format.
func TestSrvrBuildDate(t *testing.T) {
	const out = `Zookeeper version: 3.9.7-0cc8919035e246f6a6e3ebb4ef1df15c4243bce7, built on 2026-10-22 14:12 UTC
Latency min/avg/max: 0/0.0/0
Received: 1
Sent: 0
Connections: 1
Outstanding: 0
Zxid: 0x0
Mode: standalone
Node count: 5
`
	m := srvrRegexp.FindStringSubmatch(out)
	if m == nil {
		t.Fatal("output not recognized")
	}
	got, err := parseBuildTime(m[2])
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, time.October, 22, 14, 12, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestFLWCons(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	go tcpServer(l, "")

	clients, ok := FLWCons([]string{l.Addr().String()}, time.Second*10)
	if !ok {
		t.Errorf("failure indicated on 'cons' parsing")
	}
	if len(clients) == 0 {
		t.Errorf("no *ServerClients instances returned")
	}

	results := []*ServerClient{
		{
			Queued:        0,
			Received:      9435,
			Sent:          9457,
			SessionID:     669956116721374901,
			LastOperation: "PING",
			Established:   time.Unix(1427238717217, 0),
			Timeout:       20001,
			Lcxid:         1427245333,
			Lzxid:         -1,
			LastResponse:  time.Unix(1427259255908, 0),
			LastLatency:   0,
			MinLatency:    0,
			AvgLatency:    1,
			MaxLatency:    17,
			Addr:          "10.42.45.231:45361",
		},
		{
			Queued:        0,
			Received:      9338,
			Sent:          9350,
			SessionID:     669956116721375025,
			LastOperation: "PING",
			Established:   time.Unix(1427238849319, 0),
			Timeout:       20001,
			Lcxid:         1427245380,
			Lzxid:         -1,
			LastResponse:  time.Unix(1427259252294, 0),
			LastLatency:   0,
			MinLatency:    0,
			AvgLatency:    1,
			MaxLatency:    18,
			Addr:          "10.55.33.98:34342",
		},
		{
			Queued:        0,
			Received:      109253,
			Sent:          109617,
			SessionID:     669956116721374985,
			LastOperation: "DELE",
			Established:   time.Unix(1427238791305, 0),
			Timeout:       20001,
			Lcxid:         1427346968,
			Lzxid:         73190283389,
			LastResponse:  time.Unix(1427259257423, 0),
			LastLatency:   2,
			MinLatency:    0,
			AvgLatency:    1,
			MaxLatency:    23,
			Addr:          "10.44.145.114:46556",
		},
	}

	for _, z := range clients {
		if z.Error != nil {
			t.Errorf("error seen: %v", z.Error)
		}

		for i, v := range z.Clients {
			c := results[i]

			if v.Error != nil {
				t.Errorf("client error seen: %v", v.Error)
			}

			if v.Queued != c.Queued {
				t.Errorf("Queued value mismatch (%d/%d)", v.Queued, c.Queued)
			}

			if v.Received != c.Received {
				t.Errorf("Received value mismatch (%d/%d)", v.Received, c.Received)
			}

			if v.Sent != c.Sent {
				t.Errorf("Sent value mismatch (%d/%d)", v.Sent, c.Sent)
			}

			if v.SessionID != c.SessionID {
				t.Errorf("SessionID value mismatch (%d/%d)", v.SessionID, c.SessionID)
			}

			if v.LastOperation != c.LastOperation {
				t.Errorf("LastOperation value mismatch ('%v'/'%v')", v.LastOperation, c.LastOperation)
			}

			if v.Timeout != c.Timeout {
				t.Errorf("Timeout value mismatch (%d/%d)", v.Timeout, c.Timeout)
			}

			if v.Lcxid != c.Lcxid {
				t.Errorf("Lcxid value mismatch (%d/%d)", v.Lcxid, c.Lcxid)
			}

			if v.Lzxid != c.Lzxid {
				t.Errorf("Lzxid value mismatch (%d/%d)", v.Lzxid, c.Lzxid)
			}

			if v.LastLatency != c.LastLatency {
				t.Errorf("LastLatency value mismatch (%d/%d)", v.LastLatency, c.LastLatency)
			}

			if v.MinLatency != c.MinLatency {
				t.Errorf("MinLatency value mismatch (%d/%d)", v.MinLatency, c.MinLatency)
			}

			if v.AvgLatency != c.AvgLatency {
				t.Errorf("AvgLatency value mismatch (%d/%d)", v.AvgLatency, c.AvgLatency)
			}

			if v.MaxLatency != c.MaxLatency {
				t.Errorf("MaxLatency value mismatch (%d/%d)", v.MaxLatency, c.MaxLatency)
			}

			if v.Addr != c.Addr {
				t.Errorf("Addr value mismatch ('%v'/'%v')", v.Addr, c.Addr)
			}

			if !c.Established.Equal(v.Established) {
				t.Errorf("Established value mismatch (%v/%v)", c.Established, v.Established)
			}

			if !c.LastResponse.Equal(v.LastResponse) {
				t.Errorf("Established value mismatch (%v/%v)", c.LastResponse, v.LastResponse)
			}
		}
	}
}

func tcpServer(listener net.Listener, thing string) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		go connHandler(conn, thing)
	}
}

func connHandler(conn net.Conn, thing string) {
	defer conn.Close()

	data := make([]byte, 4)

	_, err := conn.Read(data)
	if err != nil {
		return
	}

	switch string(data) {
	case "ruok":
		switch thing {
		case "dead":
			return
		default:
			conn.Write([]byte("imok"))
		}
	case "srvr":
		switch thing {
		case "dead":
			return
		default:
			conn.Write([]byte(zkSrvrOut))
		}
	case "cons":
		switch thing {
		case "dead":
			return
		default:
			conn.Write([]byte(zkConsOut))
		}
	default:
		conn.Write([]byte("This ZooKeeper instance is not currently serving requests."))
	}
}

// Connections without a session used to be reported as a failure.
func TestFLWConsWithoutSession(t *testing.T) {
	const session = `,sid=0x94c2989e04716b5,lop=PING,est=1427238717217,to=20001,lcxid=0x55120915,` +
		`lzxid=0xffffffffffffffff,lresp=1427259255908,llat=0,minlat=0,avglat=1,maxlat=17)`
	tests := []struct {
		name, out string
		addrs     []string
		ok        bool
	}{
		{"own connection", " /10.0.2.100:47142[0](queued=0,recved=1,sent=0)\n /10.0.2.100:47143[1](queued=0,recved=2,sent=3" + session + "\n\n",
			[]string{"10.0.2.100:47142", "10.0.2.100:47143"}, true},
		{"IPv6", " /[0:0:0:0:0:0:0:1]:47142[0](queued=0,recved=1,sent=0)\n", []string{"[0:0:0:0:0:0:0:1]:47142"}, true},
		{"garbage", "what\n /10.0.2.100:47142[0](queued=0,recved=1,sent=0)\n", []string{"10.0.2.100:47142"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			go func() {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				io.ReadFull(conn, make([]byte, 4))
				io.WriteString(conn, tt.out)
			}()

			res, ok := FLWCons([]string{l.Addr().String()}, 10*time.Second)
			if ok != tt.ok || (res[0].Error == nil) != tt.ok {
				t.Errorf("got %v with error %v, want %v", ok, res[0].Error, tt.ok)
			}
			var addrs []string
			for _, c := range res[0].Clients {
				addrs = append(addrs, c.Addr)
			}
			if !slices.Equal(addrs, tt.addrs) {
				t.Errorf("got clients %q, want %q", addrs, tt.addrs)
			}
		})
	}
}

func TestIntegration_FLWCons(t *testing.T) {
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
	if _, _, err := zk.Get("/"); err != nil {
		t.Fatal(err)
	}

	res, ok := FLWCons([]string{fmt.Sprintf("127.0.0.1:%d", ts.Servers[0].Port)}, 10*time.Second)
	if !ok || res[0].Error != nil {
		t.Fatalf("got %v with error %v", ok, res[0].Error)
	}
	if !slices.ContainsFunc(res[0].Clients, func(c *ServerClient) bool { return c.SessionID == zk.SessionID() }) {
		t.Errorf("session %#x is not among the clients", zk.SessionID())
	}
}

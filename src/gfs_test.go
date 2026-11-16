package main

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// startMaster starts a master on a free port and returns it with its address.
func startMaster(t *testing.T) (*master, string) {
	t.Helper()
	m, err := newMaster(0)
	if err != nil {
		t.Fatalf("newMaster: %v", err)
	}
	t.Cleanup(func() { m.ln.Close() })
	return m, m.ln.Addr().String()
}

// startChunkServers starts n chunkservers registered with the master at addr.
func startChunkServers(t *testing.T, addr string, n int) []*chunkServer {
	t.Helper()
	var css []*chunkServer
	for i := 0; i < n; i++ {
		cs, err := newChunkServer(addr, 0)
		if err != nil {
			t.Fatalf("newChunkServer %d: %v", i, err)
		}
		css = append(css, cs)
	}
	t.Cleanup(func() {
		for _, cs := range css {
			select {
			case <-cs.done: // already stopped by the test
			default:
				cs.stop()
			}
		}
	})
	return css
}

// newTestClient connects a client and closes its connection when the test ends.
func newTestClient(t *testing.T, addr string) Client {
	t.Helper()
	c, err := NewClient(addr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { c.(*client).conn.Close() })
	return c
}

// numChunkServers reads how many chunkservers the master currently knows.
func numChunkServers(m *master) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.chunkServers)
}

// eventually polls cond until it is true or d has passed.
func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", d, what)
}

func mustOK(t *testing.T, err error, what string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: unexpected error: %v", what, err)
	}
}

func mustFail(t *testing.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected an error, got nil", what)
	}
}

// ---------------------------------------------------------------------------
// Create
// ---------------------------------------------------------------------------

func TestCreate(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr)

	mustOK(t, c.Create("a"), "create a")
	mustFail(t, c.Create("a"), "create a again")
	mustOK(t, c.Create("b"), "create b")
}

func TestFilesSharedAcrossClients(t *testing.T) {
	_, addr := startMaster(t)
	c1 := newTestClient(t, addr)
	c2 := newTestClient(t, addr)

	mustOK(t, c1.Create("shared"), "c1 create")
	mustOK(t, c2.Open("shared"), "c2 opens file created by c1")
	mustFail(t, c2.Create("shared"), "c2 creates same path")
}

func TestConcurrentCreateOneWinner(t *testing.T) {
	_, addr := startMaster(t)
	const n = 16

	// One client per goroutine: a client is not goroutine-safe.
	clients := make([]Client, n)
	for i := range clients {
		clients[i] = newTestClient(t, addr)
	}

	var wg sync.WaitGroup
	results := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = clients[i].Create("contested")
		}(i)
	}
	wg.Wait()

	wins := 0
	for _, err := range results {
		if err == nil {
			wins++
		}
	}
	if wins != 1 {
		t.Fatalf("%d concurrent creates succeeded, want exactly 1", wins)
	}
}

// ---------------------------------------------------------------------------
// Open / Close
// ---------------------------------------------------------------------------

func TestOpenClose(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr)

	mustFail(t, c.Open("missing"), "open missing file")
	mustFail(t, c.Close("missing"), "close missing file")

	mustOK(t, c.Create("f"), "create f")
	mustFail(t, c.Close("f"), "close a file that was never opened")
	mustOK(t, c.Open("f"), "open f")
	mustOK(t, c.Open("f"), "open f again (already open)")
	mustOK(t, c.Close("f"), "close f")
	mustFail(t, c.Close("f"), "double close")
}

func TestOpenLimit(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr)

	for i := 0; i <= maxOpenFiles; i++ {
		mustOK(t, c.Create(fmt.Sprintf("f%d", i)), "create")
	}
	for i := 0; i < maxOpenFiles; i++ {
		mustOK(t, c.Open(fmt.Sprintf("f%d", i)), fmt.Sprintf("open f%d", i))
	}
	extra := fmt.Sprintf("f%d", maxOpenFiles)
	mustFail(t, c.Open(extra), "open past the limit")

	mustOK(t, c.Open("f0"), "re-open an already open file at the limit")
	mustOK(t, c.Close("f0"), "close f0")
	mustOK(t, c.Open(extra), "open after a slot is freed")
}

// ---------------------------------------------------------------------------
// Delete
// ---------------------------------------------------------------------------

func TestDelete(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr)

	mustFail(t, c.Delete("missing"), "delete missing file")

	mustOK(t, c.Create("f"), "create f")
	mustOK(t, c.Open("f"), "open f")
	mustOK(t, c.Delete("f"), "delete f")

	mustFail(t, c.Open("f"), "open deleted file")
	mustFail(t, c.Close("f"), "close deleted file (delete should close it)")
	mustFail(t, c.Delete("f"), "delete twice")
	mustOK(t, c.Create("f"), "re-create after delete")
}

func TestDeleteFreesOpenSlot(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr)

	for i := 0; i <= maxOpenFiles; i++ {
		mustOK(t, c.Create(fmt.Sprintf("f%d", i)), "create")
	}
	for i := 0; i < maxOpenFiles; i++ {
		mustOK(t, c.Open(fmt.Sprintf("f%d", i)), "open")
	}
	mustOK(t, c.Delete("f0"), "delete an open file")
	mustOK(t, c.Open(fmt.Sprintf("f%d", maxOpenFiles)), "open after delete freed a slot")
}

func TestDeleteSeenByOtherClient(t *testing.T) {
	_, addr := startMaster(t)
	c1 := newTestClient(t, addr)
	c2 := newTestClient(t, addr)

	mustOK(t, c1.Create("f"), "c1 create")
	mustOK(t, c2.Delete("f"), "c2 delete")
	mustFail(t, c1.Open("f"), "c1 opens file deleted by c2")
}

// ---------------------------------------------------------------------------
// Robustness of the master
// ---------------------------------------------------------------------------

// A malformed request must get "error", not crash the master.
func TestMalformedRequest(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr).(*client)

	for _, req := range []string{"Create\n", "Bogus x\n", "\n"} {
		if _, err := c.conn.Write([]byte(req)); err != nil {
			t.Fatalf("write %q: %v", req, err)
		}
		reply, err := c.reader.ReadBytes('\n')
		if err != nil {
			t.Fatalf("master dropped the connection after %q: %v", req, err)
		}
		if string(reply) != "error\n" {
			t.Fatalf("reply to %q = %q, want \"error\\n\"", req, reply)
		}
	}
	// The master is still alive and the same connection still works.
	mustOK(t, c.Create("after-garbage"), "create after malformed requests")
}

// ---------------------------------------------------------------------------
// Chunkservers: registration, heartbeats, crash detection
// ---------------------------------------------------------------------------

func TestChunkServersRegister(t *testing.T) {
	m, addr := startMaster(t)
	startChunkServers(t, addr, 3)

	eventually(t, time.Second, "master to see 3 chunkservers", func() bool {
		return numChunkServers(m) == 3
	})
}

// Registration must record the chunkserver's client-facing port, and that
// port must actually accept connections.
func TestChunkServerAddrIsDialable(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 1)

	eventually(t, time.Second, "registration", func() bool {
		return numChunkServers(m) == 1
	})
	m.mu.Lock()
	var csAddr string
	for a := range m.chunkServers {
		csAddr = a
	}
	m.mu.Unlock()

	if csAddr != "" {
		_, gotPort, _ := splitHostPort(t, csAddr)
		_, wantPort, _ := splitHostPort(t, css[0].ln.Addr().String())
		if gotPort != wantPort {
			t.Fatalf("master recorded port %s, chunkserver listens on %s", gotPort, wantPort)
		}
	}
	conn, err := dial(csAddr)
	if err != nil {
		t.Fatalf("cannot dial recorded chunkserver address %s: %v", csAddr, err)
	}
	conn.Close()
}

// Heartbeats must keep healthy chunkservers registered well past the timeout.
func TestHealthyChunkServersStay(t *testing.T) {
	m, addr := startMaster(t)
	startChunkServers(t, addr, 3)

	eventually(t, time.Second, "registration", func() bool {
		return numChunkServers(m) == 3
	})
	time.Sleep(3 * heartbeatTimeout)
	if got := numChunkServers(m); got != 3 {
		t.Fatalf("after %v of heartbeats master sees %d chunkservers, want 3",
			3*heartbeatTimeout, got)
	}
}

func TestChunkServerCrashDetected(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)

	eventually(t, time.Second, "registration", func() bool {
		return numChunkServers(m) == 3
	})
	css[0].stop()

	eventually(t, 4*heartbeatTimeout, "master to drop the crashed chunkserver", func() bool {
		return numChunkServers(m) == 2
	})
	// The survivors stay registered.
	time.Sleep(2 * heartbeatTimeout)
	if got := numChunkServers(m); got != 2 {
		t.Fatalf("master sees %d chunkservers after crash, want 2", got)
	}
}

// A chunkserver that hangs (connection open, but no heartbeats) must be
// detected by the heartbeat timeout, not only by the TCP connection closing.
func TestSilentChunkServerDetected(t *testing.T) {
	m, addr := startMaster(t)

	// Register by hand and then never send a heartbeat.
	conn, err := dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("chunkServer 12345\n")); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, "registration", func() bool {
		return numChunkServers(m) == 1
	})
	eventually(t, 4*heartbeatTimeout, "master to drop the silent chunkserver", func() bool {
		return numChunkServers(m) == 0
	})
}

func TestChunkServerCrashDoesNotAffectClients(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	c := newTestClient(t, addr)

	eventually(t, time.Second, "registration", func() bool {
		return numChunkServers(m) == 3
	})
	mustOK(t, c.Create("before"), "create before crash")
	css[1].stop()
	eventually(t, 4*heartbeatTimeout, "crash detected", func() bool {
		return numChunkServers(m) == 2
	})
	mustOK(t, c.Create("after"), "create after crash")
	mustOK(t, c.Open("before"), "open file created before crash")
}

func splitHostPort(t *testing.T, a string) (string, string, error) {
	t.Helper()
	h, p, err := net.SplitHostPort(a)
	if err != nil {
		t.Fatalf("bad address %q: %v", a, err)
	}
	return h, p, nil
}

func dial(a string) (net.Conn, error) {
	return net.DialTimeout("tcp", a, time.Second)
}

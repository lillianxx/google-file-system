package main

import (
	"bytes"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
	"errors"
	"bufio"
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
				cs.stopCS()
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

func appendRetry(t *testing.T, c Client, path string, data []byte) error {
	t.Helper()
	var err error
	for i := 0; i < 40; i++ {
		err = c.RecordAppend(path, data)
		if !errors.Is(err, ErrRetry) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	return err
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

	if err := writeMsg(&Message{Type: 99, Name: "x"}, c.conn); err != nil {
		t.Fatalf("write: %v", err)
	}
	reply, err := readMsg(c.reader)
	if err != nil {
		t.Fatalf("master dropped the connection after an unknown request: %v", err)
	}
	if reply.Err == "" {
		t.Fatalf("reply to an unknown request has no error")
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
	css[0].stopCS()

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
	if err := writeMsg(NewCSJoin(12345), conn); err != nil {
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
	css[1].stopCS()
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

// helper functions for read
func testData(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/251)
	}
	return b
}

// masterAddrOf returns the "host:port" the master recorded for cs.
func masterAddrOf(t *testing.T, m *master, cs *chunkServer) string {
	t.Helper()
	_, wantPort, _ := net.SplitHostPort(cs.ln.Addr().String())
	var found string
	eventually(t, time.Second, "chunkserver registration", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		for a := range m.chunkServers {
			if _, p, _ := net.SplitHostPort(a); p == wantPort {
				found = a
				return true
			}
		}
		return false
	})
	return found
}

// plantFile creates path on the master and stores data in it, split into
// chunkSize pieces, with every piece replicated on all of css (at most 3).
func plantFile(t *testing.T, m *master, css []*chunkServer, path string, data []byte) {
	t.Helper()
	if len(css) > 3 {
		t.Fatalf("plantFile: at most 3 replicas")
	}
	addrs := make([]string, 3)
	for i, cs := range css {
		addrs[i] = masterAddrOf(t, m, cs)
	}

	m.mu.Lock()
	f, ok := m.fileMap[path]
	if !ok {
		f = &file{name: path}
		m.fileMap[path] = f
	}
	m.mu.Unlock()

	for start := 0; start < len(data); start += chunkSize {
		end := start + chunkSize
		if end > len(data) {
			end = len(data)
		}
		piece := data[start:end]

		m.mu.Lock()
		handle := m.nextChunkHandle
		m.nextChunkHandle++
		f.chunkhandlelist = append(f.chunkhandlelist, chunkhandleStruct{
			chunkhandle: handle, cs1: addrs[0], cs2: addrs[1], cs3: addrs[2],
		})
		f.size += uint64(len(piece))
		m.mu.Unlock()

		for _, cs := range css {
			putChunk(cs, handle, piece)
		}
	}
}

// putChunk stores one chunk's bytes on one chunkserver.
func putChunk(cs *chunkServer, handle uint64, piece []byte) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	var c chunk
	copy(c.content[:], piece)
	c.size = len(piece)
	cs.disk = append(cs.disk, c)
	cs.offsetMap[handle] = len(cs.disk) - 1
}

// openedClient returns a client that already has path open.
func openedClient(t *testing.T, addr, path string) Client {
	t.Helper()
	c := newTestClient(t, addr)
	mustOK(t, c.Open(path), "open "+path)
	return c
}

func mustRead(t *testing.T, c Client, path string, offset, length int, want []byte) {
	t.Helper()
	got, err := c.Read(path, offset, length)
	if err != nil {
		t.Fatalf("Read(%d, %d): unexpected error: %v", offset, length, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("Read(%d, %d): got %d bytes, want %d bytes%s",
			offset, length, len(got), len(want), firstDiff(got, want))
	}
}

func firstDiff(got, want []byte) string {
	for i := 0; i < len(got) && i < len(want); i++ {
		if got[i] != want[i] {
			return fmt.Sprintf(" (first difference at byte %d)", i)
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// Normal reads
// ---------------------------------------------------------------------------

func TestReadWithinOneChunk(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(5000)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	mustRead(t, c, "f", 0, 5000, data)            // whole file
	mustRead(t, c, "f", 100, 200, data[100:300])  // middle
	mustRead(t, c, "f", 4999, 1, data[4999:5000]) // last byte
}

func TestReadAcrossChunkBoundary(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(2*chunkSize + 5000) // 3 chunks: full, full, half
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	// straddles chunk 0 and chunk 1
	mustRead(t, c, "f", chunkSize-100, 200, data[chunkSize-100:chunkSize+100])
	// starts exactly on a boundary
	mustRead(t, c, "f", chunkSize, 50, data[chunkSize:chunkSize+50])
	// spans all three chunks
	mustRead(t, c, "f", 0, len(data), data)
}

// ---------------------------------------------------------------------------
// End of file
// ---------------------------------------------------------------------------

// Asking for more than is left returns what exists, without an error.
// The last chunk is not full, so this ends via a short read from the chunkserver.
func TestReadPastEndPartialLastChunk(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(2*chunkSize + 5000)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	mustRead(t, c, "f", len(data)-1000, 5000, data[len(data)-1000:])
	mustRead(t, c, "f", 0, 10*chunkSize, data)
}

// Same, but the file is an exact number of chunks, so the end is found when
// the master answers IndexOutOfRange for the next chunk.
func TestReadPastEndExactChunkMultiple(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(2 * chunkSize)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	mustRead(t, c, "f", chunkSize+5000, chunkSize, data[chunkSize+5000:])
	mustRead(t, c, "f", 0, 5*chunkSize, data)
}

// An offset at or past the end of the file returns no data. (Whether that
// also returns an error is your spec's choice, so it is not checked here.)
func TestReadOffsetPastEnd(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(chunkSize + 500)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	for _, off := range []int{len(data), len(data) + 10, 5 * chunkSize} {
		got, _ := c.Read("f", off, 10)
		if len(got) != 0 {
			t.Fatalf("Read at offset %d (file is %d bytes) returned %d bytes, want 0",
				off, len(data), len(got))
		}
	}
}

func TestReadEmptyFile(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr)
	mustOK(t, c.Create("empty"), "create")
	mustOK(t, c.Open("empty"), "open")

	got, _ := c.Read("empty", 0, 10)
	if len(got) != 0 {
		t.Fatalf("read of an empty file returned %d bytes", len(got))
	}
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

func TestReadRequiresOpen(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	plantFile(t, m, css, "f", testData(100))
	c := newTestClient(t, addr)

	_, err := c.Read("f", 0, 10)
	mustFail(t, err, "read a file that is not open")

	mustOK(t, c.Open("f"), "open")
	mustOK(t, c.Close("f"), "close")
	_, err = c.Read("f", 0, 10)
	mustFail(t, err, "read after close")
}

func TestReadDeletedFile(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	plantFile(t, m, css, "f", testData(100))
	reader := openedClient(t, addr, "f")
	other := newTestClient(t, addr)

	mustOK(t, other.Delete("f"), "delete by another client")
	_, err := reader.Read("f", 0, 10)
	mustFail(t, err, "read a file another client deleted")
}

// ---------------------------------------------------------------------------
// Replica failures
// ---------------------------------------------------------------------------

// Right after a chunkserver crashes, the master still lists it. The client
// must fail to reach it and move on to the next replica.
func TestReadFailsOverToNextReplica(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(2*chunkSize + 100)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	css[0].stopCS() // cs1 of every chunk, before the master notices
	mustRead(t, c, "f", 0, len(data), data)

	css[1].stopCS() // only cs3 left
	mustRead(t, c, "f", 0, len(data), data)
}

// After the master notices the crash, it should leave the dead chunkserver
// out of the locations it returns.
func TestReadAfterCrashDetected(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(chunkSize + 100)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	css[0].stopCS()
	eventually(t, 4*heartbeatTimeout, "master to drop the crashed chunkserver", func() bool {
		return numChunkServers(m) == 2
	})
	mustRead(t, c, "f", 0, len(data), data)

	cl := c.(*client)
	writeMsg(NewReadRequestM("f", 0), cl.conn)
	reply, err := readMsg(cl.reader)
	if err != nil {
		t.Fatal(err)
	}
	if len(reply.ChunkLocations) != 2 {
		t.Fatalf("master returned %d locations after a crash, want 2: %v",
			len(reply.ChunkLocations), reply.ChunkLocations)
	}
}

func TestReadAllReplicasDown(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	plantFile(t, m, css, "f", testData(100))
	c := openedClient(t, addr, "f")

	for _, cs := range css {
		cs.stopCS()
	}
	_, err := c.Read("f", 0, 10)
	mustFail(t, err, "read with every replica down")
}

// A replica that is alive but does not have the chunk must be skipped.
func TestReadSkipsReplicaMissingChunk(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(300)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	// Wipe the chunk from the first replica only.
	css[0].mu.Lock()
	css[0].offsetMap = make(map[uint64]int)
	css[0].mu.Unlock()

	mustRead(t, c, "f", 0, len(data), data)
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

func TestConcurrentReads(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(3*chunkSize + 123)
	plantFile(t, m, css, "f", data)

	const n = 8
	clients := make([]Client, n) // one client per goroutine
	for i := range clients {
		clients[i] = openedClient(t, addr, "f")
	}

	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			off := i * 1000
			got, err := clients[i].Read("f", off, 2*chunkSize)
			if err != nil {
				errs <- err
				return
			}
			want := data[off : off+2*chunkSize]
			if !bytes.Equal(got, want) {
				errs <- fmt.Errorf("client %d: wrong data%s", i, firstDiff(got, want))
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// record append test cases
func setLease(t *testing.T, d, margin time.Duration) {
	t.Helper()
	oldD, oldM := leaseDuration, leaseMargin
	leaseDuration, leaseMargin = d, margin
	t.Cleanup(func() { leaseDuration, leaseMargin = oldD, oldM })
}
 
// appendCluster starts a master, n chunkservers and one client with path
// created and opened.
func appendCluster(t *testing.T, n int, path string) (*master, string, []*chunkServer, Client) {
	t.Helper()
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, n)
	eventually(t, time.Second, "chunkserver registration", func() bool {
		return numChunkServers(m) == n
	})
	c := newTestClient(t, addr)
	mustOK(t, c.Create(path), "create "+path)
	mustOK(t, c.Open(path), "open "+path)
	return m, addr, css, c
}
 
// chunkMeta returns a copy of the master's metadata for chunk idx of path.
func chunkMeta(t *testing.T, m *master, path string, idx int) chunkhandleStruct {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.fileMap[path]
	if !ok || idx >= len(f.chunkhandlelist) {
		t.Fatalf("master has no chunk %d for %s", idx, path)
	}
	return f.chunkhandlelist[idx]
}
 
func numChunks(m *master, path string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	if f, ok := m.fileMap[path]; ok {
		return len(f.chunkhandlelist)
	}
	return 0
}
 
// chunkContent returns a copy of the bytes cs stores for handle (nil if it
// does not have the chunk).
func chunkContent(cs *chunkServer, handle uint64) []byte {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	i, ok := cs.offsetMap[handle]
	if !ok {
		return nil
	}
	c := &cs.disk[i]
	return append([]byte(nil), c.content[:c.size]...)
}
 
// csByAddr finds the chunkserver the master knows as addr.
func csByAddr(t *testing.T, m *master, css []*chunkServer, addr string) *chunkServer {
	t.Helper()
	for _, cs := range css {
		if masterAddrOf(t, m, cs) == addr {
			return cs
		}
	}
	t.Fatalf("no chunkserver with address %s", addr)
	return nil
}
 
// record returns a recognizable n-byte record: every byte is fill.
func record(n int, fill byte) []byte {
	return bytes.Repeat([]byte{fill}, n)
}
 
// ---------------------------------------------------------------------------
// RecordAppend: normal operation
// ---------------------------------------------------------------------------
 
// Appends are visible through Read, in order. Every replica must already hold
// the data when RecordAppend returns (the primary waits for its secondaries).
func TestAppendThenRead(t *testing.T) {
	m, _, css, c := appendCluster(t, 3, "f")
 
	recs := [][]byte{[]byte("hello "), []byte("gfs "), []byte("world")}
	var want []byte
	for _, r := range recs {
		mustOK(t, appendRetry(t, c, "f", r), "append "+string(r))
		want = append(want, r...)
 
		// Checked right after the call returns, with no waiting.
		h := chunkMeta(t, m, "f", 0).chunkhandle
		for i, cs := range css {
			if got := chunkContent(cs, h); !bytes.Equal(got, want) {
				t.Fatalf("replica %d holds %q right after append returned, want %q", i, got, want)
			}
		}
	}
	mustRead(t, c, "f", 0, 1000, want)
}
 
func TestAppendRequiresOpenFile(t *testing.T) {
	_, addr := startMaster(t)
	c := newTestClient(t, addr)
 
	err := c.RecordAppend("missing", []byte("x"))
	mustFail(t, err, "append to a file that does not exist")
	if errors.Is(err, ErrRetry) {
		t.Fatalf("append to a missing file returned ErrRetry; retrying can never succeed")
	}
 
	mustOK(t, c.Create("f"), "create")
	err = c.RecordAppend("f", []byte("x")) // created but never opened
	mustFail(t, err, "append to a file that is not open")
	if errors.Is(err, ErrRetry) {
		t.Fatalf("append to an unopened file returned ErrRetry")
	}
}
 
// A record bigger than a whole chunk can never fit, so it must be a permanent
// error, not ErrRetry (which would make callers retry forever).
func TestAppendRecordTooLarge(t *testing.T) {
	_, _, _, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("small")), "small append")
 
	err := c.RecordAppend("f", record(chunkSize+1, 'x'))
	mustFail(t, err, "append a record larger than a chunk")
	if errors.Is(err, ErrRetry) {
		t.Fatalf("too-large record returned ErrRetry; it should be a permanent error")
	}
}
 
// When a record does not fit, the primary pads the chunk on every replica and
// the append lands in a new chunk.
func TestAppendFillsChunkThenMovesToNext(t *testing.T) {
	m, _, css, c := appendCluster(t, 3, "f")
 
	const recSize = 3000 // 3 fit in a 10000-byte chunk, the 4th does not
	const n = 7
	for i := 0; i < n; i++ {
		mustOK(t, appendRetry(t, c, "f", record(recSize, byte('a'+i))), fmt.Sprintf("append %d", i))
	}
 
	// 7 records, 3 per chunk -> chunks hold 3, 3, 1.
	if got := numChunks(m, "f"); got != 3 {
		t.Fatalf("file has %d chunks after %d appends of %d bytes, want 3", got, n, recSize)
	}
	// Full chunks are padded to exactly chunkSize on every replica, so
	// offset/chunkSize arithmetic in Read stays valid.
	for idx := 0; idx < 2; idx++ {
		h := chunkMeta(t, m, "f", idx).chunkhandle
		for i, cs := range css {
			if got := len(chunkContent(cs, h)); got != chunkSize {
				t.Fatalf("chunk %d on replica %d has size %d, want %d (padded)", idx, i, got, chunkSize)
			}
		}
	}
	// Every record is readable, in its own place.
	all, err := c.Read("f", 0, 10*chunkSize)
	mustOK(t, err, "read whole file")
	for i := 0; i < n; i++ {
		if !bytes.Contains(all, record(recSize, byte('a'+i))) {
			t.Fatalf("record %d is missing from the file", i)
		}
	}
	// Record 3 starts chunk 1, record 6 starts chunk 2.
	if all[chunkSize] != 'd' || all[2*chunkSize] != 'g' {
		t.Fatalf("records 3 and 6 should start chunks 1 and 2")
	}
}
 
// ---------------------------------------------------------------------------
// RecordAppend: concurrency and replica consistency
// ---------------------------------------------------------------------------
 
// Concurrent appends from many clients: every append succeeds, every record
// is in the file at least once, and all replicas are byte-for-byte identical
// (the primary picks each offset, secondaries write at that offset).
func TestConcurrentAppendsReplicasIdentical(t *testing.T) {
	m, addr, css, _ := appendCluster(t, 3, "f")
 
	const clients, perClient = 8, 10
	cls := make([]Client, clients) // one client per goroutine
	for i := range cls {
		cls[i] = openedClient(t, addr, "f")
	}
 
	var wg sync.WaitGroup
	errs := make(chan error, clients*perClient)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perClient; j++ {
				rec := []byte(fmt.Sprintf("[c%d-%d]", i, j))
				if err := appendRetry(t, cls[i], "f", rec); err != nil {
					errs <- fmt.Errorf("client %d append %d: %v", i, j, err)
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
 
	// All of this fits in one chunk.
	if got := numChunks(m, "f"); got != 1 {
		t.Fatalf("expected 1 chunk, got %d", got)
	}
	h := chunkMeta(t, m, "f", 0).chunkhandle
	ref := chunkContent(css[0], h)
	for i := 1; i < len(css); i++ {
		if got := chunkContent(css[i], h); !bytes.Equal(got, ref) {
			t.Fatalf("replica %d differs from replica 0%s", i, firstDiff(got, ref))
		}
	}
	for i := 0; i < clients; i++ {
		for j := 0; j < perClient; j++ {
			if !bytes.Contains(ref, []byte(fmt.Sprintf("[c%d-%d]", i, j))) {
				t.Fatalf("record [c%d-%d] is missing", i, j)
			}
		}
	}
}
 
// ---------------------------------------------------------------------------
// RecordAppend: leases
// ---------------------------------------------------------------------------
 
// While the lease is valid, the master must not grant a new one: same primary,
// same version.
func TestAppendReusesValidLease(t *testing.T) {
	m, _, _, c := appendCluster(t, 3, "f")
 
	mustOK(t, appendRetry(t, c, "f", []byte("a")), "first append")
	first := chunkMeta(t, m, "f", 0)
	mustOK(t, appendRetry(t, c, "f", []byte("b")), "second append")
	second := chunkMeta(t, m, "f", 0)
 
	if first.primary == "" {
		t.Fatalf("no primary recorded after an append")
	}
	if second.primary != first.primary || second.version != first.version {
		t.Fatalf("lease re-granted while still valid: primary %s v%d -> %s v%d",
			first.primary, first.version, second.primary, second.version)
	}
}
 
// After the lease expires, the next append gets a new lease and the version
// number goes up.
func TestAppendNewLeaseAfterExpiry(t *testing.T) {
	setLease(t, 200*time.Millisecond, 50*time.Millisecond)
	m, _, _, c := appendCluster(t, 3, "f")
 
	mustOK(t, appendRetry(t, c, "f", []byte("a")), "first append")
	v1 := chunkMeta(t, m, "f", 0).version
 
	time.Sleep(leaseDuration + leaseMargin + 100*time.Millisecond) // lease is now expired
	mustOK(t, appendRetry(t, c, "f", []byte("b")), "append after expiry")
	v2 := chunkMeta(t, m, "f", 0).version
 
	if v2 != v1+1 {
		t.Fatalf("version %d before expiry, %d after; want it to go up by 1", v1, v2)
	}
	mustRead(t, c, "f", 0, 10, []byte("ab"))
}
 
// Only the primary may accept an append; a secondary must refuse it.
func TestSecondaryRejectsAppend(t *testing.T) {
	m, _, css, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("a")), "first append")
 
	meta := chunkMeta(t, m, "f", 0)
	var secondary string
	for _, a := range []string{meta.cs1, meta.cs2, meta.cs3} {
		if a != "" && a != meta.primary {
			secondary = a
			break
		}
	}
	_ = csByAddr(t, m, css, secondary) // make sure it is one of ours
 
	conn, err := dial(secondary)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := writeMsg(NewRAUnicast([]byte("sneaky"), meta.chunkhandle), conn); err != nil {
		t.Fatal(err)
	}
	reply, err := readMsg(bufio.NewReader(conn))
	if err != nil {
		t.Fatalf("no reply from secondary: %v", err)
	}
	if reply.Err == "" {
		t.Fatalf("secondary accepted an append; only the primary may")
	}
	mustRead(t, c, "f", 0, 100, []byte("a")) // nothing was written
}
 
// ---------------------------------------------------------------------------
// RecordAppend: failures
// ---------------------------------------------------------------------------
 
// If the primary crashes, appends fail until its lease expires, then the
// master picks a new primary and appends succeed again. No data is lost.
func TestAppendPrimaryCrashFailover(t *testing.T) {
	setLease(t, 300*time.Millisecond, 100*time.Millisecond)
	m, _, css, c := appendCluster(t, 3, "f")
 
	mustOK(t, appendRetry(t, c, "f", []byte("before")), "append before crash")
	old := chunkMeta(t, m, "f", 0).primary
	csByAddr(t, m, css, old).stopCS()
 
	mustOK(t, appendRetry(t, c, "f", []byte("after")), "append after primary crash")
	newPrimary := chunkMeta(t, m, "f", 0).primary
	if newPrimary == old {
		t.Fatalf("primary is still the crashed chunkserver %s", old)
	}
	mustRead(t, c, "f", 0, 100, []byte("beforeafter"))
}
 
// If a secondary crashes, once the master notices, appends must succeed again
// without waiting for the lease to expire.
func TestAppendSecondaryCrash(t *testing.T) {
	t.Skip("enable once the master re-broadcasts the replica list when a chunkserver dies (item 4)")
 
	m, _, css, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("before")), "append before crash")
 
	meta := chunkMeta(t, m, "f", 0)
	var secondary string
	for _, a := range []string{meta.cs1, meta.cs2, meta.cs3} {
		if a != "" && a != meta.primary {
			secondary = a
			break
		}
	}
	csByAddr(t, m, css, secondary).stopCS()
	eventually(t, 4*heartbeatTimeout, "master to notice the crash", func() bool {
		return numChunkServers(m) == 2
	})
 
	// The default lease is 60s, so this only passes if the primary stops
	// forwarding to the dead secondary.
	mustOK(t, appendRetry(t, c, "f", []byte("after")), "append after secondary crash")
	mustRead(t, c, "f", 0, 100, []byte("beforeafter"))
}
 

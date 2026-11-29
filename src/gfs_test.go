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
	"io"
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
		ch := &chunkhandleStruct{
			chunkhandle: handle, cs1: addrs[0], cs2: addrs[1], cs3: addrs[2],
		}
		f.chunkhandlelist = append(f.chunkhandlelist, ch)
		m.chunkHandleMap[handle] = ch
		for _, a := range addrs {
			if md, ok := m.chunkServers[a]; ok {
				md.mu.Lock()
				md.chunkHandleMapCS[handle] = ch
				md.mu.Unlock()
			}
		}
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
	return *f.chunkhandlelist[idx]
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
 
// ---------------------------------------------------------------------------
// Extra helpers
// ---------------------------------------------------------------------------

// tagged returns an n-byte record that starts with tag and is padded with '.'.
func tagged(tag string, n int) []byte {
	b := bytes.Repeat([]byte{'.'}, n)
	copy(b, tag)
	return b
}

// within fails the test if f does not return in d. f must not call t.Fatal.
func within(t *testing.T, d time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("timed out after %v: %s", d, what)
	}
}

func replicaSet(meta chunkhandleStruct) []string {
	var out []string
	for _, a := range []string{meta.cs1, meta.cs2, meta.cs3} {
		if a != "" {
			out = append(out, a)
		}
	}
	return out
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// csAddrs maps the address the master knows to each chunkserver. Call it
// before crashing anything (masterAddrOf waits for registration).
func csAddrs(t *testing.T, m *master, css []*chunkServer) map[string]*chunkServer {
	t.Helper()
	out := make(map[string]*chunkServer)
	for _, cs := range css {
		out[masterAddrOf(t, m, cs)] = cs
	}
	return out
}

// ---------------------------------------------------------------------------
// Chunkserver crash: reassignment and churn
// ---------------------------------------------------------------------------

// When a replica's chunkserver dies and a spare exists, the master moves the
// chunk to the spare, the spare actually receives the data, and the data is
// still readable after every original replica is gone.
func TestReassignAfterChunkServerCrash(t *testing.T) {
	setLease(t, 200*time.Millisecond, 50*time.Millisecond)
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 4)
	byAddr := csAddrs(t, m, css)
	c := newTestClient(t, addr)
	mustOK(t, c.Create("f"), "create")
	mustOK(t, c.Open("f"), "open")
	want := []byte("replicate me")
	mustOK(t, appendRetry(t, c, "f", want), "append")

	// wait for lease to expire
	time.Sleep(leaseDuration + leaseMargin + 100*time.Millisecond)
	meta := chunkMeta(t, m, "f", 0)
	orig := replicaSet(meta)
	if len(orig) != 3 {
		t.Fatalf("chunk has %d replicas, want 3", len(orig))
	}
	var victim string
	for _, a := range orig {
		if a != meta.primary {
			victim = a
			break
		}
	}
	byAddr[victim].stopCS()

	var fresh string
	eventually(t, 4*heartbeatTimeout, "chunk to be moved off the dead chunkserver", func() bool {
		now := replicaSet(chunkMeta(t, m, "f", 0))
		if contains(now, victim) {
			return false
		}
		for _, a := range now {
			if !contains(orig, a) {
				fresh = a
			}
		}
		return fresh != ""
	})

	eventually(t, 2*time.Second, "new replica to receive a copy of the chunk", func() bool {
		return bytes.Equal(chunkContent(byAddr[fresh], meta.chunkhandle), want)
	})

	cl := c.(*client)
	mustOK(t, writeMsg(NewReadRequestM("f", 0), cl.conn), "request locations")
	reply, err := readMsg(cl.reader)
	mustOK(t, err, "read locations")
	if len(reply.ChunkLocations) != 3 {
		t.Fatalf("master returns %d locations after reassignment, want 3: %v",
			len(reply.ChunkLocations), reply.ChunkLocations)
	}

	// Kill the other two original replicas: only the copy is left.
	for _, a := range orig {
		if a != victim {
			byAddr[a].stopCS()
		}
	}
	eventually(t, 4*heartbeatTimeout, "master to see only the new replica", func() bool {
		return numChunkServers(m) == 1
	})
	mustRead(t, c, "f", 0, 100, want)
}

// Regression test for "concurrent map iteration and map write": chunkservers
// crash and join while appends allocate chunks and leases. Run with -race.
func TestChunkServerChurnDoesNotCrashMaster(t *testing.T) {
	setLease(t, 300*time.Millisecond, 100*time.Millisecond)
	m, addr, css, c := appendCluster(t, 5, "f")

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			c.RecordAppend("f", []byte(fmt.Sprintf("[%d]", i))) // errors are fine during churn
			time.Sleep(5 * time.Millisecond)
		}
	}()

	for i := 0; i < 2; i++ {
		css[i].stopCS()
		startChunkServers(t, addr, 1)
		time.Sleep(heartbeatTimeout / 2)
	}
	time.Sleep(2 * heartbeatTimeout)
	close(stop)
	within(t, 10*time.Second, "background appender to stop", wg.Wait)

	eventually(t, 4*heartbeatTimeout, "master to see 5 chunkservers again", func() bool {
		return numChunkServers(m) == 5
	})
	mustOK(t, appendRetry(t, c, "f", []byte("final")), "append after churn")
}

func TestChunkServerRejoinAfterCrash(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	eventually(t, time.Second, "registration", func() bool { return numChunkServers(m) == 3 })

	css[0].stopCS()
	eventually(t, 4*heartbeatTimeout, "crash detected", func() bool { return numChunkServers(m) == 2 })

	startChunkServers(t, addr, 1)
	eventually(t, time.Second, "replacement to register", func() bool { return numChunkServers(m) == 3 })
}

// Two of three replicas die and the master notices both: it must hand out the
// one remaining location, and reads keep working.
func TestMultipleChunkServerCrashes(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(chunkSize + 100)
	plantFile(t, m, css, "f", data)
	c := openedClient(t, addr, "f")

	css[0].stopCS()
	css[1].stopCS()
	eventually(t, 4*heartbeatTimeout, "master to drop both", func() bool { return numChunkServers(m) == 1 })
	mustRead(t, c, "f", 0, len(data), data)

	cl := c.(*client)
	mustOK(t, writeMsg(NewReadRequestM("f", 0), cl.conn), "request locations")
	reply, err := readMsg(cl.reader)
	mustOK(t, err, "read locations")
	if len(reply.ChunkLocations) != 1 {
		t.Fatalf("master returned %d locations, want 1: %v", len(reply.ChunkLocations), reply.ChunkLocations)
	}
}

// Readers hammer the file while two replicas die, one after the other.
func TestReadsSurviveCrashMidway(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(3*chunkSize + 123)
	plantFile(t, m, css, "f", data)

	const n = 6
	clients := make([]Client, n)
	for i := range clients {
		clients[i] = openedClient(t, addr, "f")
	}
	end := time.Now().Add(600 * time.Millisecond)
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for time.Now().Before(end) {
				got, err := clients[i].Read("f", 0, len(data))
				if err != nil {
					errs <- fmt.Errorf("client %d: %v", i, err)
					return
				}
				if !bytes.Equal(got, data) {
					errs <- fmt.Errorf("client %d: wrong data%s", i, firstDiff(got, data))
					return
				}
			}
		}(i)
	}
	time.Sleep(100 * time.Millisecond)
	css[0].stopCS()
	time.Sleep(200 * time.Millisecond)
	css[1].stopCS()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// RecordAppend: boundaries and degraded clusters
// ---------------------------------------------------------------------------

// A record of exactly chunkSize fits an empty chunk, and a record that exactly
// fills the remaining space stays in the same chunk.
func TestAppendExactBoundaries(t *testing.T) {
	m, _, css, c := appendCluster(t, 3, "f")

	mustOK(t, appendRetry(t, c, "f", record(chunkSize, 'a')), "append exactly one chunk")
	if got := numChunks(m, "f"); got != 1 {
		t.Fatalf("%d chunks after a chunkSize record, want 1", got)
	}
	mustOK(t, appendRetry(t, c, "f", []byte("b")), "append that must open chunk 2")
	if got := numChunks(m, "f"); got != 2 {
		t.Fatalf("%d chunks, want 2", got)
	}
	mustOK(t, appendRetry(t, c, "f", record(chunkSize-1, 'c')), "append that exactly fills chunk 2")
	if got := numChunks(m, "f"); got != 2 {
		t.Fatalf("%d chunks, want 2 (record exactly fit)", got)
	}
	mustOK(t, appendRetry(t, c, "f", []byte("d")), "append that must open chunk 3")
	if got := numChunks(m, "f"); got != 3 {
		t.Fatalf("%d chunks, want 3", got)
	}

	all, err := c.Read("f", 0, 10*chunkSize)
	mustOK(t, err, "read all")
	if all[0] != 'a' || all[chunkSize-1] != 'a' || all[chunkSize] != 'b' ||
		all[chunkSize+1] != 'c' || all[2*chunkSize-1] != 'c' || all[2*chunkSize] != 'd' {
		t.Fatalf("records are not at the expected chunk-aligned offsets")
	}
	h := chunkMeta(t, m, "f", 0).chunkhandle
	for i, cs := range css {
		if got := len(chunkContent(cs, h)); got != chunkSize {
			t.Fatalf("replica %d chunk 0 has size %d, want %d", i, got, chunkSize)
		}
	}
}

// The cluster can have fewer than three chunkservers; appends still work and
// every existing replica holds identical data.
func TestAppendWithFewerThanThreeChunkservers(t *testing.T) {
	for _, n := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d_chunkservers", n), func(t *testing.T) {
			m, _, css, c := appendCluster(t, n, "f")
			var want []byte
			for _, r := range []string{"one ", "two ", "three"} {
				mustOK(t, appendRetry(t, c, "f", []byte(r)), "append "+r)
				want = append(want, r...)
			}
			mustRead(t, c, "f", 0, 1000, want)
			h := chunkMeta(t, m, "f", 0).chunkhandle
			for i, cs := range css {
				if got := chunkContent(cs, h); !bytes.Equal(got, want) {
					t.Fatalf("replica %d holds %q, want %q", i, got, want)
				}
			}
		})
	}
}

// With no chunkservers an append must fail promptly, not hang, and succeed
// once chunkservers join.
func TestAppendNoChunkServersThenJoin(t *testing.T) {
	m, addr := startMaster(t)
	c := newTestClient(t, addr)
	mustOK(t, c.Create("f"), "create")
	mustOK(t, c.Open("f"), "open")

	var err error
	within(t, 3*time.Second, "append with no chunkservers to return", func() {
		err = c.RecordAppend("f", []byte("early"))
	})
	mustFail(t, err, "append with no chunkservers")

	startChunkServers(t, addr, 3)
	eventually(t, time.Second, "registration", func() bool { return numChunkServers(m) == 3 })
	mustOK(t, appendRetry(t, c, "f", []byte("late")), "append after chunkservers joined")
	mustRead(t, c, "f", 0, 100, []byte("late"))
}

// All replicas dead: append fails (it must not hang or report success).
func TestAppendAllReplicasDown(t *testing.T) {
	setLease(t, 300*time.Millisecond, 100*time.Millisecond)
	m, _, css, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("x")), "append")

	for _, cs := range css {
		cs.stopCS()
	}
	eventually(t, 4*heartbeatTimeout, "master to drop all chunkservers", func() bool {
		return numChunkServers(m) == 0
	})
	var err error
	within(t, 10*time.Second, "append with every replica down to return", func() {
		err = appendRetry(t, c, "f", []byte("y"))
	})
	mustFail(t, err, "append with every replica down")
}

func TestAppendAfterDeleteFails(t *testing.T) {
	_, addr, _, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("a")), "append")
	other := newTestClient(t, addr)
	mustOK(t, other.Delete("f"), "delete by another client")

	err := c.RecordAppend("f", []byte("b"))
	mustFail(t, err, "append to a file another client deleted")
	if errors.Is(err, ErrRetry) {
		t.Fatalf("append to a deleted file returned ErrRetry; retrying can never succeed")
	}
}

func TestAppendVisibleToOtherClient(t *testing.T) {
	_, addr, _, w := appendCluster(t, 3, "f")
	rd := openedClient(t, addr, "f")
	mustOK(t, appendRetry(t, w, "f", []byte("shared ")), "append 1")
	mustOK(t, appendRetry(t, w, "f", []byte("data")), "append 2")
	mustRead(t, rd, "f", 0, 100, []byte("shared data"))
}

// ---------------------------------------------------------------------------
// RecordAppend: concurrency across chunks and files
// ---------------------------------------------------------------------------

// Many clients append enough to span several chunks. Every record must be
// whole inside one chunk, replicas must be identical, and each chunk's lease
// must have been granted exactly once (no double grants under contention).
func TestConcurrentAppendsAcrossChunks(t *testing.T) {
	m, addr, css, _ := appendCluster(t, 3, "f")
	const clients, perClient, recSize = 6, 8, 1500
	rec := func(i, j int) []byte { return tagged(fmt.Sprintf("[c%d-%d]", i, j), recSize) }

	cls := make([]Client, clients)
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
				if err := appendRetry(t, cls[i], "f", rec(i, j)); err != nil {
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

	n := numChunks(m, "f")
	if n < 2 {
		t.Fatalf("expected the appends to span several chunks, got %d", n)
	}
	content := make([][]byte, n)
	for idx := 0; idx < n; idx++ {
		meta := chunkMeta(t, m, "f", idx)
		if meta.version != 1 {
			t.Fatalf("chunk %d lease version is %d, want 1 (granted exactly once)", idx, meta.version)
		}
		content[idx] = chunkContent(css[0], meta.chunkhandle)
		for i := 1; i < len(css); i++ {
			if got := chunkContent(css[i], meta.chunkhandle); !bytes.Equal(got, content[idx]) {
				t.Fatalf("chunk %d: replica %d differs from replica 0%s", idx, i, firstDiff(got, content[idx]))
			}
		}
	}
	for i := 0; i < clients; i++ {
		for j := 0; j < perClient; j++ {
			found := false
			for _, ch := range content {
				if bytes.Contains(ch, rec(i, j)) {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("record [c%d-%d] is missing or split across a chunk boundary", i, j)
			}
		}
	}
}

// Each chunk gets its own lease: a primary from its own replica set, version 1.
func TestEachChunkHasOwnLease(t *testing.T) {
	m, _, _, c := appendCluster(t, 3, "f")
	for i := 0; i < 4; i++ { // 6000-byte records: one per chunk
		mustOK(t, appendRetry(t, c, "f", record(6000, byte('a'+i))), fmt.Sprintf("append %d", i))
	}
	if got := numChunks(m, "f"); got != 4 {
		t.Fatalf("%d chunks, want 4", got)
	}
	seen := map[uint64]bool{}
	for idx := 0; idx < 4; idx++ {
		meta := chunkMeta(t, m, "f", idx)
		if !contains(replicaSet(meta), meta.primary) {
			t.Fatalf("chunk %d primary %q is not one of its replicas %v", idx, meta.primary, replicaSet(meta))
		}
		if meta.version != 1 {
			t.Fatalf("chunk %d version %d, want 1", idx, meta.version)
		}
		if seen[meta.chunkhandle] {
			t.Fatalf("chunk handle %d used twice", meta.chunkhandle)
		}
		seen[meta.chunkhandle] = true
	}
}

// Different files appended concurrently stay separate and keep per-client order.
func TestAppendsToDifferentFiles(t *testing.T) {
	m, addr := startMaster(t)
	startChunkServers(t, addr, 3)
	eventually(t, time.Second, "registration", func() bool { return numChunkServers(m) == 3 })

	const files, perFile = 4, 10
	cls := make([]Client, files)
	want := make([][]byte, files)
	for i := range cls {
		cls[i] = newTestClient(t, addr)
		name := fmt.Sprintf("file%d", i)
		mustOK(t, cls[i].Create(name), "create "+name)
		mustOK(t, cls[i].Open(name), "open "+name)
		for j := 0; j < perFile; j++ {
			want[i] = append(want[i], []byte(fmt.Sprintf("[f%d-%d]", i, j))...)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, files)
	for i := 0; i < files; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perFile; j++ {
				rec := []byte(fmt.Sprintf("[f%d-%d]", i, j))
				if err := appendRetry(t, cls[i], fmt.Sprintf("file%d", i), rec); err != nil {
					errs <- fmt.Errorf("file%d append %d: %v", i, j, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for i := range cls {
		mustRead(t, cls[i], fmt.Sprintf("file%d", i), 0, 10000, want[i])
	}
}

// While one client appends, another client's reads must only ever see a
// prefix of what is being written (never garbage or a hole).
func TestReadDuringAppends(t *testing.T) {
	_, addr, _, w := appendCluster(t, 3, "f")
	rd := openedClient(t, addr, "f")

	const total = 50
	recs := make([][]byte, total)
	var full []byte
	for j := range recs {
		recs[j] = []byte(fmt.Sprintf("<%03d>", j))
		full = append(full, recs[j]...)
	}
	done := make(chan error, 1)
	go func() {
		for _, r := range recs {
			if err := appendRetry(t, w, "f", r); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	for finished := false; !finished; {
		select {
		case err := <-done:
			mustOK(t, err, "background appends")
			finished = true
		default:
			got, _ := rd.Read("f", 0, len(full)+100)
			if !bytes.HasPrefix(full, got) {
				t.Fatalf("read %q, which is not a prefix of the appended data", got)
			}
			time.Sleep(time.Millisecond)
		}
	}
	mustRead(t, rd, "f", 0, 1000, full)
}

// A secondary dies. Even before the master re-broadcasts replica lists, once
// the old lease expires a new lease excludes the dead server and appends work.
func TestAppendSecondaryCrashRecoversAfterLease(t *testing.T) {
	setLease(t, 300*time.Millisecond, 100*time.Millisecond)
	m, _, css, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("before")), "append before crash")

	meta := chunkMeta(t, m, "f", 0)
	var secondary string
	for _, a := range replicaSet(meta) {
		if a != meta.primary {
			secondary = a
			break
		}
	}
	csByAddr(t, m, css, secondary).stopCS()
	eventually(t, 4*heartbeatTimeout, "crash detected", func() bool { return numChunkServers(m) == 2 })

	time.Sleep(leaseDuration + leaseMargin + 100*time.Millisecond)
	mustOK(t, appendRetry(t, c, "f", []byte("after")), "append after lease expiry")
	mustRead(t, c, "f", 0, 100, []byte("beforeafter"))
}

// ---------------------------------------------------------------------------
// Delete / garbage collection
// ---------------------------------------------------------------------------

func TestDeleteThenRecreateIsEmpty(t *testing.T) {
	m, _, _, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("old data")), "append")
	h := chunkMeta(t, m, "f", 0).chunkhandle

	mustOK(t, c.Delete("f"), "delete")
	m.mu.Lock()
	_, still := m.chunkHandleMap[h]
	m.mu.Unlock()
	if still {
		t.Fatalf("master still tracks chunk %d after its file was deleted", h)
	}

	mustOK(t, c.Create("f"), "re-create")
	mustOK(t, c.Open("f"), "open")
	if got, _ := c.Read("f", 0, 100); len(got) != 0 {
		t.Fatalf("re-created file has %d bytes, want 0", len(got))
	}
	mustOK(t, appendRetry(t, c, "f", []byte("new")), "append to re-created file")
	mustRead(t, c, "f", 0, 100, []byte("new"))
}

// Final sprint: chunkservers learn through heartbeats that a chunk is gone.
func TestDeleteGarbageCollectsChunks(t *testing.T) {
	m, _, css, c := appendCluster(t, 3, "f")
	mustOK(t, appendRetry(t, c, "f", []byte("doomed")), "append")
	h := chunkMeta(t, m, "f", 0).chunkhandle
	mustOK(t, c.Delete("f"), "delete")

	eventually(t, 2*time.Second, "chunkservers to drop the deleted chunk", func() bool {
		for _, cs := range css {
			if chunkContent(cs, h) != nil {
				return false
			}
		}
		return true
	})
}

// ---------------------------------------------------------------------------
// Clients and master robustness
// ---------------------------------------------------------------------------

// A crashed client can reconnect as a new client and reopen its files; the
// open-file limit belongs to the client, not the file.
func TestClientCrashReconnect(t *testing.T) {
	_, addr := startMaster(t)
	c1 := newTestClient(t, addr)
	for i := 0; i < maxOpenFiles; i++ {
		name := fmt.Sprintf("f%d", i)
		mustOK(t, c1.Create(name), "create "+name)
		mustOK(t, c1.Open(name), "open "+name)
	}
	c1.(*client).conn.Close() // crash

	c2 := newTestClient(t, addr)
	for i := 0; i < maxOpenFiles; i++ {
		name := fmt.Sprintf("f%d", i)
		mustOK(t, c2.Open(name), "reopen "+name)
	}
	mustOK(t, c2.Create("new"), "master still serves new requests")
}

// One client closing a file must not close it for another client.
func TestCloseIsPerClient(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	data := testData(100)
	plantFile(t, m, css, "f", data)
	c1 := openedClient(t, addr, "f")
	c2 := openedClient(t, addr, "f")

	mustOK(t, c1.Close("f"), "c1 close")
	mustRead(t, c2, "f", 0, 100, data)
}

// Garbage, a wrong first message, and a half-written message must not take the
// master down or poison later clients.
func TestMasterSurvivesGarbageConnections(t *testing.T) {
	_, addr := startMaster(t)

	conn, err := dial(addr)
	mustOK(t, err, "dial")
	conn.Write([]byte("this is not json\n"))
	conn.Close()

	conn, err = dial(addr)
	mustOK(t, err, "dial")
	conn.Write([]byte(`{"Type":`)) // cut off mid-message
	conn.Close()

	conn, err = dial(addr)
	mustOK(t, err, "dial")
	defer conn.Close()
	mustOK(t, writeMsg(&Message{Type: Create, Name: "x"}, conn), "write wrong first message")
	conn.SetReadDeadline(time.Now().Add(time.Second))
	if reply, err := readMsg(bufio.NewReader(conn)); err == nil && reply.Err == "" {
		t.Fatalf("master accepted a request from a connection that never joined")
	}

	c := newTestClient(t, addr)
	mustOK(t, c.Create("still-alive"), "create after garbage connections")
}

// Odd read arguments must not panic the client or return data.
func TestReadInvalidArgs(t *testing.T) {
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 3)
	plantFile(t, m, css, "f", testData(100))
	c := openedClient(t, addr, "f")

	try := func(name string, off, n int) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("%s panicked: %v", name, r)
			}
		}()
		got, err := c.Read("f", off, n)
		if err == nil && len(got) != 0 {
			t.Fatalf("%s returned %d bytes, want an error or no data", name, len(got))
		}
	}
	try("negative offset", -1, 10)
	try("negative length", 0, -5)
	try("zero length", 0, 0)
}

// ===========================================================================
// Failure-injection tests: crashes, drops, delays, duplicates, lease expiry,
// re-replication and master failure
// ===========================================================================
//
// Rules every test below checks, per the Specification and Failure Model:
//
//  1. ACKED => EVERYWHERE. If RecordAppend returned nil, the record is on every
//     live replica of its chunk, at the same offset.
//  2. UNACKED => MAYBE. If RecordAppend returned an error, the record may be on
//     no replica, some replicas, or all of them, once or more than once
//     (at-least-once). The client has to retry; it must never be told "done".
//  3. NO STALE OR UNKNOWN DATA. Every non-zero byte in a chunk belongs to a
//     record some client actually tried to append. Zero bytes are allowed
//     (holes / padding).
//  4. ONE PRIMARY. A chunkserver whose lease has expired refuses appends, and
//     the master only hands the lease to someone else after leaseMargin more.
//
// Failures are injected in-process: stopCS (crash), flakyLink (a TCP proxy on
// one primary->secondary link that can drop, delay, duplicate or swallow the
// reply), rawSend / rawAppendNoAck (a client that retransmits or hangs up), and
// masterProxy (a TCP proxy in front of the master that can be killed).

// ---------------------------------------------------------------------------
// Helpers for the failure tests
// ---------------------------------------------------------------------------

// rawSend does one request/reply exchange with a chunkserver, like a client or
// a primary would.
func rawSend(addr string, msg *Message) (*Message, error) {
	conn, err := dial(addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := writeMsg(msg, conn); err != nil {
		return nil, err
	}
	return readMsg(bufio.NewReader(conn))
}

// rawAppendNoAck sends a RecordAppend to a primary and hangs up without
// reading the answer: the ack is lost on its way back to the client.
func rawAppendNoAck(addr string, handle uint64, data []byte) error {
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	return writeMsg(NewRAUnicast(data, handle), conn)
}

func recName(rec []byte) string {
	if len(rec) > 10 {
		rec = rec[:10]
	}
	return string(rec)
}

func holdsRecord(cs *chunkServer, handle uint64, rec []byte) bool {
	return bytes.Contains(chunkContent(cs, handle), rec)
}

func occurrences(cs *chunkServer, handle uint64, rec []byte) int {
	return bytes.Count(chunkContent(cs, handle), rec)
}

func allHold(replicas []*chunkServer, handle uint64, rec []byte) bool {
	for _, cs := range replicas {
		if !holdsRecord(cs, handle, rec) {
			return false
		}
	}
	return true
}

// failureCluster is appendCluster with 3 chunkservers, plus a map from the
// address the master knows to each chunkserver. Build the map before crashing
// anything (masterAddrOf cannot find a server the master already dropped).
func failureCluster(t *testing.T, path string) (*master, string, map[string]*chunkServer, Client) {
	t.Helper()
	m, addr, css, c := appendCluster(t, 3, path)
	return m, addr, csAddrs(t, m, css), c
}

// holder is the lease holder of one chunk and the other replicas, as the
// master sees them. all[0] is the primary.
type holder struct {
	handle   uint64
	pAddr    string
	primary  *chunkServer
	secAddrs []string
	all      []*chunkServer
}

func leaseHolder(t *testing.T, m *master, byAddr map[string]*chunkServer, path string, idx int) holder {
	t.Helper()
	meta := chunkMeta(t, m, path, idx)
	h := holder{handle: meta.chunkhandle, pAddr: meta.primary, primary: byAddr[meta.primary]}
	if h.primary == nil {
		t.Fatalf("master has no known primary for %s chunk %d (primary=%q)", path, idx, meta.primary)
	}
	h.all = append(h.all, h.primary)
	for _, a := range replicaSet(meta) {
		if a != meta.primary {
			h.secAddrs = append(h.secAddrs, a)
			h.all = append(h.all, byAddr[a])
		}
	}
	return h
}

// requireAckedEverywhere checks rule 1: every acknowledged record is on every
// replica, and its last copy is at the same offset on all of them.
func requireAckedEverywhere(t *testing.T, handle uint64, replicas []*chunkServer, acked [][]byte) {
	t.Helper()
	for _, rec := range acked {
		want := -1
		for i, cs := range replicas {
			off := bytes.LastIndex(chunkContent(cs, handle), rec)
			if off < 0 {
				t.Fatalf("acknowledged record %q is missing from replica %d", recName(rec), i)
			}
			if i == 0 {
				want = off
			} else if off != want {
				t.Fatalf("acknowledged record %q is at offset %d on replica %d but %d on replica 0",
					recName(rec), off, i, want)
			}
		}
	}
}

// requireNoUnknownData checks rule 3.
func requireNoUnknownData(t *testing.T, label string, content []byte, known [][]byte) {
	t.Helper()
	for i := 0; i < len(content); {
		if content[i] == 0 { // hole or padding
			i++
			continue
		}
		matched := false
		for _, rec := range known {
			if bytes.HasPrefix(content[i:], rec) {
				i += len(rec)
				matched = true
				break
			}
		}
		if !matched {
			end := i + 16
			if end > len(content) {
				end = len(content)
			}
			t.Fatalf("%s: unknown (stale or corrupt) data at offset %d: %q", label, i, content[i:end])
		}
	}
}

// requireIdentical checks that all replicas are byte-for-byte equal.
func requireIdentical(t *testing.T, handle uint64, replicas []*chunkServer) {
	t.Helper()
	ref := chunkContent(replicas[0], handle)
	for i := 1; i < len(replicas); i++ {
		if got := chunkContent(replicas[i], handle); !bytes.Equal(got, ref) {
			t.Fatalf("replica %d differs from replica 0 (%d vs %d bytes)%s", i, len(got), len(ref), firstDiff(got, ref))
		}
	}
}

// flakyLink is a TCP proxy that sits on one primary->secondary replication
// link. Modes:
//   "pass"    forward the message and relay the reply
//   "drop"    close the connection; the message never reaches the secondary
//   "dropAck" the secondary applies the message, but its reply is swallowed
//   "dup"     the network delivers the message to the secondary twice
//   "delay"   hold the message for a while, then forward it
type flakyLink struct {
	ln     net.Listener
	target string

	mu        sync.Mutex
	mode      string
	delay     time.Duration
	delivered int // messages that actually reached the target
}

func newFlakyLink(t *testing.T, target string) *flakyLink {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("flakyLink listen: %v", err)
	}
	l := &flakyLink{ln: ln, target: target, mode: "pass"}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go l.serve(conn)
		}
	}()
	return l
}

func (l *flakyLink) addr() string { return l.ln.Addr().String() }

func (l *flakyLink) set(mode string, delay time.Duration) {
	l.mu.Lock()
	l.mode, l.delay = mode, delay
	l.mu.Unlock()
}

func (l *flakyLink) deliveredCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.delivered
}

// forward sends one message line to the real secondary and returns its reply.
func (l *flakyLink) forward(line []byte) ([]byte, error) {
	conn, err := dial(l.target)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := conn.Write(line); err != nil {
		return nil, err
	}
	l.mu.Lock()
	l.delivered++
	l.mu.Unlock()
	return bufio.NewReader(conn).ReadBytes('\n')
}

func (l *flakyLink) serve(conn net.Conn) {
	defer conn.Close()
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return
	}
	l.mu.Lock()
	mode, delay := l.mode, l.delay
	l.mu.Unlock()

	switch mode {
	case "drop":
		return
	case "dropAck":
		l.forward(line)
		return
	case "dup":
		reply, _ := l.forward(line)
		l.forward(line)
		conn.Write(reply)
	case "delay":
		time.Sleep(delay)
		reply, _ := l.forward(line)
		conn.Write(reply)
	default:
		reply, _ := l.forward(line)
		conn.Write(reply)
	}
}

// interpose makes the primary reach secAddr through link instead. Use it only
// with the default 60s lease: a lease re-grant would overwrite the change.
func interpose(primary *chunkServer, handle uint64, secAddr string, link *flakyLink) {
	primary.mu.Lock()
	defer primary.mu.Unlock()
	ch := &primary.disk[primary.offsetMap[handle]]
	secs := make([]string, len(ch.secondaries))
	for i, a := range ch.secondaries {
		if a == secAddr {
			a = link.addr()
		}
		secs[i] = a
	}
	ch.secondaries = secs
}

// masterProxy is a TCP proxy in front of the master. kill() is a master crash:
// every open connection breaks and no new one can be made.
type masterProxy struct {
	ln    net.Listener
	mu    sync.Mutex
	conns []net.Conn
	dead  bool
}

func startMasterProxy(t *testing.T, target string) *masterProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("masterProxy listen: %v", err)
	}
	p := &masterProxy{ln: ln}
	t.Cleanup(p.kill)
	go func() {
		for {
			down, err := ln.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				down.Close()
				continue
			}
			p.mu.Lock()
			if p.dead {
				p.mu.Unlock()
				down.Close()
				up.Close()
				continue
			}
			p.conns = append(p.conns, down, up)
			p.mu.Unlock()
			go func() { io.Copy(up, down); up.Close() }()
			go func() { io.Copy(down, up); down.Close() }()
		}
	}()
	return p
}

func (p *masterProxy) addr() string { return p.ln.Addr().String() }

func (p *masterProxy) kill() {
	p.mu.Lock()
	p.dead = true
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	p.ln.Close()
	for _, c := range conns {
		c.Close()
	}
}

// ---------------------------------------------------------------------------
// Primary crash before replication
// ---------------------------------------------------------------------------

// The primary dies before the next record reaches any replica. The append must
// not be acknowledged, must not leave data on the survivors, and after the
// lease expires the survivors take over without losing the earlier record.
func TestAppendToCrashedPrimaryIsNotAcknowledged(t *testing.T) {
	setLease(t, 400*time.Millisecond, 200*time.Millisecond)
	m, _, byAddr, c := failureCluster(t, "f")
	a, lost, b := tagged("[A]", 20), tagged("[LOST]", 20), tagged("[B]", 20)

	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)
	h.primary.stopCS()

	// The master still thinks the old lease is valid, so the client is sent to
	// the dead primary. One attempt must fail with ErrRetry, not succeed.
	err := c.RecordAppend("f", lost)
	if err == nil {
		t.Fatalf("append was acknowledged although the primary was down")
	}
	if !errors.Is(err, ErrRetry) {
		t.Fatalf("append to a crashed primary returned %v, want ErrRetry", err)
	}
	survivors := h.all[1:]
	for i, cs := range survivors {
		if got := chunkContent(cs, h.handle); !bytes.Equal(got, a) {
			t.Fatalf("survivor %d holds %q after an append that never reached it, want only A", i, got)
		}
	}

	// Once the lease expires, a survivor becomes primary and appends work.
	mustOK(t, appendRetry(t, c, "f", b), "append B after failover")
	if np := chunkMeta(t, m, "f", 0).primary; np == h.pAddr {
		t.Fatalf("primary is still the crashed chunkserver %s", np)
	}
	want := append(append([]byte(nil), a...), b...)
	for i, cs := range survivors {
		if got := chunkContent(cs, h.handle); !bytes.Equal(got, want) {
			t.Fatalf("survivor %d holds %q, want A then B", i, got)
		}
	}
	mustRead(t, c, "f", 0, 1000, want)
}

// ---------------------------------------------------------------------------
// Secondary unreachable / replication message lost
// ---------------------------------------------------------------------------

// The link to one secondary drops the replication message. The primary must
// report failure, so the client is never told the record is safe. After the
// network heals and the client retries, the acknowledged record is on every
// replica at the same offset. (The failed attempt may leave a hole on the
// secondary that missed it: allowed, since that attempt was never acked.)
func TestDroppedReplicationIsNotAcknowledged(t *testing.T) {
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")

	h := leaseHolder(t, m, byAddr, "f", 0)
	link := newFlakyLink(t, h.secAddrs[0])
	interpose(h.primary, h.handle, h.secAddrs[0], link)
	link.set("drop", 0)

	err := c.RecordAppend("f", b)
	if err == nil {
		t.Fatalf("append was acknowledged although one replica never received it")
	}
	if !errors.Is(err, ErrRetry) {
		t.Fatalf("dropped replication returned %v, want ErrRetry", err)
	}
	if n := link.deliveredCount(); n != 0 {
		t.Fatalf("test setup: %d messages got through a link that should drop everything", n)
	}

	link.set("pass", 0)
	mustOK(t, appendRetry(t, c, "f", b), "retry B after the network healed")

	requireAckedEverywhere(t, h.handle, h.all, [][]byte{a, b})
	for i, cs := range h.all {
		requireNoUnknownData(t, fmt.Sprintf("replica %d", i), chunkContent(cs, h.handle), [][]byte{a, b})
	}
}

// ---------------------------------------------------------------------------
// After replication, before acknowledgment
// ---------------------------------------------------------------------------

// The secondary applies the record but its reply is lost. The primary cannot
// tell, so it reports failure and the client retries. The record is then on
// every replica twice, and the replicas are byte-for-byte identical.
func TestLostSecondaryAckReplicasConverge(t *testing.T) {
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")

	h := leaseHolder(t, m, byAddr, "f", 0)
	link := newFlakyLink(t, h.secAddrs[0])
	interpose(h.primary, h.handle, h.secAddrs[0], link)
	link.set("dropAck", 0)

	err := c.RecordAppend("f", b)
	if err == nil {
		t.Fatalf("append was acknowledged although the primary never heard back from a secondary")
	}
	if !errors.Is(err, ErrRetry) {
		t.Fatalf("lost secondary ack returned %v, want ErrRetry", err)
	}
	// The unacknowledged record is already on the secondary that applied it.
	if !holdsRecord(byAddr[h.secAddrs[0]], h.handle, b) {
		t.Fatalf("secondary does not hold the record whose ack was lost")
	}

	link.set("pass", 0)
	mustOK(t, appendRetry(t, c, "f", b), "retry B")

	requireIdentical(t, h.handle, h.all)
	requireAckedEverywhere(t, h.handle, h.all, [][]byte{a, b})
	requireNoUnknownData(t, "primary", chunkContent(h.primary, h.handle), [][]byte{a, b})
	// At-least-once: the unacked attempt and the retry may both be present.
	if n := occurrences(h.primary, h.handle, b); n < 1 || n > 2 {
		t.Fatalf("B appears %d times, want 1 or 2 (at-least-once)", n)
	}
}

// The primary replicates to everyone, but the client never gets the ack (the
// connection drops). The client retries: the record may now be in the file
// twice, and every replica must hold exactly the same bytes.
func TestLostPrimaryAckRetryIsAtLeastOnce(t *testing.T) {
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)

	mustOK(t, rawAppendNoAck(h.pAddr, h.handle, b), "send append and hang up")
	eventually(t, 2*time.Second, "every replica to hold B", func() bool {
		return allHold(h.all, h.handle, b)
	})

	// The client saw no ack, so from its point of view the append failed.
	mustOK(t, appendRetry(t, c, "f", b), "retry B")

	requireIdentical(t, h.handle, h.all)
	requireAckedEverywhere(t, h.handle, h.all, [][]byte{a, b})
	requireNoUnknownData(t, "primary", chunkContent(h.primary, h.handle), [][]byte{a, b})
	if n := occurrences(h.primary, h.handle, b); n < 1 || n > 2 {
		t.Fatalf("B appears %d times, want 1 or 2 (at-least-once)", n)
	}
	mustRead(t, c, "f", 0, 1000, chunkContent(h.primary, h.handle))
}

// The primary replicates the record to both secondaries and then crashes
// before the client hears back. After failover the client retries on the new
// primary. Survivors must be identical, hold the record, and hold nothing the
// client never sent.
func TestPrimaryCrashAfterReplicationBeforeAck(t *testing.T) {
	setLease(t, 400*time.Millisecond, 200*time.Millisecond)
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)

	mustOK(t, rawAppendNoAck(h.pAddr, h.handle, b), "send append and hang up")
	eventually(t, 2*time.Second, "every replica to hold B", func() bool {
		return allHold(h.all, h.handle, b)
	})
	h.primary.stopCS() // the ack is never delivered

	mustOK(t, appendRetry(t, c, "f", b), "retry B on the new primary")

	survivors := h.all[1:]
	requireIdentical(t, h.handle, survivors)
	requireAckedEverywhere(t, h.handle, survivors, [][]byte{a, b})
	for i, cs := range survivors {
		requireNoUnknownData(t, fmt.Sprintf("survivor %d", i), chunkContent(cs, h.handle), [][]byte{a, b})
	}
	if n := occurrences(survivors[0], h.handle, b); n < 1 || n > 2 {
		t.Fatalf("B appears %d times, want 1 or 2 (at-least-once)", n)
	}

	// The dead primary is no longer handed to clients.
	eventually(t, 4*heartbeatTimeout, "master to drop the crashed primary", func() bool {
		return numChunkServers(m) == 2
	})
	cl := c.(*client)
	mustOK(t, writeMsg(NewReadRequestM("f", 0), cl.conn), "request locations")
	reply, err := readMsg(cl.reader)
	mustOK(t, err, "read locations")
	if contains(reply.ChunkLocations, h.pAddr) {
		t.Fatalf("master still offers the crashed primary %s to readers: %v", h.pAddr, reply.ChunkLocations)
	}
}

// ---------------------------------------------------------------------------
// Lease expiration
// ---------------------------------------------------------------------------

// The chunkserver stops accepting appends when its own lease runs out, and the
// master waits leaseMargin longer before granting a lease to anyone. In that
// window nobody may append. Afterwards a new lease (version 2) is granted.
func TestExpiredLeaseRejectsAppendsBeforeRegrant(t *testing.T) {
	setLease(t, 300*time.Millisecond, 600*time.Millisecond)
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)

	// Past the primary's own expiry (300ms), before the master's (900ms).
	time.Sleep(400 * time.Millisecond)

	reply, err := rawSend(h.pAddr, NewRAUnicast(b, h.handle))
	mustOK(t, err, "send append to the expired primary")
	if reply.Err == "" {
		t.Fatalf("primary accepted an append after its lease expired")
	}
	if err := c.RecordAppend("f", b); err == nil {
		t.Fatalf("append was acknowledged inside the expiry window")
	}
	for i, cs := range h.all {
		if got := chunkContent(cs, h.handle); !bytes.Equal(got, a) {
			t.Fatalf("replica %d holds %q, want only A (nothing may be written while nobody holds a lease)", i, got)
		}
	}
	if v := chunkMeta(t, m, "f", 0).version; v != 1 {
		t.Fatalf("master re-granted the lease early: version %d, want 1", v)
	}

	time.Sleep(leaseDuration + leaseMargin) // the master's lease runs out too
	mustOK(t, appendRetry(t, c, "f", b), "append B after regrant")
	if v := chunkMeta(t, m, "f", 0).version; v != 2 {
		t.Fatalf("lease version %d after regrant, want 2", v)
	}
	want := append(append([]byte(nil), a...), b...)
	for i, cs := range h.all {
		if got := chunkContent(cs, h.handle); !bytes.Equal(got, want) {
			t.Fatalf("replica %d holds %q, want A then B", i, got)
		}
	}
}

// Many clients keep appending while the lease expires and is re-granted several
// times. Appends caught in an expiry window get ErrRetry and are retried;
// nothing acknowledged is lost, nothing is half-written, replicas stay equal.
func TestAppendsAcrossRepeatedLeaseExpiry(t *testing.T) {
	setLease(t, 150*time.Millisecond, 50*time.Millisecond)
	m, addr, byAddr, c := failureCluster(t, "f")
	mustOK(t, appendRetry(t, c, "f", tagged("[warm]", 16)), "warm-up append")

	const clients, perClient = 4, 12
	cls := make([]Client, clients)
	for i := range cls {
		cls[i] = openedClient(t, addr, "f")
	}
	acked := make([][][]byte, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perClient; j++ {
				rec := tagged(fmt.Sprintf("[c%d-%d]", i, j), 16)
				if err := appendRetry(t, cls[i], "f", rec); err != nil {
					errs <- fmt.Errorf("client %d append %d: %v", i, j, err)
					return
				}
				acked[i] = append(acked[i], rec)
				time.Sleep(40 * time.Millisecond)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	all := [][]byte{tagged("[warm]", 16)}
	for _, recs := range acked {
		all = append(all, recs...)
	}
	if got := numChunks(m, "f"); got != 1 {
		t.Fatalf("expected 1 chunk, got %d", got)
	}
	if v := chunkMeta(t, m, "f", 0).version; v < 2 {
		t.Fatalf("lease version %d: the test never crossed a lease expiry", v)
	}
	h := leaseHolder(t, m, byAddr, "f", 0)
	requireIdentical(t, h.handle, h.all)
	requireAckedEverywhere(t, h.handle, h.all, all)
	requireNoUnknownData(t, "primary", chunkContent(h.primary, h.handle), all)
}

// The primary crashes while several clients are appending. Every append that
// was acknowledged, before or after the crash, must be on both survivors at
// the same offset, and the survivors must be identical.
func TestAckedAppendsSurvivePrimaryCrash(t *testing.T) {
	setLease(t, 300*time.Millisecond, 100*time.Millisecond)
	m, addr, byAddr, c := failureCluster(t, "f")
	warm := tagged("[warm]", 24)
	mustOK(t, appendRetry(t, c, "f", warm), "warm-up append")
	h := leaseHolder(t, m, byAddr, "f", 0)

	const clients, perClient = 4, 10
	cls := make([]Client, clients)
	for i := range cls {
		cls[i] = openedClient(t, addr, "f")
	}
	acked := make([][][]byte, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perClient; j++ {
				rec := tagged(fmt.Sprintf("[c%d-%d]", i, j), 24)
				if err := appendRetry(t, cls[i], "f", rec); err != nil {
					errs <- fmt.Errorf("client %d append %d never succeeded: %v", i, j, err)
					return
				}
				acked[i] = append(acked[i], rec)
				time.Sleep(30 * time.Millisecond)
			}
		}(i)
	}
	time.Sleep(100 * time.Millisecond)
	h.primary.stopCS()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	all := [][]byte{warm}
	for _, recs := range acked {
		all = append(all, recs...)
	}
	if got := numChunks(m, "f"); got != 1 {
		t.Fatalf("expected 1 chunk, got %d", got)
	}
	survivors := h.all[1:]
	requireAckedEverywhere(t, h.handle, survivors, all)
	requireIdentical(t, h.handle, survivors)
	for i, cs := range survivors {
		requireNoUnknownData(t, fmt.Sprintf("survivor %d", i), chunkContent(cs, h.handle), all)
	}
}

// ---------------------------------------------------------------------------
// Re-replication
// ---------------------------------------------------------------------------

// A replica dies after its lease expired and a spare exists, so the master
// copies the chunk to the spare. Clients keep appending the whole time. When
// things settle, the new replica must hold every acknowledged record at the
// same offset as the others (no stale copy overwriting newer appends).
// This is a race: run it with -count=20 to give it a chance to show up.
func TestAppendsDuringReReplicationConverge(t *testing.T) {
	setLease(t, 200*time.Millisecond, 50*time.Millisecond)
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 4)
	byAddr := csAddrs(t, m, css)
	c := newTestClient(t, addr)
	mustOK(t, c.Create("f"), "create")
	mustOK(t, c.Open("f"), "open")

	var acked [][]byte
	for j := 0; j < 2; j++ {
		rec := tagged(fmt.Sprintf("[pre%d]", j), 24)
		mustOK(t, appendRetry(t, c, "f", rec), "append before crash")
		acked = append(acked, rec)
	}
	time.Sleep(leaseDuration + leaseMargin + 100*time.Millisecond) // the master may now move the chunk
	h := leaseHolder(t, m, byAddr, "f", 0)
	victim := h.secAddrs[0]
	byAddr[victim].stopCS()

	// Append right away, while the master is copying the chunk to the spare.
	for j := 0; j < 15; j++ {
		rec := tagged(fmt.Sprintf("[q%d]", j), 24)
		mustOK(t, appendRetry(t, c, "f", rec), "append during re-replication")
		acked = append(acked, rec)
		time.Sleep(20 * time.Millisecond)
	}

	var fresh string
	eventually(t, 3*time.Second, "chunk to move to the spare chunkserver", func() bool {
		for _, a := range replicaSet(chunkMeta(t, m, "f", 0)) {
			if a != h.pAddr && !contains(h.secAddrs, a) {
				fresh = a
			}
		}
		return fresh != ""
	})
	eventually(t, 3*time.Second, "spare to receive data", func() bool {
		return chunkContent(byAddr[fresh], h.handle) != nil
	})
	time.Sleep(300 * time.Millisecond) // let in-flight replication settle

	meta := chunkMeta(t, m, "f", 0)
	if contains(replicaSet(meta), victim) {
		t.Fatalf("dead chunkserver %s is still a replica", victim)
	}
	var live []*chunkServer
	for _, a := range replicaSet(meta) {
		live = append(live, byAddr[a])
	}
	if len(live) != 3 {
		t.Fatalf("chunk has %d replicas after re-replication, want 3", len(live))
	}
	requireAckedEverywhere(t, h.handle, live, acked)
	requireIdentical(t, h.handle, live)
	for i, cs := range live {
		requireNoUnknownData(t, fmt.Sprintf("replica %d", i), chunkContent(cs, h.handle), acked)
	}
}

// A chunkserver that is told to replicate a chunk it does not have must create
// it in place, without touching any other chunk it stores.
func TestReplicationCreatesMissingChunkInPlace(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	mustOK(t, err, "listen")
	t.Cleanup(func() { ln.Close() })
	cs := &chunkServer{ln: ln, done: make(chan struct{}), offsetMap: make(map[uint64]int)}
	go cs.listenClient()

	existing := []byte("data of an unrelated chunk")
	putChunk(cs, 1000, existing)

	msg := NewRAMulticast(false, []byte("replica"), 2000)
	msg.Offset = 0
	reply, err := rawSend(ln.Addr().String(), msg)
	mustOK(t, err, "send replication message for an unknown chunk")
	if reply.Err != "" {
		t.Fatalf("replica refused a replication message for a chunk it should create: %q", reply.Err)
	}
	if got := chunkContent(cs, 1000); !bytes.Equal(got, existing) {
		t.Fatalf("an unrelated chunk was modified: now %q", got)
	}
	if got := chunkContent(cs, 2000); !bytes.Equal(got, []byte("replica")) {
		t.Fatalf("new chunk holds %q, want %q", got, "replica")
	}
}

// Known gap: if a replica dies while its lease is still valid, the master only
// clears the slot and never retries, so the chunk stays on 2 replicas.
func TestReReplicationAfterCrashDuringValidLease(t *testing.T) {
	setLease(t, 300*time.Millisecond, 100*time.Millisecond)
	m, addr := startMaster(t)
	css := startChunkServers(t, addr, 4)
	byAddr := csAddrs(t, m, css)
	c := newTestClient(t, addr)
	mustOK(t, c.Create("f"), "create")
	mustOK(t, c.Open("f"), "open")
	rec := tagged("[A]", 20)
	mustOK(t, appendRetry(t, c, "f", rec), "append")

	h := leaseHolder(t, m, byAddr, "f", 0)
	byAddr[h.secAddrs[0]].stopCS() // the lease is still valid

	eventually(t, 4*time.Second, "chunk to be back on 3 live replicas", func() bool {
		return len(replicaSet(chunkMeta(t, m, "f", 0))) == 3
	})
	for _, a := range replicaSet(chunkMeta(t, m, "f", 0)) {
		if !holdsRecord(byAddr[a], h.handle, rec) {
			t.Fatalf("replica %s does not hold the record", a)
		}
	}
}

// ---------------------------------------------------------------------------
// Duplicate and delayed RPCs
// ---------------------------------------------------------------------------

// The network delivers the client's RecordAppend to the primary twice. There
// are no append IDs yet, so both are applied and acked: at-least-once. The
// replicas must still be identical and contain no unknown data. When append
// IDs are added, tighten the count check to exactly 1.
func TestDuplicateAppendRPCIsAtLeastOnce(t *testing.T) {
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)

	for i := 0; i < 2; i++ {
		reply, err := rawSend(h.pAddr, NewRAUnicast(b, h.handle))
		mustOK(t, err, "send append")
		if reply.Err != "" {
			t.Fatalf("append %d rejected: %q", i, reply.Err)
		}
	}
	requireIdentical(t, h.handle, h.all)
	requireAckedEverywhere(t, h.handle, h.all, [][]byte{a, b})
	requireNoUnknownData(t, "primary", chunkContent(h.primary, h.handle), [][]byte{a, b})
	if n := occurrences(h.primary, h.handle, b); n < 1 || n > 2 {
		t.Fatalf("B appears %d times, want 1 or 2 (at-least-once)", n)
	}
}

// Replication messages carry an explicit offset, so a duplicated or replayed
// message must not change a secondary or shift later appends.
func TestReplayedReplicationMessagesAreIdempotent(t *testing.T) {
	m, _, byAddr, c := failureCluster(t, "f")
	a, b, d, e := tagged("[A]", 20), tagged("[B]", 20), tagged("[D]", 20), tagged("[E]", 20)
	for _, rec := range [][]byte{a, b, d} {
		mustOK(t, appendRetry(t, c, "f", rec), "append "+recName(rec))
	}
	h := leaseHolder(t, m, byAddr, "f", 0)
	sec := byAddr[h.secAddrs[0]]
	before := chunkContent(sec, h.handle)

	replays := []struct {
		off  int
		data []byte
	}{{0, a}, {20, b}, {0, a}, {40, d}, {20, b}}
	for _, r := range replays {
		msg := NewRAMulticast(false, r.data, h.handle)
		msg.Offset = r.off
		reply, err := rawSend(h.secAddrs[0], msg)
		mustOK(t, err, "replay replication message")
		if reply.Err != "" {
			t.Fatalf("replayed message rejected: %q", reply.Err)
		}
	}
	if got := chunkContent(sec, h.handle); !bytes.Equal(got, before) {
		t.Fatalf("replaying old messages changed the secondary: %q, want %q", got, before)
	}

	mustOK(t, appendRetry(t, c, "f", e), "append after replays")
	requireIdentical(t, h.handle, h.all)
	requireAckedEverywhere(t, h.handle, h.all, [][]byte{a, b, d, e})
}

// The network duplicates the primary's replication message to a secondary. The
// record must still be stored exactly once on every replica.
func TestDuplicatedReplicationMessageAppliesOnce(t *testing.T) {
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)

	link := newFlakyLink(t, h.secAddrs[0])
	interpose(h.primary, h.handle, h.secAddrs[0], link)
	link.set("dup", 0)
	mustOK(t, appendRetry(t, c, "f", b), "append B over a duplicating link")

	if n := link.deliveredCount(); n < 2 {
		t.Fatalf("test setup: link delivered %d copies, want at least 2", n)
	}
	for i, cs := range h.all {
		if n := occurrences(cs, h.handle, b); n != 1 {
			t.Fatalf("replica %d holds B %d times, want exactly 1", i, n)
		}
	}
	requireIdentical(t, h.handle, h.all)
}

// A replication message is delayed past the primary's timeout, so the append
// fails and the client retries. When the late message finally arrives it must
// land at its original offset (filling the gap), not corrupt or shift data.
func TestDelayedReplicationArrivesAfterRetry(t *testing.T) {
	m, _, byAddr, c := failureCluster(t, "f")
	a, b := tagged("[A]", 20), tagged("[B]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)

	link := newFlakyLink(t, h.secAddrs[0])
	interpose(h.primary, h.handle, h.secAddrs[0], link)
	link.set("delay", 800*time.Millisecond) // the primary gives up after 500ms

	err := c.RecordAppend("f", b)
	if err == nil {
		t.Fatalf("append was acknowledged although a secondary timed out")
	}
	if !errors.Is(err, ErrRetry) {
		t.Fatalf("timed-out replication returned %v, want ErrRetry", err)
	}

	link.set("pass", 0)
	mustOK(t, appendRetry(t, c, "f", b), "retry B")
	eventually(t, 3*time.Second, "the delayed message to reach the secondary", func() bool {
		return link.deliveredCount() >= 2
	})
	time.Sleep(100 * time.Millisecond)

	requireIdentical(t, h.handle, h.all)
	requireAckedEverywhere(t, h.handle, h.all, [][]byte{a, b})
	requireNoUnknownData(t, "secondary", chunkContent(byAddr[h.secAddrs[0]], h.handle), [][]byte{a, b})
}

// ---------------------------------------------------------------------------
// Master failure (documented limitation)
// ---------------------------------------------------------------------------

// The master is a single point of failure and the proposal assumes it never
// crashes. This test pins down what happens if it does:
//   - every client operation fails with an error (no hang, no made-up data);
//   - the chunkservers still hold the data and answer direct reads;
//   - a primary keeps accepting appends only until its lease runs out; with no
//     master to renew it, appends then stop, so two primaries never exist;
//   - nothing is recovered: there is no operation log or master restart.
func TestMasterFailureLimitations(t *testing.T) {
	setLease(t, 400*time.Millisecond, 100*time.Millisecond)
	m, maddr := startMaster(t)
	px := startMasterProxy(t, maddr)
	css := startChunkServers(t, px.addr(), 3)
	eventually(t, time.Second, "registration", func() bool { return numChunkServers(m) == 3 })
	byAddr := csAddrs(t, m, css)
	c := newTestClient(t, px.addr())
	mustOK(t, c.Create("f"), "create")
	mustOK(t, c.Open("f"), "open")
	a, b, late := tagged("[A]", 20), tagged("[B]", 20), tagged("[LATE]", 20)
	mustOK(t, appendRetry(t, c, "f", a), "append A")
	h := leaseHolder(t, m, byAddr, "f", 0)

	px.kill() // the master crashes

	// 1. Control plane: every operation fails promptly.
	var errCreate, errRead, errAppend error
	var readData []byte
	within(t, 5*time.Second, "client operations to return after the master died", func() {
		errCreate = c.Create("g")
		readData, errRead = c.Read("f", 0, 20)
		errAppend = c.RecordAppend("f", late)
	})
	mustFail(t, errCreate, "create with the master down")
	mustFail(t, errAppend, "append with the master down")
	if errRead == nil || len(readData) != 0 {
		t.Fatalf("read with the master down returned %d bytes and error %v, want an error and no data",
			len(readData), errRead)
	}

	// 2. Data plane: the chunkservers still serve what they hold.
	rd, err := rawSend(h.pAddr, NewReadRequestCS(h.handle, 0, len(a)))
	mustOK(t, err, "read directly from the primary")
	if !bytes.Equal(rd.Data, a) {
		t.Fatalf("chunkserver returned %q, want %q", rd.Data, a)
	}

	// 3. While the lease lasts, the primary does not need the master.
	ack, err := rawSend(h.pAddr, NewRAUnicast(b, h.handle))
	mustOK(t, err, "append directly to the primary")
	if ack.Err != "" {
		t.Fatalf("primary refused an append inside its lease: %q", ack.Err)
	}
	requireAckedEverywhere(t, h.handle, h.all, [][]byte{a, b})

	// 4. Nobody can renew the lease, so appends stop when it expires.
	time.Sleep(leaseDuration + 100*time.Millisecond)
	ack, err = rawSend(h.pAddr, NewRAUnicast(late, h.handle))
	mustOK(t, err, "append after the lease expired")
	if ack.Err == "" {
		t.Fatalf("primary accepted an append after its lease expired with no master to renew it")
	}
	for i, cs := range h.all {
		if holdsRecord(cs, h.handle, late) {
			t.Fatalf("replica %d holds a record that was never acknowledged", i)
		}
	}
}
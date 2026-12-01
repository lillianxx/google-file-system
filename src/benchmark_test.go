package main

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ===========================================================================
// Benchmarks
//
// Run (no -race: the race detector slows everything down 5-10x):
//   go test -run='^$' -bench=. -benchtime=2s
// One group only, e.g.:
//   go test -run='^$' -bench=BenchmarkRead
// ===========================================================================

// ---------------------------------------------------------------------------
// Benchmark helpers. They take testing.TB so they work in benchmarks; the
// test helpers above take *testing.T.
// ---------------------------------------------------------------------------

// benchCluster starts a master and n chunkservers and waits for registration.
func benchCluster(tb testing.TB, n int) (*master, string, []*chunkServer) {
	tb.Helper()
	m, err := newMaster(0)
	if err != nil {
		tb.Fatalf("newMaster: %v", err)
	}
	tb.Cleanup(func() { m.ln.Close() })
	addr := m.ln.Addr().String()
	css := make([]*chunkServer, 0, n)
	for i := 0; i < n; i++ {
		cs, err := newChunkServer(addr, 0)
		if err != nil {
			tb.Fatalf("newChunkServer: %v", err)
		}
		css = append(css, cs)
	}
	tb.Cleanup(func() {
		for _, cs := range css {
			select {
			case <-cs.done:
			default:
				cs.stopCS()
			}
		}
	})
	benchWait(tb, 2*time.Second, "chunkserver registration", func() bool {
		return numChunkServers(m) == n
	})
	return m, addr, css
}

// benchClient connects a client and opens path (creating it if create).
func benchClient(tb testing.TB, addr, path string, create bool) Client {
	tb.Helper()
	c, err := NewClient(addr)
	if err != nil {
		tb.Fatalf("NewClient: %v", err)
	}
	tb.Cleanup(func() { c.(*client).conn.Close() })
	if create {
		if err := c.Create(path); err != nil {
			tb.Fatalf("create %s: %v", path, err)
		}
	}
	if err := c.Open(path); err != nil {
		tb.Fatalf("open %s: %v", path, err)
	}
	return c
}

// benchAppend is one logical append: it retries on ErrRetry.
func benchAppend(c Client, path string, data []byte) error {
	var err error
	for i := 0; i < 200; i++ {
		if err = c.RecordAppend(path, data); !errors.Is(err, ErrRetry) {
			return err
		}
		time.Sleep(2 * time.Millisecond)
	}
	return err
}

func benchWait(tb testing.TB, d time.Duration, what string, cond func() bool) {
	tb.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	tb.Fatalf("timed out after %v waiting for: %s", d, what)
}

// benchSetLease shortens the lease; call it BEFORE benchCluster.
func benchSetLease(tb testing.TB, d, margin time.Duration) {
	oldD, oldM := leaseDuration, leaseMargin
	leaseDuration, leaseMargin = d, margin
	tb.Cleanup(func() { leaseDuration, leaseMargin = oldD, oldM })
}

// benchAddrs maps the address the master knows to each chunkserver.
func benchAddrs(tb testing.TB, m *master, css []*chunkServer) map[string]*chunkServer {
	tb.Helper()
	out := make(map[string]*chunkServer)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, cs := range css {
		_, want, _ := net.SplitHostPort(cs.ln.Addr().String())
		for a := range m.chunkServers {
			if _, p, _ := net.SplitHostPort(a); p == want {
				out[a] = cs
			}
		}
	}
	return out
}

// benchMeta returns a copy of the master's metadata for chunk idx of path.
func benchMeta(tb testing.TB, m *master, path string, idx int) chunkhandleStruct {
	tb.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.fileMap[path]
	if !ok || idx >= len(f.chunkhandlelist) {
		tb.Fatalf("no chunk %d for %s", idx, path)
	}
	return *f.chunkhandlelist[idx]
}

// benchFillFile appends records of recSize bytes until the file holds about
// total bytes. With recSize dividing chunkSize there is no padding.
func benchFillFile(tb testing.TB, c Client, path string, total, recSize int) int {
	tb.Helper()
	rec := make([]byte, recSize)
	n := 0
	for n+recSize <= total {
		if err := benchAppend(c, path, rec); err != nil {
			tb.Fatalf("fill: %v", err)
		}
		n += recSize
	}
	return n
}

// reportLatency adds p50/p99 latency (in microseconds) to the benchmark output.
func reportLatency(b *testing.B, lat []time.Duration) {
	if len(lat) == 0 {
		return
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	b.ReportMetric(float64(lat[len(lat)/2].Microseconds()), "p50-us")
	b.ReportMetric(float64(lat[len(lat)*99/100].Microseconds()), "p99-us")
}

// runParallel runs b.N operations spread over len(clients) goroutines, one
// client per goroutine (a client is not goroutine-safe).
func runParallel(b *testing.B, clients []Client, op func(c Client, r *rand.Rand) error) {
	var next int64
	var wg sync.WaitGroup
	var failed atomic.Value
	b.ResetTimer()
	for i, c := range clients {
		wg.Add(1)
		go func(c Client, seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for atomic.AddInt64(&next, 1) <= int64(b.N) {
				if err := op(c, r); err != nil {
					failed.Store(err)
					return
				}
			}
		}(c, int64(i))
	}
	wg.Wait()
	b.StopTimer()
	if err, _ := failed.Load().(error); err != nil {
		b.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// 1. Read throughput and latency
// ---------------------------------------------------------------------------

const benchFileSize = 1_000_000 // 100 full chunks

// One client reads a random region of a 1 MB file. Sizes cover a fraction of
// a chunk, exactly one chunk, and a read spanning four chunks.
func BenchmarkRead(b *testing.B) {
	for _, size := range []int{100, 1_000, 10_000, 40_000} {
		b.Run(fmt.Sprintf("size=%dB", size), func(b *testing.B) {
			_, addr, _ := benchCluster(b, 3)
			c := benchClient(b, addr, "f", true)
			fileSize := benchFillFile(b, c, "f", benchFileSize, 2500)
			r := rand.New(rand.NewSource(1))
			lat := make([]time.Duration, 0, b.N)

			b.SetBytes(int64(size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				off := r.Intn(fileSize - size + 1)
				start := time.Now()
				got, err := c.Read("f", off, size)
				lat = append(lat, time.Since(start))
				if err != nil || len(got) != size {
					b.Fatalf("read %d@%d: %d bytes, %v", size, off, len(got), err)
				}
			}
			b.StopTimer()
			reportLatency(b, lat)
		})
	}
}

// N clients read random 10 KB regions at the same time (aggregate throughput).
func BenchmarkReadParallel(b *testing.B) {
	const size = 10_000
	for _, n := range []int{1, 2, 4, 8, 16} {
		b.Run(fmt.Sprintf("clients=%d", n), func(b *testing.B) {
			_, addr, _ := benchCluster(b, 3)
			w := benchClient(b, addr, "f", true)
			fileSize := benchFillFile(b, w, "f", benchFileSize, 2500)
			clients := make([]Client, n)
			for i := range clients {
				clients[i] = benchClient(b, addr, "f", false)
			}
			b.SetBytes(size)
			runParallel(b, clients, func(c Client, r *rand.Rand) error {
				off := r.Intn(fileSize - size + 1)
				got, err := c.Read("f", off, size)
				if err == nil && len(got) != size {
					err = fmt.Errorf("short read: %d bytes", len(got))
				}
				return err
			})
		})
	}
}

// ---------------------------------------------------------------------------
// 2. RecordAppend throughput and latency
// ---------------------------------------------------------------------------

// One client appends records of different sizes. Bigger records fill chunks
// sooner, so padding and moving to a new chunk happen more often.
func BenchmarkAppend(b *testing.B) {
	for _, size := range []int{10, 100, 1_000, 2_500} {
		b.Run(fmt.Sprintf("size=%dB", size), func(b *testing.B) {
			_, addr, _ := benchCluster(b, 3)
			c := benchClient(b, addr, "f", true)
			rec := make([]byte, size)
			if err := benchAppend(c, "f", rec); err != nil { // first append sets up chunk + lease
				b.Fatal(err)
			}
			lat := make([]time.Duration, 0, b.N)

			b.SetBytes(int64(size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := time.Now()
				err := benchAppend(c, "f", rec)
				lat = append(lat, time.Since(start))
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			reportLatency(b, lat)
		})
	}
}

// N clients append 100-byte records to the SAME file: every append goes
// through one primary, which orders them under its lock.
func BenchmarkAppendSameFile(b *testing.B) {
	const size = 100
	for _, n := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("clients=%d", n), func(b *testing.B) {
			_, addr, _ := benchCluster(b, 3)
			first := benchClient(b, addr, "f", true)
			if err := benchAppend(first, "f", make([]byte, size)); err != nil {
				b.Fatal(err)
			}
			clients := []Client{first}
			for len(clients) < n {
				clients = append(clients, benchClient(b, addr, "f", false))
			}
			rec := make([]byte, size)
			b.SetBytes(size)
			runParallel(b, clients, func(c Client, _ *rand.Rand) error {
				return benchAppend(c, "f", rec)
			})
		})
	}
}

// N clients each append to their OWN file, so the primaries can be on
// different chunkservers. Compare with BenchmarkAppendSameFile.
func BenchmarkAppendDifferentFiles(b *testing.B) {
	const size = 100
	for _, n := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("clients=%d", n), func(b *testing.B) {
			_, addr, _ := benchCluster(b, 3)
			clients := make([]Client, n)
			paths := map[Client]string{}
			for i := range clients {
				p := fmt.Sprintf("f%d", i)
				clients[i] = benchClient(b, addr, p, true)
				paths[clients[i]] = p
				if err := benchAppend(clients[i], p, make([]byte, size)); err != nil {
					b.Fatal(err)
				}
			}
			rec := make([]byte, size)
			b.SetBytes(size)
			runParallel(b, clients, func(c Client, _ *rand.Rand) error {
				return benchAppend(c, paths[c], rec)
			})
		})
	}
}

// ---------------------------------------------------------------------------
// 3. Recovery time. Each iteration builds a fresh cluster, crashes something
// and times only the recovery. Read the "recovery-ms" column: ns/op also
// includes building the cluster. (The setup is deliberately left on the
// benchmark clock, so Go runs only a handful of iterations instead of
// thousands of clusters.)
// ---------------------------------------------------------------------------

// recoveryTimer collects the recovery time of each iteration.
type recoveryTimer struct {
	total time.Duration
	n     int
}

func (r *recoveryTimer) add(d time.Duration) { r.total += d; r.n++ }

func (r *recoveryTimer) report(b *testing.B) {
	if r.n > 0 {
		b.ReportMetric(float64(r.total.Microseconds())/float64(r.n)/1000, "recovery-ms")
	}
}

// Time for the master to notice a chunkserver that hangs: it keeps its
// connection open but stops sending heartbeats. Expected: about heartbeatTimeout.
// (A clean crash closes the TCP connection and is noticed almost at once.)
func BenchmarkRecoveryDetectHungChunkserver(b *testing.B) {
	var rt recoveryTimer
	for i := 0; i < b.N; i++ {
		m, addr, _ := benchCluster(b, 0)
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			b.Fatal(err)
		}
		writeMsg(NewCSJoin(1), conn) // registers, then never sends a heartbeat
		benchWait(b, time.Second, "registration", func() bool { return numChunkServers(m) == 1 })
		start := time.Now()
		benchWait(b, 5*time.Second, "hung chunkserver to be dropped", func() bool {
			return numChunkServers(m) == 0
		})
		rt.add(time.Since(start))
		conn.Close()
	}
	rt.report(b)
}

// A replica crashes; time until a client read of that chunk succeeds again.
// Expected: close to zero, the client just tries the next replica.
func BenchmarkRecoveryReadAfterReplicaCrash(b *testing.B) {
	var rt recoveryTimer
	for i := 0; i < b.N; i++ {
		m, addr, css := benchCluster(b, 3)
		c := benchClient(b, addr, "f", true)
		benchFillFile(b, c, "f", 5000, 1000)
		victim := benchAddrs(b, m, css)[benchMeta(b, m, "f", 0).cs1] // first location tried
		start := time.Now()
		victim.stopCS()
		for {
			if got, err := c.Read("f", 0, 5000); err == nil && len(got) == 5000 {
				break
			}
		}
		rt.add(time.Since(start))
	}
	rt.report(b)
}

// The primary crashes; time until an append succeeds again. The master must
// wait for the old lease to expire, so this should track lease + margin.
func BenchmarkRecoveryAppendPrimaryCrash(b *testing.B) {
	for _, lease := range []time.Duration{100 * time.Millisecond, 300 * time.Millisecond, 1 * time.Second} {
		b.Run(fmt.Sprintf("lease=%v", lease), func(b *testing.B) {
			benchSetLease(b, lease, lease/10)
			var rt recoveryTimer
			for i := 0; i < b.N; i++ {
				m, addr, css := benchCluster(b, 3)
				c := benchClient(b, addr, "f", true)
				if err := benchAppend(c, "f", []byte("x")); err != nil {
					b.Fatal(err)
				}
				primary := benchAddrs(b, m, css)[benchMeta(b, m, "f", 0).primary]
				start := time.Now()
				primary.stopCS()
				for c.RecordAppend("f", []byte("y")) != nil {
					time.Sleep(time.Millisecond)
				}
				rt.add(time.Since(start))
			}
			rt.report(b)
		})
	}
}

// A secondary crashes; time until an append succeeds again. The master
// re-sends the lease without the dead replica, so this should NOT wait for
// the (default 60 s) lease to expire.
func BenchmarkRecoveryAppendSecondaryCrash(b *testing.B) {
	var rt recoveryTimer
	for i := 0; i < b.N; i++ {
		m, addr, css := benchCluster(b, 3)
		c := benchClient(b, addr, "f", true)
		if err := benchAppend(c, "f", []byte("x")); err != nil {
			b.Fatal(err)
		}
		meta := benchMeta(b, m, "f", 0)
		byAddr := benchAddrs(b, m, css)
		var secondary *chunkServer
		for _, a := range []string{meta.cs1, meta.cs2, meta.cs3} {
			if a != "" && a != meta.primary {
				secondary = byAddr[a]
				break
			}
		}
		start := time.Now()
		secondary.stopCS()
		for c.RecordAppend("f", []byte("y")) != nil {
			time.Sleep(time.Millisecond)
		}
		rt.add(time.Since(start))
	}
	rt.report(b)
}

// A replica of a full chunk crashes; time until the chunk is back on three
// live chunkservers that all hold the data (detection + copy).
func BenchmarkRecoveryReReplication(b *testing.B) {
	benchSetLease(b, 100*time.Millisecond, 20*time.Millisecond)
	var rt recoveryTimer
	for i := 0; i < b.N; i++ {
		m, addr, css := benchCluster(b, 4)
		c := benchClient(b, addr, "f", true)
		benchFillFile(b, c, "f", chunkSize, 2500) // exactly one full chunk
		time.Sleep(200 * time.Millisecond)        // lease expired: no longer being appended to
		meta := benchMeta(b, m, "f", 0)
		byAddr := benchAddrs(b, m, css)
		victim := meta.cs2
		start := time.Now()
		byAddr[victim].stopCS()
		benchWait(b, 5*time.Second, "chunk back on 3 replicas", func() bool {
			cur := benchMeta(b, m, "f", 0)
			n := 0
			for _, a := range []string{cur.cs1, cur.cs2, cur.cs3} {
				cs, ok := byAddr[a]
				if !ok || a == victim {
					continue
				}
				cs.mu.Lock()
				off, has := cs.offsetMap[cur.chunkhandle]
				full := has && cs.disk[off].size == chunkSize
				cs.mu.Unlock()
				if full {
					n++
				}
			}
			return n == 3
		})
		rt.add(time.Since(start))
	}
	rt.report(b)
}

// ---------------------------------------------------------------------------
// 4. Master metadata size vs. data size
// ---------------------------------------------------------------------------

// Writes 20 files of 50 KB (5 chunks each) and reports how much metadata the
// master keeps compared with the data stored on the chunkservers.
//
// The metadata size is an estimate of the bytes in each field (strings,
// integers, times, pointers); Go's own map and allocation overhead is not
// counted. Data size counts every replica.
func BenchmarkMetadataSize(b *testing.B) {
	m, addr, css := benchCluster(b, 3)
	const files, perFile = 20, 5 * chunkSize
	for i := 0; i < files; i++ {
		p := fmt.Sprintf("file%02d", i)
		c := benchClient(b, addr, p, true)
		benchFillFile(b, c, p, perFile, 2500)
		c.Close(p)
	}

	var meta, data, chunks int
	for i := 0; i < b.N; i++ { // the measurement is cheap; repeat it for b.N
		meta, chunks = metadataBytes(m)
		data = storedBytes(css)
	}
	b.ReportMetric(float64(meta), "meta-bytes")
	b.ReportMetric(float64(data), "data-bytes")
	b.ReportMetric(float64(meta)/float64(chunks), "meta-bytes/chunk")
	b.ReportMetric(100*float64(meta)/float64(data), "meta/data-%")
}

// metadataBytes estimates the master's metadata size and counts its chunks.
func metadataBytes(m *master) (bytes, chunks int) {
	const ptr, i64, timeSize = 8, 8, 24
	m.mu.Lock()
	defer m.mu.Unlock()
	for name, f := range m.fileMap { // file namespace
		bytes += len(name) + len(f.name) + i64 + ptr*len(f.chunkhandlelist)
	}
	for _, ch := range m.chunkHandleMap { // one record per chunk
		bytes += i64 /*key*/ + i64 /*handle*/ + len(ch.cs1) + len(ch.cs2) + len(ch.cs3) +
			i64 /*version*/ + len(ch.primary) + timeSize /*lease*/
		chunks++
	}
	for addr, cs := range m.chunkServers { // per-chunkserver index of its chunks
		cs.mu.Lock()
		bytes += len(addr) + len(cs.addr) + (i64+ptr)*len(cs.chunkHandleMapCS)
		cs.mu.Unlock()
	}
	return bytes, chunks
}

// storedBytes is the number of chunk bytes held by all chunkservers.
func storedBytes(css []*chunkServer) int {
	total := 0
	for _, cs := range css {
		cs.mu.Lock()
		for _, off := range cs.offsetMap {
			total += cs.disk[off].size
		}
		cs.mu.Unlock()
	}
	return total
}

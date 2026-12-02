package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"
)

const (
	chunkSize  = 10000
	rpcTimeout = 5 * time.Second
	// leaseTimeoutMillis = 60000
)

type chunkServer struct {
	mu   sync.Mutex
	port int
	conn net.Conn
	ln   net.Listener  // listen for client connection
	done chan struct{} // exit goroutine

	offsetMap   map[uint64]int // mapping chunkhandle to diskoffset
	disk        []chunk        // slice of chunk
	leaseDur    time.Duration
	appendLocks map[uint64]*sync.Mutex
}

type chunk struct {
	content         [chunkSize]byte // each chunk contains an fixed size of bytes
	size            int             // keep track of the size of the chunk, how many byte did it write
	version         int             //
	leaseExpireTime time.Time
	secondaries     []string //addrs of secondaries
}

func newChunkServer(hostport string, port int) (*chunkServer, error) {
	cs := &chunkServer{
		done:      make(chan struct{}),
		offsetMap: make(map[uint64]int),
		disk:      make([]chunk, 0),
		leaseDur:  leaseDuration,
	}

	// open up listener
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return nil, err
	}

	_, portstr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ = strconv.Atoi(portstr)

	//connect to master
	addr, err := net.ResolveTCPAddr("tcp", hostport)
	if err != nil {
		ln.Close()
		return nil, err
	}
	conn, err := net.DialTCP("tcp", nil, addr)
	if err != nil {
		ln.Close()
		return nil, err
	}

	//it needs its own tcp connection too for talking with clients
	// - sends it to master, master sends this chunkserver's port to client
	// - use the second input (port) for it
	msg := NewCSJoin(port)
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		ln.Close()
		conn.Close()
		return nil, err4
	}
	msgByte = append(msgByte, '\n')
	_, err5 := conn.Write(msgByte)
	if err5 != nil {
		ln.Close()
		conn.Close()
		return nil, err5
	}

	cs.conn = conn
	cs.ln = ln
	cs.port = port
	go cs.heartbeat()
	go cs.listenClient()
	go cs.listenMaster()
	return cs, nil
}

func (cs *chunkServer) listenMaster() {
	reader := bufio.NewReader(cs.conn)

	for {
		msg, err1 := readMsg(reader)
		if err1 != nil {
			return
		}

		msgType := msg.Type
		switch msgType {
		case HB:
			toDelete := msg.ChunkHandleList
			cs.mu.Lock()
			for _, handle := range toDelete {
				delete(cs.offsetMap, handle)
				dbg("GC: deleted chunk %d", handle)
			}
			cs.mu.Unlock()
		case CreateChunk:
			cs.mu.Lock()
			_, ok := cs.offsetMap[msg.ChunkHandle]
			if ok {
				cs.mu.Unlock()
				continue
			}
			diskOffset := len(cs.disk)
			cs.offsetMap[msg.ChunkHandle] = diskOffset
			newChunk := chunk{
				content: [chunkSize]byte{},
				size:    0,
			}
			cs.disk = append(cs.disk, newChunk)
			cs.mu.Unlock()
		case BroadcastLease:
			cs.mu.Lock()
			addrlist := msg.CSAddr
			chunkoffset, ok := cs.offsetMap[msg.ChunkHandle]
			if !ok || len(addrlist) == 0 {
				cs.mu.Unlock()
				continue
			}
			chunk := &cs.disk[chunkoffset]

			//check if it's the primary
			_, portstr, err := net.SplitHostPort(addrlist[0])
			if err != nil {
				cs.mu.Unlock()
				continue
			}
			port, err := strconv.Atoi(portstr)
			if err != nil {
				cs.mu.Unlock()
				continue
			}

			if port == cs.port {
				// debug print!
				dbg("I am PRIMARY for chunk %d (v%d), secondaries %v", msg.ChunkHandle, msg.VersionNum, addrlist[1:])
				chunk.leaseExpireTime = time.Now().Add(cs.leaseDur)
				chunk.secondaries = addrlist[1:]
			} else {
				dbg("I am secondary for chunk %d (v%d), primary %s", msg.ChunkHandle, msg.VersionNum, addrlist[0])
				chunk.leaseExpireTime = time.Time{} // 不是 primary, 如果以前是，现在也不是了
			}

			chunk.version = msg.VersionNum
			cs.mu.Unlock()
		case ReassignChunk:
			go cs.fetchChunk(msg.RqFrom, msg.ChunkHandle) // don't block the master read loop
		}
	}
}

func (cs *chunkServer) heartbeat() {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-cs.done:
			return
		case <-ticker.C:
			// make the chunk handle list out of the struct
			var chunkHandleList []uint64
			var versionList []int

			cs.mu.Lock()
			for chunkHandle, offset := range cs.offsetMap {
				chunkHandleList = append(chunkHandleList, chunkHandle)
				versionList = append(versionList, cs.disk[offset].version)
			}
			cs.mu.Unlock()

			msg := NewHB(chunkHandleList, versionList, "")
			err1 := writeMsg(msg, cs.conn)
			if err1 != nil {
				continue
			}
		}
	}
}

func (cs *chunkServer) listenClient() {
	for {
		conn, err := cs.ln.Accept()
		if err != nil {
			return
		}
		go cs.handleClient(conn)
	}
}

// not always client, could be a primary chunk server
func (cs *chunkServer) handleClient(conn net.Conn) {
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(rpcTimeout))
	reader := bufio.NewReader(conn)
	msg, err1 := readMsg(reader)
	if err1 != nil {
		return
	}
	switch msg.Type {
	case ReadRequestCS:
		chunkHandle := msg.ChunkHandle
		chunkOffset := msg.Offset
		readlen := msg.Length

		cs.mu.Lock()
		diskOffset, ok := cs.offsetMap[chunkHandle]
		if !ok {
			cs.mu.Unlock()
			conn.Close()
			return
		}

		content := cs.disk[diskOffset]
		cs.mu.Unlock()

		var end int
		if chunkOffset+readlen > content.size {
			end = content.size
		} else {
			end = chunkOffset + readlen
		}

		var data []byte
		if chunkOffset >= 0 && chunkOffset < end {
			data = content.content[chunkOffset:end]
		}

		// send data back to client
		replyMsg := NewReadReplyCS(data, "")
		err2 := writeMsg(replyMsg, conn)
		if err2 != nil {
			conn.Close()
			return
		}
		conn.Close()
	case RAUnicast:
		handle := msg.ChunkHandle
		n := len(msg.Data)
		if n > chunkSize {
			writeMsg(NewRAAck(RecordTooLarge), conn)
			return
		}

		// one append at a time per chunk, so offsets are handed out in order
		al := cs.appendLock(handle)
		al.Lock()
		defer al.Unlock()

		cs.mu.Lock()
		chunkoffset, ok := cs.offsetMap[handle]
		if !ok {
			cs.mu.Unlock()
			writeMsg(NewRAAck("chunk not found"), conn)
			return
		}
		ch := &cs.disk[chunkoffset]
		if time.Now().After(ch.leaseExpireTime) {
			cs.mu.Unlock()
			writeMsg(NewRAAck("not primary"), conn)
			return
		}
		secondaries := append([]string(nil), ch.secondaries...)
		offset := ch.size
		pad := offset+n > chunkSize
		cs.mu.Unlock()

		// 1. secondaries first (no lock held while talking to the network)
		var fwd *Message
		if pad {
			fwd = NewRAMulticast(true, nil, handle)
		} else {
			fwd = NewRAMulticast(false, msg.Data, handle)
			fwd.Offset = offset
		}
		secondaryFailed := false
		for _, addr := range secondaries {
			if err := cs.writeMulticastMsg(fwd, addr); err != nil {
				secondaryFailed = true
				dbg("[primary] forward chunk %d to %s FAILED: %v", handle, addr, err)
			}
		}

		// 2. commit on the primary only now
		reply := ""
		cs.mu.Lock()
		idx, ok := cs.offsetMap[handle]
		switch {
		case !ok: // chunk was garbage collected meanwhile
			reply = "chunk not found"
		case pad:
			cs.disk[idx].size = chunkSize
			reply = ChunkFull
			dbg("[primary] chunk %d full: padded %dB (offset %d to %d), reply ChunkFull", handle, chunkSize-offset, offset, chunkSize)
		case secondaryFailed:
			reply = "secondary failed" // primary unchanged: retry reuses this offset
			dbg("[primary] chunk %d: not committing, client will retry offset %d", handle, offset)
		default:
			c := &cs.disk[idx]
			copy(c.content[offset:], msg.Data)
			c.size = offset + n
			dbg("[primary] chunk %d: committed %dB at offset %d", handle, n, offset)
		}
		cs.mu.Unlock()
		writeMsg(NewRAAck(reply), conn)

	case RAMulticast:
		cs.mu.Lock()
		chunkhandle := msg.ChunkHandle
		chunkoffset, ok := cs.offsetMap[chunkhandle]
		if !ok {
			// primary has this chunk, so create it here
			chunkoffset = len(cs.disk)
			cs.disk = append(cs.disk, chunk{})
			cs.offsetMap[chunkhandle] = chunkoffset
		}
		chunk := &cs.disk[chunkoffset]

		if msg.Pad {
			chunk.size = chunkSize
		} else {
			end := msg.Offset + len(msg.Data)
			if msg.Offset < 0 || end > chunkSize {
				cs.mu.Unlock()
				writeMsg(NewRAAck("bad offset"), conn)
				conn.Close()
				return
			}
			copy(chunk.content[msg.Offset:], msg.Data)
			if end > chunk.size {
				chunk.size = end
			}
		}
		cs.mu.Unlock()
		if msg.Pad {
			dbg("[secondary] chunk %d: padded to %d bytes", chunkhandle, chunkSize)
		} else {
			dbg("[secondary] chunk %d: wrote %dB at offset %d", chunkhandle, len(msg.Data), msg.Offset)
		}
		writeMsg(NewRAAck(""), conn)
		conn.Close()
	case RequestChunk: //send chunk to requesting chunkserver
		cs.mu.Lock()
		handle := msg.ChunkHandle
		offset, ok := cs.offsetMap[handle]
		if !ok {
			//send back an err msg probably
			conn.Close()
			cs.mu.Unlock()
			return
		}
		chunk := cs.disk[offset]
		msg := NewGiveChunk(handle, chunk.content[:chunk.size], chunk.version, chunk.size) //might be 1 off
		dbg("re-replication: sending chunk %d (%d bytes, v%d) to another chunkserver", handle, chunk.size, chunk.version)
		err2 := writeMsg(msg, conn)
		if err2 != nil {
			conn.Close()
			cs.mu.Unlock()
			return
		}
		cs.mu.Unlock()
		conn.Close()
	case GiveChunk: //got chunk from another chunkserver
		cs.applyChunk(msg)
	}
}

// applyChunk merges a copy of a chunk into the local one. It rejects
// malformed copies, never shrinks the local chunk, and never lowers the version.
func (cs *chunkServer) applyChunk(msg *Message) error {
	if msg.Length < 0 || msg.Length > chunkSize || len(msg.Data) != msg.Length {
		return errors.New("bad chunk copy")
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	offset, ok := cs.offsetMap[msg.ChunkHandle]
	if !ok {
		offset = len(cs.disk)
		cs.disk = append(cs.disk, chunk{})
		cs.offsetMap[msg.ChunkHandle] = offset
	}
	ch := &cs.disk[offset]
	copy(ch.content[:msg.Length], msg.Data) // fills holes; same bytes if already present
	if msg.Length > ch.size {
		ch.size = msg.Length // keep appends that arrived after the copy was taken
	}
	if msg.VersionNum > ch.version {
		ch.version = msg.VersionNum
	}
	return nil
}

// appendLock returns the per-chunk lock that serialises appends on a primary.
func (cs *chunkServer) appendLock(handle uint64) *sync.Mutex {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.appendLocks == nil {
		cs.appendLocks = make(map[uint64]*sync.Mutex)
	}
	l, ok := cs.appendLocks[handle]
	if !ok {
		l = &sync.Mutex{}
		cs.appendLocks[handle] = l
	}
	return l
}

// fetchChunk copies a chunk from another chunkserver and tells the master
// whether it worked.
func (cs *chunkServer) fetchChunk(from string, handle uint64) {
	dbg("re-replication: fetching chunk %d from %s", handle, from)
	errStr := ""
	if err := cs.pullChunk(from, handle); err != nil {
		errStr = err.Error()
	}
	if errStr == "" {
		dbg("re-replication: got chunk %d, reporting READY to master", handle)
	} else {
		dbg("re-replication: copy of chunk %d failed: %s", handle, errStr)
	}
	writeMsg(NewReplicaReady(handle, errStr), cs.conn)
}

func (cs *chunkServer) pullChunk(from string, handle uint64) error {
	conn, err := net.DialTimeout("tcp", from, 500*time.Millisecond)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(rpcTimeout))
	if err := writeMsg(NewRequestChunk(handle), conn); err != nil {
		return err
	}
	reply, err := readMsg(bufio.NewReader(conn))
	if err != nil {
		return err
	}
	if reply.Type != GiveChunk || reply.ChunkHandle != handle {
		return errors.New("unexpected reply to RequestChunk")
	}
	return cs.applyChunk(reply)
}

// should this be an infinite for loop? to keep trying to write the multicast message also the error msg isn't used at all oops
func (cs *chunkServer) writeMulticastMsg(msg *Message, addr1 string) error {
	conn, err := net.DialTimeout("tcp", addr1, 500*time.Millisecond)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(500 * time.Millisecond))

	if err := writeMsg(msg, conn); err != nil {
		return err
	}
	reply, err := readMsg(bufio.NewReader(conn))
	if err != nil {
		return err
	}
	if reply.Err != "" {
		return errors.New(reply.Err)
	}
	return nil
}

// To kill chunkserver?
func (cs *chunkServer) stopCS() {
	close(cs.done)
	cs.ln.Close()
	cs.conn.Close()
}

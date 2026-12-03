package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"
)

var (
	leaseDuration = 60 * time.Second
	leaseMargin   = 1 * time.Second
)

const (
	heartbeatInterval = 100 * time.Millisecond
	heartbeatTimeout  = 5 * heartbeatInterval
	// assume chunk server crash if no heartbeat for this long
)

type master struct {
	mu              sync.Mutex
	ln              net.Listener
	fileMap         map[string]*file                //map[file name/path] --> file info
	chunkServers    map[string]*chunkServerMetadata //map["host:port"] --> chunkserver info
	chunkHandleMap  map[uint64]*chunkhandleStruct   //map[chunk handle] --> chunk handle metadata
	nextChunkHandle uint64                          // used for distributing chunks to chunkservers

	leaseDur    time.Duration // lease duration
	leaseMargin time.Duration // time before master assigns lease again after expiration
}

type file struct {
	name            string
	size            uint64               // update whenever we append sth to the file
	chunkhandlelist []*chunkhandleStruct // map from each chunk identifier to 3 chunk servers
}

type chunkhandleStruct struct {
	chunkhandle uint64
	cs1         string
	cs2         string
	cs3         string
	version     int    // version number for stale chunk
	primary     string // set which is the primary replica for this chunk
	leaseTime   time.Time
	pending     map[string]bool // replicas still being copied; not readable, never primary
}

type chunkServerMetadata struct {
	mu                sync.Mutex
	addr              string //"host:port" that clients dial
	conn              net.Conn
	chunkHandleMapCS  map[uint64]*chunkhandleStruct //maps chunkhandle to the struct
	CSchunkHandleList map[uint64]int                //maps chunkhandle to version (sent from chunkserver)
	stopHeartbeats    chan bool                     //close channel when we stop sending heartbeats
}

// create new master
func newMaster(port int) (*master, error) {
	//initialize master struct
	master := &master{}
	master.fileMap = make(map[string]*file)
	master.chunkServers = make(map[string]*chunkServerMetadata)
	master.chunkHandleMap = make(map[uint64]*chunkhandleStruct)
	master.nextChunkHandle = 0
	master.leaseDur = leaseDuration
	master.leaseMargin = leaseMargin

	//start listening
	var portstr = ":" + strconv.Itoa(port)
	ln, err := net.Listen("tcp", portstr)
	if err != nil {
		return nil, errors.New("port error?")
	}
	master.ln = ln

	go master.listen(ln)
	go master.repairLoop()
	return master, nil
}

// goroutine that listens for client and chunkServer join requests
func (m *master) listen(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			break
		}
		go m.handleconnection(conn)
	}
}

// goroutine for each client/chunkserver that connects
// returns when error or other party disconnects
// first read checks if connecting party is client or chunkserver
func (m *master) handleconnection(conn net.Conn) {
	//create reader, parse first message and decides if it's a client or chunkserver
	reader := bufio.NewReader(conn)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	payload, err := reader.ReadBytes('\n')
	if err != nil {
		if err != io.EOF {
			fmt.Println("reader error:", err)
		}
		conn.Close()
		return
	}
	var msg Message
	err3 := json.Unmarshal(payload, &msg)
	if err3 != nil {
		conn.Close()
		return
	}
	conn.SetReadDeadline(time.Time{})
	switch msg.Type {
	case ClientJoin:
		go m.handleClient(conn, reader)
	case CSJoin:
		go m.handleCS(conn, reader, msg.Port)
	default:
		conn.Close() //not chunkserver or client
		return
	}
}

func (m *master) handleCS(conn net.Conn, reader *bufio.Reader, port int) {
	//client needs host too, not just port: take host from this connection
	host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
	if err != nil {
		conn.Close()
		return
	}
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	m.mu.Lock()
	cs := &chunkServerMetadata{
		addr:              addr,
		conn:              conn,
		chunkHandleMapCS:  make(map[uint64]*chunkhandleStruct),
		CSchunkHandleList: make(map[uint64]int),
		stopHeartbeats:    make(chan bool),
	}
	m.chunkServers[addr] = cs
	m.mu.Unlock()
	go m.sendHeartbeats(conn, cs)

	for {
		conn.SetReadDeadline(time.Now().Add(heartbeatTimeout))
		payload, err := reader.ReadBytes('\n')
		if err != nil {
			// dead chunkserver handling
			dbg("chunkserver %s is DEAD (%v)", addr, err)
			m.mu.Lock()
			delete(m.chunkServers, addr)
			cs.mu.Lock()
			affected := make(map[uint64]*chunkhandleStruct, len(cs.chunkHandleMapCS))
			for handle, handlestruct := range cs.chunkHandleMapCS {
				affected[handle] = handlestruct
			}
			cs.mu.Unlock()

			// reassigning chunks
			var copies []reassignJob
			var leases []leaseJob
			for handle, handlestruct := range affected {
				if job, ok := m.reassignChunkLocked(handle, handlestruct, addr); ok {
					copies = append(copies, job)
				}
				if job, ok := m.updateLeaseLocked(handlestruct, addr); ok {
					leases = append(leases, job)
				}
			}
			m.mu.Unlock()
			close(cs.stopHeartbeats)
			conn.Close()

			// talk to new chunkservers after we unlock
			for _, j := range leases {
				for _, a := range j.csAddr {
					m.sendToCS(a, NewBroadcastLease(j.csAddr, j.handle, j.version))
				}
			}
			for _, j := range copies {
				m.sendReassign(j)
			}
			return
		}

		//not dead chunkserver, check message type
		var msg Message
		err3 := json.Unmarshal(payload, &msg)
		if err3 != nil {
			continue
		}
		if msg.Type == ReplicaReady {
			m.handleReplicaReady(addr, &msg)
			continue
		}
		if msg.Type != HB {
			continue
		}

		// receive HB from cs
		receivedlist := msg.ChunkHandleList
		versionlist := msg.VersionList
		if len(versionlist) != len(receivedlist) { //bad heartbeat
			continue
		}
		cs.mu.Lock()
		for idx := 0; idx < len(receivedlist); idx++ {
			cs.CSchunkHandleList[receivedlist[idx]] = versionlist[idx]
		}
		cs.mu.Unlock()
	}
}

// master sending heartbeats to chunkservers
func (m *master) sendHeartbeats(conn net.Conn, cs *chunkServerMetadata) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-cs.stopHeartbeats:
			return
		case <-ticker.C:
			var chunkHandleList []uint64 //list to reply to chunkserver

			m.mu.Lock()
			cs.mu.Lock()
			//get all deleted chunkHandles, reset list
			for chunkHandle := range cs.CSchunkHandleList {
				_, ok := cs.chunkHandleMapCS[chunkHandle]
				if !ok {
					chunkHandleList = append(chunkHandleList, chunkHandle)
					dbg("GC: tell %s to delete chunk %d", cs.addr, chunkHandle)
				}
			}
			clear(cs.CSchunkHandleList)
			m.mu.Unlock()

			msg := NewHB(chunkHandleList, nil, "")
			err1 := writeMsg(msg, cs.conn)
			if err1 != nil {
				cs.mu.Unlock()
				continue
			}
			cs.mu.Unlock()
		}
	}
}

// listen for client requests
func (m *master) handleClient(conn net.Conn, reader *bufio.Reader) {
	for {
		payload, err := reader.ReadBytes('\n')
		if err != nil {
			if err != io.EOF {
				fmt.Println("reader error:", err)
			}
			conn.Close()
			return
		}
		var msg Message
		err3 := json.Unmarshal(payload, &msg)
		if err3 != nil {
			conn.Close()
			return
		}

		switch msg.Type {
		case Create:
			var returnMsg *Message
			m.mu.Lock()
			_, ok := m.fileMap[msg.Name]
			if !ok {
				m.fileMap[msg.Name] = &file{
					name:            msg.Name,
					size:            0,
					chunkhandlelist: make([]*chunkhandleStruct, 0),
				}
				returnMsg = NewCreate(msg.Name, "")
			} else {
				returnMsg = NewCreate(msg.Name, FileNotFound)
			}
			m.mu.Unlock()
			writeMsg(returnMsg, conn)
		case Delete:
			var returnMsg *Message
			m.mu.Lock()
			//delete everything
			f, ok := m.fileMap[msg.Name]
			if ok {
				for _, chunkhandle := range f.chunkhandlelist {
					delete(m.chunkHandleMap, chunkhandle.chunkhandle)
					cs1, ok1 := m.chunkServers[chunkhandle.cs1]
					cs2, ok2 := m.chunkServers[chunkhandle.cs2]
					cs3, ok3 := m.chunkServers[chunkhandle.cs3]
					if ok1 {
						cs1.mu.Lock()
						delete(cs1.chunkHandleMapCS, chunkhandle.chunkhandle)
						cs1.mu.Unlock()
					}
					if ok2 {
						cs2.mu.Lock()
						delete(cs2.chunkHandleMapCS, chunkhandle.chunkhandle)
						cs2.mu.Unlock()
					}
					if ok3 {
						cs3.mu.Lock()
						delete(cs3.chunkHandleMapCS, chunkhandle.chunkhandle)
						cs3.mu.Unlock()
					}
				}
			}
			delete(m.fileMap, msg.Name)
			m.mu.Unlock()

			//write return msg
			if ok {
				returnMsg = NewDelete(msg.Name, "")
			} else {
				returnMsg = NewDelete(msg.Name, FileNotFound)
			}
			writeMsg(returnMsg, conn)
		case Open:
			var returnMsg *Message
			m.mu.Lock()
			_, ok := m.fileMap[msg.Name]
			m.mu.Unlock()
			if ok {
				returnMsg = NewOpen(msg.Name, "")
			} else {
				returnMsg = NewOpen(msg.Name, FileNotFound)
			}
			writeMsg(returnMsg, conn)
		case ReadRequestM:
			fileName := msg.Name
			chunkIdx := msg.ChunkIndex
			m.mu.Lock()

			//check if file is in filemap/valid chunk index
			file, ok := m.fileMap[fileName]
			if !ok {
				m.mu.Unlock()
				writeMsg(NewReadReplyM(0, nil, FileNotFound), conn)
				continue
			}
			if chunkIdx < 0 || chunkIdx >= len(file.chunkhandlelist) {
				m.mu.Unlock()
				writeMsg(NewReadReplyM(0, nil, IndexOutOfRange), conn)
				continue
			}

			chunkhandle := file.chunkhandlelist[chunkIdx].chunkhandle
			cs1 := file.chunkhandlelist[chunkIdx].cs1
			cs2 := file.chunkhandlelist[chunkIdx].cs2
			cs3 := file.chunkhandlelist[chunkIdx].cs3

			var locations []string
			for _, addr := range []string{cs1, cs2, cs3} {
				_, notEmpty := m.chunkServers[addr]
				if notEmpty && !file.chunkhandlelist[chunkIdx].pending[addr] {
					locations = append(locations, addr)
				}
			}
			m.mu.Unlock()

			replyMsg := NewReadReplyM(chunkhandle, locations, "")
			err5 := writeMsg(replyMsg, conn)
			if err5 != nil {
				conn.Close()
				return
			}
		case RARequestM:
			filename := msg.Name

			m.mu.Lock()
			// ensure file exist
			f, ok := m.fileMap[filename]
			if !ok {
				m.mu.Unlock()
				writeMsg(&Message{Type: RAReplyM, Err: FileNotFound}, conn)
				continue
			}

			var newChunks []string
			lastFull := msg.ChunkFull && len(f.chunkhandlelist) > 0 && f.chunkhandlelist[len(f.chunkhandlelist)-1].chunkhandle == msg.ChunkHandle
			if len(f.chunkhandlelist) == 0 || lastFull {
				_, addrs, err := m.allocateChunkLocked(f)
				if err != nil {
					m.mu.Unlock()
					writeMsg(&Message{Type: RAReplyM, Err: err.Error()}, conn)
					continue
				}
				newChunks = addrs
			}

			lastChunk := len(m.fileMap[filename].chunkhandlelist)
			lastChunkMetaData := f.chunkhandlelist[lastChunk-1]
			chunkHandle := lastChunkMetaData.chunkhandle

			// keep track of stil alive replica
			var alive []string
			for _, a := range []string{lastChunkMetaData.cs1, lastChunkMetaData.cs2, lastChunkMetaData.cs3} {
				if _, ok := m.chunkServers[a]; ok {
					alive = append(alive, a)
				}
			}

			// granting new lease
			grantNew := false
			if lastChunkMetaData.primary == "" || time.Now().After(lastChunkMetaData.leaseTime) {
				var complete []string // replicas that really hold the data
				for _, a := range alive {
					if !lastChunkMetaData.pending[a] {
						complete = append(complete, a)
					}
				}
				if len(complete) == 0 {
					m.mu.Unlock()
					writeMsg(&Message{Type: RAReplyM, Err: "no live replica"}, conn)
					continue
				}
				newPrimary := complete[0]
				for _, a := range complete {
					if a == lastChunkMetaData.primary {
						newPrimary = a
					}
				}
				lastChunkMetaData.version++
				lastChunkMetaData.primary = newPrimary
				lastChunkMetaData.leaseTime = time.Now().Add(m.leaseDur + m.leaseMargin)
				grantNew = true
				dbg("grant lease: chunk %d v%d primary=%s", chunkHandle, lastChunkMetaData.version, newPrimary)
			}

			// CSAddr：idx0=primary idx1 2 = secondary
			primary := lastChunkMetaData.primary
			version := lastChunkMetaData.version
			CSAddr := []string{primary}
			for _, a := range alive {
				if a != primary {
					CSAddr = append(CSAddr, a)
				}
			}
			m.mu.Unlock()

			for _, a := range newChunks {
				m.sendToCS(a, NewCreateChunk(chunkHandle))
			}
			if grantNew {
				for _, a := range CSAddr {
					m.sendToCS(a, NewBroadcastLease(CSAddr, chunkHandle, version))
				}
			}

			replyMsg := NewRAReplyM(CSAddr, chunkHandle)
			err6 := writeMsg(replyMsg, conn)
			if err6 != nil {
				conn.Close()
				return
			}

		default:
			writeMsg(&Message{Type: msg.Type, Err: "unknown request"}, conn)
		}
	}
}

// sendToCS sends one message to the chunkserver at addr over its registration
// connection. Do NOT call while holding m.mu.
func (m *master) sendToCS(addr string, msg *Message) error {
	m.mu.Lock()
	cs, ok := m.chunkServers[addr]
	m.mu.Unlock()
	if !ok {
		return errors.New("chunkserver not registered: " + addr)
	}

	cs.mu.Lock()
	err := writeMsg(msg, cs.conn)
	cs.mu.Unlock()
	return err
}

// allocateChunkLocked creates a new chunk for f, placed on up to 3 live
// chunkservers, and appends it to f.chunkhandlelist.
// Caller must hold m.mu. It returns the new handle and the addrs that must be
// sent CreateChunk (after the caller releases m.mu).
func (m *master) allocateChunkLocked(f *file) (uint64, []string, error) {
	var addrs []string
	for addr := range m.chunkServers {
		addrs = append(addrs, addr)
		if len(addrs) == 3 {
			break
		}
	}
	if len(addrs) == 0 {
		return 0, nil, errors.New("no chunkservers available")
	}

	// allocate a new chunkhandle
	handle := m.nextChunkHandle
	m.nextChunkHandle++

	slots := make([]string, 3)
	copy(slots, addrs)

	//add to file metadata
	newChunkHandleStruct := &chunkhandleStruct{
		chunkhandle: handle,
		cs1:         slots[0],
		cs2:         slots[1],
		cs3:         slots[2],
	}
	f.chunkhandlelist = append(f.chunkhandlelist, newChunkHandleStruct)

	//add to chunkserver metadata
	for _, addr := range addrs {
		csmetadata := m.chunkServers[addr]
		csmetadata.mu.Lock()
		csmetadata.chunkHandleMapCS[handle] = newChunkHandleStruct
		csmetadata.mu.Unlock()
	}

	m.chunkHandleMap[handle] = newChunkHandleStruct
	return handle, addrs, nil
}

type reassignJob struct {
	handle  uint64
	newAddr string // assign copy to this cs
	from    string // copy from this cs
}

type leaseJob struct {
	handle  uint64
	csAddr  []string
	version int
}

func (m *master) reassignChunkLocked(handle uint64, hs *chunkhandleStruct, dead string) (reassignJob, bool) {
	var slot *string
	switch dead {
	case hs.cs1:
		slot = &hs.cs1
	case hs.cs2:
		slot = &hs.cs2
	case hs.cs3:
		slot = &hs.cs3
	default:
		return reassignJob{}, false
	}
	delete(hs.pending, dead)

	if time.Now().Before(hs.leaseTime) {
		if dead != "" {
			dbg("chunk %d lost replica %q, lease still valid: defer copy", handle, dead)
		}
		*slot = ""
		return reassignJob{}, false
	}

	// copy from an alive chunkserver
	from := ""
	for _, a := range []string{hs.cs1, hs.cs2, hs.cs3} {
		if _, ok := m.chunkServers[a]; ok && a != dead && !hs.pending[a] {
			from = a
			break
		}
	}
	// copy to a cs that does not have the chunk
	newAddr := ""
	for a := range m.chunkServers {
		if a != hs.cs1 && a != hs.cs2 && a != hs.cs3 {
			newAddr = a
			break
		}
	}
	if from == "" || newAddr == "" {
		*slot = ""
		return reassignJob{}, false
	}

	md := m.chunkServers[newAddr]
	md.mu.Lock()
	md.chunkHandleMapCS[handle] = hs
	md.mu.Unlock()
	if hs.pending == nil {
		hs.pending = make(map[string]bool)
	}
	hs.pending[newAddr] = true
	*slot = newAddr
	dbg("re-replicate chunk %d: %s -> %s (pending)", handle, from, newAddr)
	return reassignJob{handle: handle, newAddr: newAddr, from: from}, true
}

func (m *master) updateLeaseLocked(hs *chunkhandleStruct, dead string) (leaseJob, bool) {
	if hs.primary == "" || hs.primary == dead || time.Now().After(hs.leaseTime) {
		return leaseJob{}, false
	}
	if _, ok := m.chunkServers[hs.primary]; !ok {
		return leaseJob{}, false
	}
	hs.leaseTime = time.Now().Add(m.leaseDur + m.leaseMargin)
	csAddr := []string{hs.primary}
	for _, a := range []string{hs.cs1, hs.cs2, hs.cs3} {
		if _, ok := m.chunkServers[a]; ok && a != hs.primary {
			csAddr = append(csAddr, a)
		}
	}
	return leaseJob{handle: hs.chunkhandle, csAddr: csAddr, version: hs.version}, true
}

// handleReplicaReady is called when a chunkserver reports the result of a
// ReassignChunk. Success promotes the pending replica to a real one. Failure
// drops it and tries another source/target.
func (m *master) handleReplicaReady(addr string, msg *Message) {
	m.mu.Lock()
	hs, ok := m.chunkHandleMap[msg.ChunkHandle]
	if !ok || !hs.pending[addr] {
		m.mu.Unlock()
		return
	}
	delete(hs.pending, addr)
	if msg.Err == "" {
		dbg("replica of chunk %d on %s is READY", msg.ChunkHandle, addr)
	}
	var job reassignJob
	retry := false
	if msg.Err != "" {
		if md, ok := m.chunkServers[addr]; ok {
			md.mu.Lock()
			delete(md.chunkHandleMapCS, msg.ChunkHandle)
			md.mu.Unlock()
		}
		job, retry = m.reassignChunkLocked(msg.ChunkHandle, hs, addr)
	}
	m.mu.Unlock()
	if retry {
		m.sendReassign(job)
	}
}

// repairLoop tops up chunks that have an empty replica slot.
func (m *master) repairLoop() {
	for range time.Tick(5 * heartbeatInterval) {
		var jobs []reassignJob
		m.mu.Lock()
		for h, hs := range m.chunkHandleMap {
			if hs.cs1 == "" || hs.cs2 == "" || hs.cs3 == "" {
				if job, ok := m.reassignChunkLocked(h, hs, ""); ok {
					jobs = append(jobs, job)
				}
			}
		}
		m.mu.Unlock()
		for _, j := range jobs {
			m.sendReassign(j)
		}
	}
}

// sendReassign sends a copy order. If it can't be delivered, undo the pending
// replica so the repair loop retries instead of waiting forever.
func (m *master) sendReassign(j reassignJob) {
	if m.sendToCS(j.newAddr, NewReassignChunk(j.from, j.handle)) == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	hs, ok := m.chunkHandleMap[j.handle]
	if !ok || !hs.pending[j.newAddr] {
		return
	}
	delete(hs.pending, j.newAddr)
	switch j.newAddr {
	case hs.cs1:
		hs.cs1 = ""
	case hs.cs2:
		hs.cs2 = ""
	case hs.cs3:
		hs.cs3 = ""
	}
	if md, ok := m.chunkServers[j.newAddr]; ok {
		md.mu.Lock()
		delete(md.chunkHandleMapCS, j.handle)
		md.mu.Unlock()
	}
}

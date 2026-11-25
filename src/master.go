package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	// "strings"
	"sync"
	"time"
	//"fmt"
	"encoding/json"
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
	chunkHandleMap 	map[uint64]*chunkhandleStruct
	nextChunkHandle uint64 // used for distributing chunks to chunkservers

	leaseDur time.Duration
	leaseMargin time.Duration
}

type file struct {
	name            string
	size            uint64 // update whenever we append sth to the file
	chunkhandlelist []*chunkhandleStruct // map from each chunk identifier to 3 chunk servers
}

type chunkhandleStruct struct {
	chunkhandle uint64
	cs1         string
	cs2         string
	cs3         string
	version int // version number for stale chunk
	primary string // set which is the primary replica for this chunk
	leaseTime time.Time // change the type later
}

type chunkServerMetadata struct {
	mu sync.Mutex
	addr string //"host:port" that clients dial
	conn net.Conn
	chunkHandleMapCS map[uint64]*chunkhandleStruct //maps chunkhandle to the struct
	CSchunkHandleList map[uint64]int //maps chunkhandle to version (sent from chunkserver)
	stopHeartbeats chan bool	//close channel when we stop sending heartbeats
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
	case ClientJoin:
		go m.handleClient(conn, reader)
	case CSJoin:
		go m.handleCS(conn, reader, msg.Port)
	default:
		conn.Close() //not chunkserver or client (improper req msg?)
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
		addr: addr, 
		conn: conn,
		chunkHandleMapCS: make(map[uint64]*chunkhandleStruct),
		CSchunkHandleList: make(map[uint64]int),
		stopHeartbeats: make(chan bool),
	}
	m.chunkServers[addr] = cs
	m.mu.Unlock()
	go m.sendHeartbeats(conn, cs)

	for {
		conn.SetReadDeadline(time.Now().Add(heartbeatTimeout))
		payload, err := reader.ReadBytes('\n')
		if err != nil {
			// //timeout or connection closed: treat this chunkserver as crashed
			// m.mu.Lock()
			// delete(m.chunkServers, addr)
			// m.mu.Unlock()
			// close(cs.stopHeartbeats)
			// cs.mu.Lock()
			// handles := make(map[uint64]*chunkhandleStruct, len(cs.chunkHandleMapCS))
			// for h, hs := range cs.chunkHandleMapCS {
			// 	handles[h] = hs
			// }
			// cs.mu.Unlock()
			// for handle, handlestruct := range handles {
			// 	m.reassignChunk(handle, handlestruct, cs.addr)
			// }
			// conn.Close()
			// return
			m.mu.Lock()
			delete(m.chunkServers, addr)
			cs.mu.Lock()
			affected := make(map[uint64]*chunkhandleStruct, len(cs.chunkHandleMapCS))
			for handle, handlestruct := range cs.chunkHandleMapCS {
				affected[handle] = handlestruct
			}
			cs.mu.Unlock()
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

			// talk to cs after we unlock
			for _, j := range leases {
				for _, a := range j.csAddr {
					m.sendToCS(a, NewBroadcastLease(j.csAddr, j.handle, j.version))
				}
			}
			for _, j := range copies {
				m.sendToCS(j.newAddr, NewReassignChunk(j.from, j.handle))
			}
			return
		}
		var msg Message
		err3 := json.Unmarshal(payload, &msg)
		if err3 != nil || msg.Type != HB{
			continue
		}

		// receive HB from cs
		receivedlist := msg.ChunkHandleList
		versionlist := msg.VersionList
		if len(versionlist) != len(receivedlist){ //bad heartbeat
			continue
		}
		cs.mu.Lock()
		for idx := 0; idx < len(receivedlist); idx++ {
			cs.CSchunkHandleList[receivedlist[idx]] = versionlist[idx]
		}
		cs.mu.Unlock()
	}
}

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
			for chunkHandle := range cs.CSchunkHandleList{
				_, ok := cs.chunkHandleMapCS[chunkHandle]
				if !ok {
					chunkHandleList = append(chunkHandleList, chunkHandle)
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

//listen for client requests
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
			if ok{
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
				//what does client need?
				returnMsg = NewOpen(msg.Name, "")
			} else {
				returnMsg = NewOpen(msg.Name, FileNotFound)
			}
			writeMsg(returnMsg, conn)
		case ReadRequestM:
			// i am going to use the write Msg in message.go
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
				if notEmpty {
					locations = append(locations, addr)
				}
			}
			m.mu.Unlock()

			replyMsg := NewReadReplyM(chunkhandle, locations, "")
			err5 := writeMsg(replyMsg, conn)
			if err5 != nil {
				conn.Close()
				return // need error handling here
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
				if len(alive) == 0 {
					m.mu.Unlock()
					writeMsg(&Message{Type: RAReplyM, Err: "no live replica"}, conn)
					continue
				}
				newPrimary := alive[0]
				for _, a := range alive {
					if a == lastChunkMetaData.primary {
						newPrimary = a
					}
				}
				lastChunkMetaData.version++
				lastChunkMetaData.primary = newPrimary
				lastChunkMetaData.leaseTime = time.Now().Add(m.leaseDur + m.leaseMargin)
				grantNew = true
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
				return // need error handling here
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
	if len(addrs) == 0 { //check that it's 3? not just 0??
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
		// placeholder for lease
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

// func (m *master) reassignChunk(handle uint64, handlestruct *chunkhandleStruct, addr string) {
// 	replaced := &handlestruct.cs1 
// 	rqFrom := handlestruct.cs2
// 	//sorry
// 	if *replaced != addr {
// 		replaced = &handlestruct.cs2
// 		rqFrom = handlestruct.cs1
// 		if *replaced != addr {
// 			replaced = &handlestruct.cs3
// 			if *replaced != addr {
// 				return
// 			}
// 		}
// 	}

// 	m.mu.Lock()
// 	var newaddr string
// 	for addr := range m.chunkServers {
// 		if addr != handlestruct.cs1 && addr != handlestruct.cs2 && addr != handlestruct.cs3 {
// 			newaddr = addr
// 			break
// 		}
// 	}
// 	var csmetadata *chunkServerMetadata
// 	if newaddr != "" {
// 		csmetadata = m.chunkServers[newaddr]
// 	}
// 	m.mu.Unlock()
// 	if csmetadata == nil { //idk no available chunk servers
// 		return
// 	}

// 	csmetadata.mu.Lock()
// 	csmetadata.chunkHandleMapCS[handle] = handlestruct
// 	csmetadata.mu.Unlock()
// 	*replaced = newaddr
// 	msg := NewReassignChunk(rqFrom, handle)
// 	err := m.sendToCS(newaddr, msg)
// 	if err != nil {
// 		return
// 	}
// 	return
// }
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

	if time.Now().Before(hs.leaseTime) {
		*slot = ""
		return reassignJob{}, false
	}

	// copy from an alive chunkserver
	from := ""
	for _, a := range []string{hs.cs1, hs.cs2, hs.cs3} {
		if _, ok := m.chunkServers[a]; ok && a != dead {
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
	*slot = newAddr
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
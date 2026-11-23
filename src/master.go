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
	nextChunkHandle uint64 // used for distributing chunks to chunkservers
}

type file struct {
	name            string
	size            uint64 // update whenever we append sth to the file
	chunkhandlelist []chunkhandleStruct // map from each chunk identifier to 3 chunk servers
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
	// port int
	addr string //"host:port" that clients dial
	chunkHandleListCS []uint64 // keep track of all existing chunkhandles in this cs (for HB)
	conn net.Conn
	mu sync.Mutex
}

// create new master
func newMaster(port int) (*master, error) {
	//initialize master struct
	master := &master{}
	master.fileMap = make(map[string]*file)
	master.chunkServers = make(map[string]*chunkServerMetadata)
	master.nextChunkHandle = 0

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
// if client: wait for requests and respond
// if chunkserver: store the metadata needed for it? idk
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
	m.chunkServers[addr] = &chunkServerMetadata{addr: addr, conn: conn}
	m.mu.Unlock()

	for {
		conn.SetReadDeadline(time.Now().Add(heartbeatTimeout))
		payload, err := reader.ReadBytes('\n')
		if err != nil {
			//timeout or connection closed: treat this chunkserver as crashed
			m.mu.Lock()
			delete(m.chunkServers, addr)
			m.mu.Unlock()
			conn.Close()
			return
		}
		var msg Message
		err3 := json.Unmarshal(payload, &msg)
		if err3 != nil {
			continue
		}
		// receive HB from cs
		// empty because we don't have record append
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
					chunkhandlelist: make([]chunkhandleStruct, 0),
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
			_, ok := m.fileMap[msg.Name]
			delete(m.fileMap, msg.Name)
			m.mu.Unlock()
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
			lastChunkMetaData := &f.chunkhandlelist[lastChunk-1]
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
				lastChunkMetaData.leaseTime = time.Now().Add(leaseDuration + leaseMargin)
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
	if len(addrs) == 0 {
		return 0, nil, errors.New("no chunkservers available")
	}

	// allocate a new chunkhandle
	handle := m.nextChunkHandle
	m.nextChunkHandle++

	slots := make([]string, 3)
	copy(slots, addrs)
	f.chunkhandlelist = append(f.chunkhandlelist, chunkhandleStruct{
		chunkhandle: handle,
		cs1:         slots[0],
		cs2:         slots[1],
		cs3:         slots[2],
		// placeholder for lease
	})

	return handle, addrs, nil
}
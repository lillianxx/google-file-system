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
	chunkSize = 10000
	// leaseTimeoutMillis = 60000
)

type chunkServer struct {
	mu   sync.Mutex
	port int
	conn net.Conn
	ln   net.Listener  // listen for client connection
	done chan struct{} // exit goroutine

	offsetMap map[uint64]int // mapping chunkhandle to diskoffset
	disk      []chunk        // slice of chunk
}

type chunk struct {
	content [chunkSize]byte // each chunk contains an fixed size of bytes
	size    int             // keep track of the size of the chunk, how many byte did it write
	version int				//
	// primary int				//what does this do???????????????????????????????????????????????????????????????????????????????????
	// isPrimary bool
	leaseExpireTime time.Time
	secondaries []string	//addrs of secondaries
}

func newChunkServer(hostport string, port int) (*chunkServer, error) {
	cs := &chunkServer{
		done:      make(chan struct{}),
		offsetMap: make(map[uint64]int),
		disk:      make([]chunk, 0),
	}

	// open up listener
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return nil, errors.New("listen error?")
	}

	_, portstr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ = strconv.Atoi(portstr)

	//connect to master
	addr, err := net.ResolveTCPAddr("tcp", hostport)
	if err != nil {
		ln.Close()
		return nil, errors.New("addr error?")
	}
	conn, err := net.DialTCP("tcp", nil, addr)
	if err != nil {
		ln.Close()
		return nil, errors.New("dial error?")
	}

	//it needs its own tcp connection too for talking with clients
	// - sends it to master, master sends this chunkserver's port to client
	// - use the second input (port) for it
	msg := NewCSJoin(port)
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return nil, err4
	}
	msgByte = append(msgByte, '\n')
	_, err5 := conn.Write(msgByte)
	if err5 != nil {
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

func (cs *chunkServer) listenMaster(){
	reader := bufio.NewReader(cs.conn)
	
	for {
		msg, err1 := readMsg(reader)
		if err1 != nil{
			return
		}

		msgType := msg.Type
		switch msgType{
		case HB:
			toDelete := msg.ChunkHandleList
			cs.mu.Lock()
			for _, handle := range toDelete{
				delete(cs.offsetMap, handle)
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
				size: 0,
			}
			cs.disk = append(cs.disk, newChunk)
			cs.mu.Unlock()
		case BroadcastLease:
			cs.mu.Lock()
			addrlist := msg.CSAddr
			chunkoffset, ok := cs.offsetMap[msg.ChunkHandle]
			if !ok {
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
			// if (port == cs.port){
			// 	chunk.isPrimary = true
			// 	chunk.secondaries = addrlist[1:]
			// 	go cs.leaseTimeout(*chunk)
			// } else{
			// 	chunk.isPrimary = false
			// }

			if (port == cs.port){
				chunk.leaseExpireTime = time.Now().Add(leaseDuration)
				chunk.secondaries = addrlist[1:]
			} else{
				chunk.leaseExpireTime = time.Time{}   // 不是 primary（如果以前是，现在也不是了）
			}

			chunk.version = msg.VersionNum
			cs.mu.Unlock()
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
			// msg := NewHB(nil, "") //change to chunkhandlelist it's not nil also the returns may be wrong also need to listen for master heartbeats somewhere
			// msgByte, err4 := json.Marshal(msg)
			// if err4 != nil {
			// 	return
			// }
			// msgByte = append(msgByte, '\n')
			// _, err5 := cs.conn.Write(msgByte)
			// if err5 != nil {
			// 	return
			// }
			// make the chunk handle list out of the struct
			var chunkHandleList []uint64

			cs.mu.Lock()
			for chunkHandle := range cs.offsetMap{
				chunkHandleList = append(chunkHandleList, chunkHandle)
			}
			cs.mu.Unlock()

			msg := NewHB(chunkHandleList, "")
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

//not always client, could be a primary chunk server
func (cs *chunkServer) handleClient(conn net.Conn) {
	reader := bufio.NewReader(conn)
	msg, err1 := readMsg(reader)
	if err1 != nil {
		conn.Close()
		return
	}
	switch msg.Type{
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
		cs.mu.Lock()
		chunkhandle := msg.ChunkHandle
		chunkoffset, ok := cs.offsetMap[chunkhandle]
		if !ok {
			cs.mu.Unlock()
			writeMsg(NewRAAck("chunk not found"), conn)
			conn.Close()
			return
		}
		chunk := &cs.disk[chunkoffset]
		if time.Now().After(chunk.leaseExpireTime) {
			//send err msg
			cs.mu.Unlock()
			writeMsg(NewRAAck("not primary"), conn)
			conn.Close()
			return
		}
		// n := len(msg.Data)
		// if (n + chunk.size > chunkSize){
		// 	//write padding
		// 	msg := NewRAMulticast(true, nil, msg.ChunkHandle)
		// 	go cs.writeMulticastMsg(msg, chunk.secondaries[0])
		// 	go cs.writeMulticastMsg(msg, chunk.secondaries[1])
			
		// 	msg1 := NewRAAck("recordappend error too long")
		// 	err6 := writeMsg(msg1, conn)
		// 	if err6 != nil {
		// 		//should it keep retrying
		// 	}
		// } else {
		// 	//write the data, request lease extension?
		// 	msg := NewRAMulticast(false, msg.Data, msg.ChunkHandle)
		// 	go cs.writeMulticastMsg(msg, chunk.secondaries[0])
		// 	go cs.writeMulticastMsg(msg, chunk.secondaries[1])

		// 	msg1 := NewRAAck("")
		// 	err6 := writeMsg(msg1, conn)
		// 	if err6 != nil {
		// 		//should it keep retrying
		// 	}
		// }
		// cs.mu.Unlock()

		n := len(msg.Data)
		if n > chunkSize {
			cs.mu.Unlock()
			writeMsg(NewRAAck("RecordTooLarge"), conn)
			conn.Close()
			return
		}
		secondaries := append([]string(nil), chunk.secondaries...)
		handle := msg.ChunkHandle

		var fwd *Message // communication between chunkservers
		var reply string
		if n+chunk.size > chunkSize {
			// if too large, pad and let client write to the next chunkhandle
			chunk.size = chunkSize
			fwd = NewRAMulticast(true, nil, handle)
			reply = ChunkFull
		} else {
			offset := chunk.size
			copy(chunk.content[offset:], msg.Data)
			chunk.size += n
			fwd = NewRAMulticast(false, msg.Data, handle)
			fwd.Offset = offset
			reply = ""
		}
		cs.mu.Unlock()

		for _, addr := range secondaries {
			err := cs.writeMulticastMsg(fwd, addr)
			if err != nil && reply == "" {
				reply = "secondary failed"
			}
		}
		writeMsg(NewRAAck(reply), conn)
		conn.Close()

	case RAMulticast:
		cs.mu.Lock()
		chunkhandle := msg.ChunkHandle
		chunkoffset, ok := cs.offsetMap[chunkhandle]
		if !ok {
			cs.mu.Unlock()
			writeMsg(NewRAAck("chunk not found"), conn)
			conn.Close()
			return
		}
		chunk := &cs.disk[chunkoffset]
		// if msg.Pad {
		// 	//how do we write padding????????
		// 	msg := NewRAAck("")
		// 	err5 := writeMsg(msg, conn)
		// 	if err5 != nil {
		// 		//idk
		// 	}
		// } else{
		// 	copy(chunk.content[chunk.size:], msg.Data)
		// 	chunk.size = chunk.size + len(msg.Data)
		// 	msg := NewRAAck("")
		// 	err5 := writeMsg(msg, conn)
		// 	if err5 != nil {
		// 		//should it keep retrying or like no lowkey this hella faulty
		// 	}
		// }
		// cs.mu.Unlock()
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
		writeMsg(NewRAAck(""), conn)
		conn.Close()
	}
}

// func (cs *chunkServer) leaseTimeout(chunk chunk){
// 	_ = time.After(time.Duration(leaseTimeoutMillis) * time.Millisecond)
// 	cs.mu.Lock()
// 	chunk.isPrimary = false
// 	cs.mu.Unlock()
// }

//should this be an infinite for loop? to keep trying to write the multicast message also the error msg isn't used at all oops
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

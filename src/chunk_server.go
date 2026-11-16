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
)

type chunkServer struct {
	mu   sync.Mutex
	conn net.Conn
	ln   net.Listener  // listen for client connection
	done chan struct{} // exit goroutine

	offsetMap map[uint64]int // mapping chunkhandle to diskoffset
	disk      []chunk        // slice of chunk
}

type chunk struct {
	content [chunkSize]byte // each chunk contains an fixed size of bytes
	size    int             // keep track of the size of the chunk, how many byte did it write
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
	go cs.heartbeat()
	go cs.listen()
	return cs, nil
}

func (cs *chunkServer) heartbeat() {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-cs.done:
			return
		case <-ticker.C:
			msg := NewHB(nil, "") //change to chunkhandlelist it's not nil also the returns may be wrong also need to listen for master heartbeats somewhere
			msgByte, err4 := json.Marshal(msg)
			if err4 != nil {
				return
			}
			msgByte = append(msgByte, '\n')
			_, err5 := cs.conn.Write(msgByte)
			if err5 != nil {
				return
			}
		}
	}
}

func (cs *chunkServer) listen() {
	for {
		conn, err := cs.ln.Accept()
		if err != nil {
			return
		}
		go cs.handleClient(conn)
	}
}

func (cs *chunkServer) handleClient(conn net.Conn) {
	reader := bufio.NewReader(conn)
	msg, err1 := readMsg(reader)
	if err1 != nil {
		conn.Close()
		return
	}

	chunkHandle := msg.ChunkHandle
	chunkOffset := msg.Offset
	readlen := msg.Length
	// need to get chunk using chunkhandle somehow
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
}

// To kill chunkserver?
func (cs *chunkServer) stop() {
	close(cs.done)
	cs.ln.Close()
	cs.conn.Close()
}

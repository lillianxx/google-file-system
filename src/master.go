package main

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
	"io"
	//"fmt"
)

const (
	heartbeatInterval = 100 * time.Millisecond
	heartbeatTimeout  = 5 * heartbeatInterval 
	// assume chunk server crash if no heartbeat for this long
)

type master struct {
	mu sync.Mutex
	ln      net.Listener
	fileMap map[string]*file //map[file name/path] --> file info
	chunkServers map[string]*chunkServerMetadata //map["host:port"] --> chunkserver info
}

type file struct {
}
type chunkServerMetadata struct {
	// port int
	addr string //"host:port" that clients dial
}

// create new master
func newMaster(port int) (*master, error) {
	//initialize master struct
	master := &master{}
	master.fileMap = make(map[string]*file)
	master.chunkServers = make(map[string]*chunkServerMetadata)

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
	msgBytes, err := reader.ReadBytes('\n')
	if err != nil {
		if err != io.EOF {
			fmt.Println("reader error:", err)
		}
		// fmt.Print("reader error?")
		conn.Close()
		return
	}
	var msg = string(msgBytes)
	msg = strings.Trim(msg, "\n")
	splitmsg := strings.Split(msg, " ")

	switch splitmsg[0] {
	case "client":
		//listen for client requests
		for {
			msgBytes, err := reader.ReadBytes('\n')
			if err != nil {
				if err != io.EOF {
					fmt.Println("reader error:", err)
				}
				// fmt.Print("reader error?")
				conn.Close()
				return
			}

			//parse client message
			var msg = string(msgBytes)
			msg = strings.Trim(msg, "\n")
			splitmsg := strings.Split(msg, " ")

			if len(splitmsg) < 2{
				conn.Write([]byte("error\n"))
				continue
			}

			switch splitmsg[0] {
			case "Create":
				// _, ok := m.fileMap[splitmsg[1]]
				// if ok {
				// 	conn.Write([]byte("error\n"))
				// } else {
				// 	f := &file{}
				// 	m.fileMap[splitmsg[1]] = f
				// 	conn.Write([]byte("ok\n"))
				// }
				m.mu.Lock()
				_, ok := m.fileMap[splitmsg[1]]
				if !ok {
					m.fileMap[splitmsg[1]] = &file{}
				}
				m.mu.Unlock()
				if ok {
					conn.Write([]byte("error\n"))
				} else {
					conn.Write([]byte("ok\n"))
				}
			case "Delete":
				m.mu.Lock()
				_, ok := m.fileMap[splitmsg[1]]
				delete(m.fileMap, splitmsg[1])
				m.mu.Unlock()
				if ok {
					//delete stored metadata
					conn.Write([]byte("ok\n"))
				} else {
					conn.Write([]byte("error\n"))
				}
			case "Open":
				m.mu.Lock()
				_, ok := m.fileMap[splitmsg[1]]
				m.mu.Unlock()
				if ok {
					//what does client need?
					conn.Write([]byte("ok\n"))
				} else {
					conn.Write([]byte("error\n"))
				}
			case "Read":
				a := 1 //placeholder
				a++
			case "RecordAppend":
				a := 1 //placeholder
				a++
			default: 
				conn.Write([]byte("error\n"))
			}
		}
	case "chunkServer":
		// //initialize stuff for this chunkserver
		// chunkServer := &chunkServerMetadata{}
		// port, err := strconv.Atoi(splitmsg[1])
		// if err != nil {
		// 	fmt.Print("read port error?")
		// 	conn.Close()
		// 	return
		// }
		// chunkServer.port = port

		// //listen for whatever this chunkserver sends
		// for {
		// 	msgBytes, err := reader.ReadBytes('\n')
		// 	if err != nil {
		// 		//do stuff to delete this chunkserver's metadata

		// 		fmt.Print("reader error?")
		// 		conn.Close()
		// 		return
		// 	}

		// 	//parse chunkserver message
		// 	var msg = string(msgBytes)
		// 	msg = strings.Trim(msg, "\n")

		// }
		
		if len(splitmsg) < 2 {
			conn.Close()
			return
		}
		//client needs host too, not just port: take host from this connection
		host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
		if err != nil {
			conn.Close()
			return
		}
		addr := net.JoinHostPort(host, splitmsg[1])
		m.mu.Lock()
		m.chunkServers[addr] = &chunkServerMetadata{addr: addr}
		m.mu.Unlock()

		for {
			conn.SetReadDeadline(time.Now().Add(heartbeatTimeout))
			msgBytes, err := reader.ReadBytes('\n')
			if err != nil {
				//timeout or connection closed: treat this chunkserver as crashed
				m.mu.Lock()
				delete(m.chunkServers, addr)
				m.mu.Unlock()
				conn.Close()
				return
			}
			msg := strings.Trim(string(msgBytes), "\n")
			_ = msg //only "heartbeat" for now
		}
	default:
		conn.Close() //not chunkserver or client (improper req msg?)
		return
	}
}

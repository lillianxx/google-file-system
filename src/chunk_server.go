package main

import (
	"errors"
	"fmt"
	"net"
)

type chunkServer struct {
	conn net.Conn
}

func newChunkServer(hostport string, port int) error {
	cs := &chunkServer{}

	//connect to master
	addr, err := net.ResolveTCPAddr("tcp", hostport)
	if err != nil {
		return errors.New("addr error?")
	}
	conn, err := net.DialTCP("tcp", nil, addr)
	if err != nil {
		return errors.New("dial error?")
	}

	//it needs its own tcp connection too for talking with clients
	// - sends it to master, master sends this chunkserver's port to client
	// - use the second input (port) for it
	s := fmt.Sprintf("chunkServer %d\n", port)
	_, err = conn.Write([]byte(s))
	if err != nil {
		return errors.New("error")
	}

	cs.conn = conn
	return nil
}

// To kill chunkserver?
func stopChunkServer() error {
	return errors.New("not yet implemented")
}

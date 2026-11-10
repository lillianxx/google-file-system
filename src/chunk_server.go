package main

import (
	"errors"
	"net"
)

type chunkServer struct {
	conn net.Conn
}

func newChunkServer(hostport string, port int) (error) {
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
	cs.conn = conn

	//it needs it's own tcp connection too for talking with clients 
	// - needs to send it to master at some point, master sends this chunkserver's port to client
	// - use the second input (port) for it 
	// - idk figure out later

	return nil
}

//To kill chunkserver?
func stopChunkServer() (error) {
	return errors.New("not yet implemented")
}
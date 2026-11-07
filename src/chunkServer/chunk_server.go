package main

import (
	"errors"
	"net"
)

type chunkServer struct {

}

func newChunkServer(hostport string, initialSeqNum int) (*net.TCPAddr, error) {
	//initialize chunkserver struct
	//go routine to listen for client and master requests
	//return
	return nil, errors.New("not yet implemented")
}

//To kill chunkserver?
func stopChunkServer(hostport string, initialSeqNum int) (error) {
	return errors.New("not yet implemented")
}
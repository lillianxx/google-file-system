package main

import (
	"errors"
	"net"
)

type master struct{

}

func newMaster(hostport string, initialSeqNum int) (*net.TCPAddr, error) {
	//initialize master struct
	//go routine to listen for client and chunkServer requests
	//return
	return nil, errors.New("not yet implemented")
}



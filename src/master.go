package main

import (
	"errors"
	"net"
	"strconv"
	"bufio"
	"strings"
	//"fmt"
)

type master struct{
	ln net.Listener
}

type chunkServerMetadata struct{

}

// create new master
func newMaster(port int) (error) {
	//initialize master struct
	master := &master{}

	//start listening
	var portstr = ":" + strconv.Itoa(port)
	ln, err := net.Listen("tcp", portstr)
	if err != nil {
		return errors.New("port error?")
	}
	master.ln = ln

	go master.listen(ln)
	return nil
}

//goroutine that listens for client and chunkServer requests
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
	reader := bufio.NewReader(conn)

	msgBytes, err := reader.ReadBytes('\n')
	if err != nil {
		conn.Close()
		return
	}

	//parse message and decides if it's a client or chunkserver
	var msg = string(msgBytes)
	msg = strings.Trim(msg, "\n")
	switch msg {
	case "client":
		//listen for client requests
		for {
			msgBytes, err := reader.ReadBytes('\n')
			if err != nil {
				conn.Close()
				return
			}

			//parse client message
			var msg = string(msgBytes)
			msg = strings.Trim(msg, "\n")

			//do stuff + probably send a response


		}
	case "chunkServer":
		//initialize stuff for this chunkserver


		//listen for whatever this chunkserver sends
		for {
			msgBytes, err := reader.ReadBytes('\n')
			if err != nil {
				//do stuff to delete this chunkserver's metadata

				conn.Close()
				return
			}

			//parse chunkserver message
			var msg = string(msgBytes)
			msg = strings.Trim(msg, "\n")

			//do stuff


		}
	default: //not chunkserver or client (improper req msg?)
		return
	}
}


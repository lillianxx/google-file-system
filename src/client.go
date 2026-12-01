package main

import (
	"bufio"
	"errors"
	"net"
	"time"
)

const (
	maxOpenFiles = 3
)

// ErrRetry means the append failed for a temporary reason, call RecordAppend again
var ErrRetry = errors.New("recordAppend: temporary failure, retry")

type client struct {
	conn      net.Conn // the conn and reader are designated to tcp connection to master
	reader    *bufio.Reader
	fileMap   map[string]int    //map[file name/path] --> version number
	fullChunk map[string]uint64 // map from filename --> the chunk that primary claimed to be full
	hostport  string
	dead      bool
}

func NewClient(hostport string) (Client, error) {
	client := &client{}
	client.fileMap = make(map[string]int)
	client.fullChunk = make(map[string]uint64)
	client.hostport = hostport

	//connect to master
	addr, err := net.ResolveTCPAddr("tcp", hostport)
	if err != nil {
		return nil, err
	}
	conn, err := net.DialTCP("tcp", nil, addr)
	if err != nil {
		return nil, err
	}
	reader := bufio.NewReader(conn)
	client.conn = conn
	client.reader = reader

	//send "client" to master
	msg := NewClientJoin()
	err5 := writeMsg(msg, client.conn)
	if err5 != nil {
		conn.Close()
		return nil, err5
	}
	return client, nil
}

// To kill client?
func (c *client) StopClient(hostport string, initialSeqNum int) (Client, error) {
	return nil, errors.New("not yet implemented")
}

func (c *client) Create(path string) error {
	msg := NewCreate(path, "")

	//check master response
	m, err3 := c.call(msg)
	if err3 != nil || m.Type != Create || m.Err != "" {
		return errors.New("create failed")
	}
	return nil
}

func (c *client) Delete(path string) error {
	msg := NewDelete(path, "")

	//check master response
	m, err3 := c.call(msg)
	if err3 != nil || m.Type != Delete || m.Err != "" {
		return errors.New("delete failed")
	}

	//Close this file if the client has it open?
	delete(c.fileMap, path)
	return nil
}

func (c *client) Open(path string) error {
	//check if maximum open files already reached or this file is already open
	_, ok := c.fileMap[path]
	if ok {
		return nil
	}

	if len(c.fileMap) == maxOpenFiles {
		return errors.New("open failed")
	}

	msg := NewOpen(path, "")

	//check master response
	m, err3 := c.call(msg)
	if err3 != nil || m.Type != Open || m.Err != "" {
		return errors.New("Open failed")
	}

	c.fileMap[path] = 12345 //placeholder int
	return nil
}

func (c *client) Close(path string) error {
	_, ok := c.fileMap[path]
	if !ok {
		return errors.New("close failed")
	}
	delete(c.fileMap, path)
	return nil
}

func (c *client) Read(path string, offset int, length int) ([]byte, error) {
	// check whether file open?
	if _, ok := c.fileMap[path]; !ok {
		return nil, errors.New("read fail file not open")
	}

	if offset < 0 || length < 0 {
		return nil, errors.New("read fail: negative offset or length")
	}

	result := make([]byte, 0, length)
	pos := offset
	// send read request message to Master
	for len(result) < length {
		chunkIdx := pos / chunkSize
		chunkOffset := pos % chunkSize

		remain := length - len(result)
		if chunkOffset+remain > chunkSize {
			remain = chunkSize - chunkOffset
		}

		msgReadReq := NewReadRequestM(path, chunkIdx)

		// wait for the master to reply
		msgReadReply, err2 := c.call(msgReadReq)
		if err2 != nil || msgReadReply.Type != ReadReplyM {
			return nil, errors.New("read fail at err2")
		}
		if msgReadReply.Err == IndexOutOfRange {
			break
		}
		if msgReadReply.Err != "" {
			return nil, errors.New("read fail, " + msgReadReply.Err)
		}
		chunkHandle := msgReadReply.ChunkHandle
		locations := msgReadReply.ChunkLocations

		// send read request to chunkserver choose the first chunk server in locations
		msgReadReqCS := NewReadRequestCS(chunkHandle, chunkOffset, remain)

		finish := false
		lastLen := 0
		for _, location := range locations {
			connCS, err3 := dialCS(location)
			if err3 != nil {
				continue
			}

			// write msg to CS
			err4 := writeMsg(msgReadReqCS, connCS)
			if err4 != nil {
				connCS.Close()
				continue
			}

			readerCS := bufio.NewReader(connCS)
			// read msg from cs
			m, err5 := readMsg(readerCS)
			if err5 != nil || m.Err != "" {
				connCS.Close()
				continue
			}
			connCS.Close()
			// return m.Data, nil // success
			result = append(result, m.Data...)
			pos += len(m.Data)
			finish = true
			lastLen = len(m.Data)
			break
		}
		if !finish {
			return nil, errors.New("all three cs are down :(")
		}
		if lastLen < remain {
			break
		}
	}
	return result, nil
}

func (c *client) RecordAppend(path string, data []byte) error {
	// check whether file open?
	if _, ok := c.fileMap[path]; !ok {
		return errors.New("recordAppend fail file not open")
	}

	//Master request
	msg := NewRARequestM(path)
	if handle, ok := c.fullChunk[path]; ok {
		msg.ChunkFull = true
		msg.ChunkHandle = handle
		delete(c.fullChunk, path)
	}

	//Master reply
	msgReply, err2 := c.call(msg)
	if err2 != nil || msgReply.Type != RAReplyM {
		return errors.New("recordAppend fail at err2")
	}
	if msgReply.Err == FileNotFound {
		return errors.New("recordAppend fail, " + msgReply.Err)
	}
	if msgReply.Err != "" {
		return ErrRetry
	}

	if len(msgReply.CSAddr) == 0 {
		return ErrRetry
	}
	primaryChunkServer := msgReply.CSAddr[0]
	connCS, err3 := dialCS(primaryChunkServer)
	if err3 != nil {
		return ErrRetry
	}

	// write msg to CS
	msgRARequest := NewRAUnicast(data, msgReply.ChunkHandle)
	err4 := writeMsg(msgRARequest, connCS)
	if err4 != nil {
		connCS.Close()
		return ErrRetry
	}

	// read msg from cs
	readerCS := bufio.NewReader(connCS)
	m, err5 := readMsg(readerCS)
	if err5 != nil || m.Type != RAAck {
		connCS.Close()
		return ErrRetry
	}

	connCS.Close()
	switch m.Err {
	case "":
		return nil
	case RecordTooLarge:
		return errors.New("recordAppend fail, " + m.Err)
	case ChunkFull:
		c.fullChunk[path] = msgReply.ChunkHandle
		return ErrRetry
	default:
		return ErrRetry
	}

}

func (c *client) connect() error {
	conn, err := net.DialTimeout("tcp", c.hostport, rpcTimeout)
	if err != nil {
		return err
	}
	if err := writeMsg(NewClientJoin(), conn); err != nil {
		conn.Close()
		return err
	}
	c.conn, c.reader, c.dead = conn, bufio.NewReader(conn), false
	return nil
}

// call does one request/reply with the master; any error drops the connection.
func (c *client) call(msg *Message) (*Message, error) {
	if c.dead {
		if err := c.connect(); err != nil {
			return nil, err
		}
	}
	c.conn.SetDeadline(time.Now().Add(rpcTimeout))
	err := writeMsg(msg, c.conn)
	var m *Message
	if err == nil {
		m, err = readMsg(c.reader)
	}
	if err != nil {
		c.conn.Close()
		c.dead = true
	}
	return m, err
}

func dialCS(addr string) (net.Conn, error) {
	c, err := net.DialTimeout("tcp", addr, rpcTimeout)
	if err == nil {
		c.SetDeadline(time.Now().Add(rpcTimeout))
	}
	return c, err
}

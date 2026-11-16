package main

import (
	"bufio"
	"errors"
	//"fmt"
	"net"
	//"strings"
	//"strconv"
	//"fmt"
	"encoding/json"
)

const (
	maxOpenFiles = 3
)

type client struct {
	conn    net.Conn
	reader  *bufio.Reader
	fileMap map[string]int //map[file name/path] --> ????? int is a placeholder
}

func NewClient(hostport string) (Client, error) {
	client := &client{}
	client.fileMap = make(map[string]int)

	//connect to master
	addr, err := net.ResolveTCPAddr("tcp", hostport)
	if err != nil {
		return nil, errors.New("addr error?")
	}
	conn, err := net.DialTCP("tcp", nil, addr)
	if err != nil {
		return nil, errors.New("dial error?")
	}
	reader := bufio.NewReader(conn)
	client.conn = conn
	client.reader = reader

	//send "client" to master
	msg := NewClientJoin()
	err5 := client.writeMsg(msg)
	if err5 != nil {
		return nil, errors.New("error")
	}
	return client, nil
}

// To kill client?
func (c *client) StopClient(hostport string, initialSeqNum int) (Client, error) {
	return nil, errors.New("not yet implemented")
}

func (c *client) Create(path string) error {
	msg := NewCreate(path, nil)
	err5 := c.writeMsg(msg)
	if err5 != nil {
		return errors.New("create failed")
	}

	//check master response
	m, err3 := c.readMsg()
	if err3 != nil || m.Type != Create || m.Err != nil{
		return errors.New("create failed")
	}

	//if we call Create and it succeeds, do we assume the file is automatically open or no?
	//im gonna assume no for now - it makes the logic for the open file limit a bit more annoying
	return nil
}

func (c *client) Delete(path string) error {
	msg := NewDelete(path, nil)
	err5 := c.writeMsg(msg)
	if err5 != nil {
		return errors.New("delete failed")
	}

	//check master response
	m, err3 := c.readMsg()
	if err3 != nil || m.Type != Delete || m.Err != nil{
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

	msg := NewOpen(path, nil)
	err5 := c.writeMsg(msg)
	if err5 != nil {
		return errors.New("Open failed")
	}

	//check master response
	m, err3 := c.readMsg()
	if err3 != nil || m.Type != Open || m.Err != nil{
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

func (c *client) Read(path string, offset int, length int) error {
	return errors.New("not yet implemented")
}

func (c *client) RecordAppend(path string, data []byte) error {
	return errors.New("not yet implemented")
}

func (c *client) writeMsg(msg *Message) error{
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return err4
	}
	msgByte = append(msgByte, '\n')
	_, err5 := c.conn.Write(msgByte)
	if err5 != nil {
		return err5
	}
	return nil
}

func (c *client) readMsg() (*Message, error) {
	payload, err := c.reader.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	var m Message
	err3 := json.Unmarshal(payload, &m)
	if err3 != nil {
		return nil, err3
	}
	return &m, nil
}
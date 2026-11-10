package main

import (
	"errors"
	"net"
	//"strconv"
)

type client struct {
	conn net.Conn
}

func NewClient(hostport string) (Client, error) {
	client := &client{}

	//connect to master
	addr, err := net.ResolveTCPAddr("tcp", hostport)
	if err != nil {
		return nil, errors.New("addr error?")
	}
	conn, err := net.DialTCP("tcp", nil, addr)
	if err != nil {
		return nil, errors.New("dial error?")
	}
	client.conn = conn
	
	return client, nil
}

//To kill client?
func (c *client) StopClient(hostport string, initialSeqNum int) (Client, error) {
	return nil, errors.New("not yet implemented")
}

func (c *client) Create(path string) error {
	return errors.New("not yet implemented")
}

func (c *client) Delete(path string) error {
	return errors.New("not yet implemented")
}

func (c *client) Open(path string) error {
	return errors.New("not yet implemented")
}

func (c *client) Close(path string) error {
	return errors.New("not yet implemented")
}

func (c *client) Read(path string, offset int, length int) error {
	return errors.New("not yet implemented")
}

func (c *client) RecordAppend(path string, data []byte) error {
	return errors.New("not yet implemented")
}

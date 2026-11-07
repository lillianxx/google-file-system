package main

import (
	"errors"
)

type client struct {

}

func NewClient(hostport string, initialSeqNum int) (Client, error) {
	return nil, errors.New("not yet implemented")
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
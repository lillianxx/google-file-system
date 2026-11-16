package main

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strings"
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
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return nil, err4
	}
	_, err5 := conn.Write(msgByte)
	if err5 != nil {
		return nil, errors.New("error")
	}
	/*_, err = conn.Write([]byte("client\n"))
	  if err != nil {
	      return nil, errors.New("error")
	  }*/
	return client, nil
}

// To kill client?
func (c *client) StopClient(hostport string, initialSeqNum int) (Client, error) {
	return nil, errors.New("not yet implemented")
}

func (c *client) Create(path string) error {
	msg := NewCreate(path)
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return errors.New("create failed")
	}
	msgByte = append(msgByte, '\n')
	_, err5 := c.conn.Write(msgByte)
	if err5 != nil {
		return errors.New("create failed")
	}
	/*s := fmt.Sprintf("Create %s\n", path)
	  _, err := c.conn.Write([]byte(s))
	  if err != nil {
	      return errors.New("create failed")
	  }*/

	//check master response
	payload, err := c.reader.ReadBytes('\n')
	if err != nil {
		return err
	}
	var m Message
	err3 := json.Unmarshal(payload, &m)
	if err3 != nil {
		return err3
	}
	if m.Type != Create {
		return errors.New("create failed")
	}
	/*msgBytes, err := c.reader.ReadBytes('\n')
	  if err != nil {
	      return errors.New("create failed")
	  }
	  var msg = string(msgBytes)
	  msg = strings.Trim(msg, "\n")
	  if msg == "error" {
	      return errors.New("create failed")
	  }*/

	//if we call Create and it succeeds, do we assume the file is automatically open or no?
	//im gonna assume no for now - it makes the logic for the open file limit a bit more annoying
	return nil
}

func (c *client) Delete(path string) error {
	msg := NewDelete(path)
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return errors.New("delete failed")
	}
	msgByte = append(msgByte, '\n')
	_, err5 := c.conn.Write(msgByte)
	if err5 != nil {
		return errors.New("delete failed")
	}
	/*s := fmt.Sprintf("Delete %s\n", path)
	  _, err := c.conn.Write([]byte(s))
	  if err != nil {
	      return errors.New("delete failed")
	  }*/

	//check master response
	payload, err := c.reader.ReadBytes('\n')
	if err != nil {
		return err
	}
	var m Message
	err3 := json.Unmarshal(payload, &m)
	if err3 != nil {
		return err3
	}
	if m.Type != Delete {
		return errors.New("create failed")
	}
	/*msgBytes, err := c.reader.ReadBytes('\n')
	  if err != nil {
	      return errors.New("delete failed")
	  }
	  var msg = string(msgBytes)
	  msg = strings.Trim(msg, "\n")
	  if msg == "error" {
	      return errors.New("delete failed")
	  }*/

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

	msg := NewOpen(path)
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return errors.New("Open failed")
	}
	msgByte = append(msgByte, '\n')
	_, err5 := c.conn.Write(msgByte)
	if err5 != nil {
		return errors.New("Open failed")
	}
	/*s := fmt.Sprintf("Open %s\n", path)
	  _, err := c.conn.Write([]byte(s))
	  if err != nil {
	      return errors.New("open failed")
	  }*/

	//check master response
	payload, err := c.reader.ReadBytes('\n')
	if err != nil {
		return err
	}
	var m Message
	err3 := json.Unmarshal(payload, &m)
	if err3 != nil {
		return err3
	}
	if m.Type != Open {
		return errors.New("Open failed")
	}
	/*msgBytes, err := c.reader.ReadBytes('\n')
	  if err != nil {
	      return errors.New("open failed")
	  }
	  var msg = string(msgBytes)
	  msg = strings.Trim(msg, "\n")
	  if msg == "error" {
	      return errors.New("open failed")
	  }*/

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

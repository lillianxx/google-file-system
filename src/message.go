package main

import (
	"bufio"
	"encoding/json"
	"net"
)

type MsgType int

const (
	ClientJoin MsgType = iota
	CSJoin
	Create
	Delete
	Open
	HB
	CreateChunk
	ReadRequestM
	ReadReplyM
	ReadRequestCS
	ReadReplyCS
)

const (
	IndexOutOfRange = "index out of range"
	FileNotFound    = "file not found"
)

type Message struct {
	Type            MsgType
	Port            int      // cs join
	Name            string   // create delete open readrequestm
	ChunkHandleList []uint64 // hb
	ChunkIndex      int      // readrequestM
	ChunkHandle     uint64   // createchunk, readreplyM read readrequestCS
	Offset          int      // readrequestCS this is the offset inside the chunk
	Length          int      // readrequestCS
	Data            []byte   // length is equal to length field (readreplyCS)
	ChunkLocations  []string // readreplyM
	Err             string   // for create delete open hb replies
}

func NewClientJoin() *Message {
	return &Message{
		Type: ClientJoin,
	}
}

func NewCSJoin(port int) *Message {
	return &Message{
		Type: CSJoin,
		Port: port,
	}
}

func NewCreate(name string, err string) *Message {
	return &Message{
		Type: Create,
		Name: name,
		Err:  err,
	}
}

func NewDelete(name string, err string) *Message {
	return &Message{
		Type: Delete,
		Name: name,
		Err:  err,
	}
}

func NewOpen(name string, err string) *Message {
	return &Message{
		Type: Open,
		Name: name,
		Err:  err,
	}
}

func NewHB(chunkHandleList []uint64, err string) *Message {
	return &Message{
		Type:            HB,
		ChunkHandleList: chunkHandleList,
		Err:             err,
	}
}

func NewCreateChunk(chunkHandle uint64) *Message {
	return &Message{
		Type:        CreateChunk,
		ChunkHandle: chunkHandle,
	}
}

func NewReadRequestM(name string, chunkIndex int) *Message {
	return &Message{
		Type:       ReadRequestM,
		Name:       name,
		ChunkIndex: chunkIndex,
	}
}

func NewReadReplyM(chunkHandle uint64, chunkLocations []string, err string) *Message {
	return &Message{
		Type:           ReadReplyM,
		ChunkHandle:    chunkHandle,
		ChunkLocations: chunkLocations,
		Err:            err,
	}
}

func NewReadRequestCS(chunkHandle uint64, offset int, length int) *Message {
	return &Message{
		Type:        ReadRequestCS,
		ChunkHandle: chunkHandle,
		Offset:      offset,
		Length:      length,
	}
}

func NewReadReplyCS(data []byte, err string) *Message {
	return &Message{
		Type: ReadReplyCS,
		Data: data,
		Err:  err,
	}
}

func writeMsg(msg *Message, conn net.Conn) error {
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return err4
	}
	msgByte = append(msgByte, '\n')
	_, err5 := conn.Write(msgByte)
	if err5 != nil {
		return err5
	}
	return nil
}

func readMsg(reader *bufio.Reader) (*Message, error) {
	payload, err := reader.ReadBytes('\n')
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

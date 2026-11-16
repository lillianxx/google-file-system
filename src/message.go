package main

// import "fmt"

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

type Message struct {
	Type            MsgType
	Addr            string   // cs join
	Name            string   // create delete open readrequestm
	ChunkHandleList []uint64 // hb
	ChunkIndex      int      // readrequestM
	ChunkHandle     uint64   // createchunk, readreplyM read readrequestCS
	Offset          int      // readrequestCS
	Length          int      // readrequestCS
	Data            []byte   // length is equal to length field (readreplyCS)
	ChunkLocations  []string // readreplyM
}

func NewClientJoin() *Message {
	return &Message{}
}

func NewCSJoin(addr string) *Message {
	return &Message{
		Addr: addr,
	}
}

func NewCreate(name string) *Message {
	return &Message{
		Name: name,
	}
}

func NewDelete(name string) *Message {
	return &Message{
		Name: name,
	}
}

func NewOpen(name string) *Message {
	return &Message{
		Name: name,
	}
}

func NewHB(chunkHandleList []uint64) *Message {
	return &Message{
		ChunkHandleList: chunkHandleList,
	}
}

func NewCreateChunk(chunkHandle uint64) *Message {
	return &Message{
		ChunkHandle: chunkHandle,
	}
}

func NewReadRequestM(name string, chunkIndex int) *Message {
	return &Message{
		Name:       name,
		ChunkIndex: chunkIndex,
	}
}

func NewReadReplyM(chunkHandle uint64, chunkLocations []string) *Message {
	return &Message{
		ChunkHandle:    chunkHandle,
		ChunkLocations: chunkLocations,
	}
}

func NewReadRequestCS(chunkHandle uint64, offset int, length int) *Message {
	return &Message{
		ChunkHandle: chunkHandle,
		Offset:      offset,
		Length:      length,
	}
}

func NewReadReplyCS(data []byte) *Message {
	return &Message{
		Data: data,
	}
}

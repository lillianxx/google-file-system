package main

import (
	"bufio"
	"encoding/json"
	"net"
	"time"
)

type MsgType int

const (
	ClientJoin  MsgType = iota // client->master
	CSJoin                     // cs->master
	Create                     // client->master
	Delete                     // client->master
	Open                       // client->master
	HB                         // cs <-> master
	CreateChunk                // master -> cs

	ReadRequestM  // client -> master
	ReadReplyM    // master -> client
	ReadRequestCS // client -> cs
	ReadReplyCS   // cs -> client

	RARequestM     // client -> master
	RAReplyM       // master -> client
	RAUnicast      // client -> cs
	RAMulticast    //cs -> cs
	RAAck          //cs -> cs
	BroadcastLease //master -> cs
	RenewLease     //cs -> master

	ReassignChunk //master -> cs
	RequestChunk  //cs -> cs
	GiveChunk     //cs -> cs
	ReplicaReady  //cs -> master, reply to ReassignChunk (Err != "" means the copy failed)
)

const (
	IndexOutOfRange = "index out of range"
	FileNotFound    = "file not found"
	ChunkFull       = "chunk full"
	RecordTooLarge  = "record larger than a chunk"
)

type Message struct {
	Type            MsgType
	Port            int      // cs join
	Name            string   // create delete open readrequestm
	ChunkHandleList []uint64 // hb
	VersionList     []int    // hb
	ChunkIndex      int      // readrequestM
	ChunkHandle     uint64   // createchunk, readreplyM read readrequestCS, RAReplyM, uni/multicast, lease, reassignChunk, requestChunk
	Offset          int      // readrequestCS this is the offset inside the chunk
	Length          int      // readrequestCS, giveChunk
	Data            []byte   // length is equal to length field (readreplyCS), giveChunk
	ChunkLocations  []string // readreplyM
	CSAddr          []string // RAReply, braodcastLease
	Pad             bool     // RAMulticast
	VersionNum      int      // broadcastLease, giveChunk
	ChunkFull       bool     // RARequestM when this chunk if full ask for a new one
	RqFrom          string   //reassignChunk
	Err             string   // for create delete open hb replies RAAck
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

func NewHB(chunkHandleList []uint64, versionList []int, err string) *Message {
	return &Message{
		Type:            HB,
		ChunkHandleList: chunkHandleList,
		VersionList:     versionList,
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

func NewRARequestM(name string) *Message {
	return &Message{
		Type: RARequestM,
		Name: name,
	}
}

func NewRAReplyM(csaddr []string, chunkHandle uint64) *Message {
	return &Message{
		Type:        RAReplyM,
		CSAddr:      csaddr,
		ChunkHandle: chunkHandle,
	}
}

func NewRAUnicast(data []byte, chunkHandle uint64) *Message {
	return &Message{
		Type:        RAUnicast,
		Data:        data,
		ChunkHandle: chunkHandle,
	}
}

func NewRAMulticast(pad bool, data []byte, chunkHandle uint64) *Message {
	return &Message{
		Type:        RAMulticast,
		Pad:         pad,
		Data:        data,
		ChunkHandle: chunkHandle,
	}
}

func NewRAAck(err string) *Message {
	return &Message{
		Type: RAAck,
		Err:  err,
	}
}

func NewBroadcastLease(csaddr []string, chunkHandle uint64, versionNum int) *Message {
	return &Message{
		Type:        BroadcastLease,
		CSAddr:      csaddr,
		ChunkHandle: chunkHandle,
		VersionNum:  versionNum,
	}
}

func NewRenewLease(chunkHandle uint64) *Message {
	return &Message{
		Type:        RenewLease,
		ChunkHandle: chunkHandle,
	}
}

func NewReassignChunk(rqfrom string, chunkHandle uint64) *Message {
	return &Message{
		Type:        ReassignChunk,
		RqFrom:      rqfrom,
		ChunkHandle: chunkHandle,
	}
}

func NewRequestChunk(chunkHandle uint64) *Message {
	return &Message{
		Type:        RequestChunk,
		ChunkHandle: chunkHandle,
	}
}

func NewGiveChunk(handle uint64, data []byte, versionNum int, size int) *Message {
	return &Message{
		Type:        GiveChunk,
		ChunkHandle: handle,
		Data:        data,
		VersionNum:  versionNum,
		Length:      size,
	}
}

func NewReplicaReady(chunkHandle uint64, err string) *Message {
	return &Message{
		Type:        ReplicaReady,
		ChunkHandle: chunkHandle,
		Err:         err,
	}
}

func writeMsg(msg *Message, conn net.Conn) error {
	msgByte, err4 := json.Marshal(msg)
	if err4 != nil {
		return err4
	}
	msgByte = append(msgByte, '\n')
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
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

package main

import (
	"fmt"
	"testing"
	"time"
)

const (
	timeoutMillis = 500
	delay         = 500
)

type clientStuff struct {
	c   client
	err error
}

// tests master connects with client and chunkservers i took the code from p0 ngl some stuff needs fixing
func TestBasicCorrectness(t *testing.T) {
	fmt.Println("Running TestBasicCorrectness.")
	input := make(chan error)

	//make a master
	go func() {
		input <- newMaster(1234)
	}()
	timeoutChan := time.After(time.Duration(timeoutMillis) * time.Millisecond)
	select {
	case <-timeoutChan:
		t.Error("Test timed out.")
	case err := <-input:
		if err != nil {
			t.Error("Error, got result", err)
		}
	}

	//master connects 1 client
	go func() {
		_, err := NewClient("localhost:1234")
		input <- err
	}()
	select {
	case <-time.After(time.Duration(timeoutMillis) * time.Millisecond):
		t.Error("Test timed out.")
	case err := <-input:
		if err != nil {
			t.Error("Error, got result", err)
		}
	}

	//master connects a chunkserver
	go func() {
		input <- newChunkServer("localhost:1234", 2345)
	}()
	select {
	case <-time.After(time.Duration(timeoutMillis) * time.Millisecond):
		t.Error("Test timed out.")
	case err := <-input:
		if err != nil {
			t.Error("Error, got result", err)
		}
	}
	time.Sleep(time.Duration(delay) * time.Millisecond)
	fmt.Printf("yay\n")
}

// idk
func TestIdk(t *testing.T) {
	fmt.Println("Running.")
	var err error
	err = newMaster(1234)
	err = newChunkServer("localhost:1234", 2345)
	err = newChunkServer("localhost:1234", 2346)
	err = newChunkServer("localhost:1234", 2347)
	c, err := NewClient("localhost:1234")
	err = c.Create("hi")
	err = c.Delete("hi")
	err = c.Create("hii")
	err = c.Delete("hii")
	err = c.Create("hiii")
	err = c.Delete("hiii")
	if err != nil {
		t.Error("Error, something went wrong", err)
	}
	time.Sleep(time.Duration(delay) * time.Millisecond)
	fmt.Printf("yay\n")
}

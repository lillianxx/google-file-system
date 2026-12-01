package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	role := flag.String("role", "", "master, chunkserver or client")
	port := flag.Int("port", 9000, "port to listen on")
	masterAddr := flag.String("master", "localhost:9000", "master host:port")
	flag.BoolVar(&debug, "debug", false, "print protocol steps")
	lease := flag.Duration("lease", 60*time.Second, "lease duration")
	name := flag.String("name", "A", "client name (used in the log prefix)")
	flag.Parse()

	// must be set before newMaster/newChunkServer copy it
	leaseDuration = *lease
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	// kill -USR1 <pid> makes a master or chunkserver print its state
	usr1 := make(chan os.Signal, 1)
	signal.Notify(usr1, syscall.SIGUSR1)

	switch *role {
	case "master":
		log.SetPrefix("[MASTER] ")
		m, err := newMaster(*port)
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			for range usr1 {
				dumpMaster(m)
			}
		}()
	case "chunkserver":
		log.SetPrefix(fmt.Sprintf("[CS :%d] ", *port))
		cs, err := newChunkServer(*masterAddr, *port)
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			for range usr1 {
				dumpCS(cs)
			}
		}()
	case "client":
		log.SetPrefix("[CLIENT " + *name + "] ")
		c, err := NewClient(*masterAddr)
		if err != nil {
			log.Fatal(err)
		}
		runClientREPL(c, *name) // returns when stdin ends (EOF)
		return
	default:
		log.Fatal("-role must be master, chunkserver or client")
	}
	select {} // master and chunkserver keep running; the work happens in goroutines
}

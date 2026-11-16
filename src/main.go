package main

import (
	"flag"
	"log"
)

func main() {
	role := flag.String("role", "", "master or chunkserver")
	port := flag.Int("port", 9000, "port to listen on")
	masterAddr := flag.String("master", "localhost:9000", "master host:port")
	flag.Parse()

	switch *role {
	case "master":
		if _, err := newMaster(*port); err != nil {
			log.Fatal(err)
		}
	case "chunkserver":
		if _, err := newChunkServer(*masterAddr, *port); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal("-role must be master or chunkserver")
	}
	select {} // keep the process alive; the work happens in goroutines
}

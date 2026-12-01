package main

import "log"

var debug bool

func dbg(format string, args ...any) {
	if !debug {
		return
	}
	log.Printf(format, args...)
}

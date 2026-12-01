package main

// Interactive / scripted client and state dumps used for the demo.
// Not used by the tests.

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// appendWithRetry calls RecordAppend until it succeeds or fails with an error
// that is not ErrRetry (the caller-retries design of our client API).
func appendWithRetry(c Client, path string, data []byte) error {
	var err error
	for i := 0; i < 100; i++ {
		err = c.RecordAppend(path, data)
		if !errors.Is(err, ErrRetry) {
			return err
		}
		dbg("got ErrRetry, retry #%d", i+1)
		time.Sleep(200 * time.Millisecond)
	}
	return err
}

// runClientREPL reads one command per line from stdin and runs it, until EOF.
// When stdin is not a terminal (commands come from a script), each command is
// echoed before it runs so the audience can see it.
//
// Commands:
//
//	create|open|delete <path>
//	append <path> <words...>     append the words plus a newline
//	read <path> <offset> <len>   print the bytes with %q
//	cat <path>                   print the whole file
//	spam <path> <n>              append n records like [A-007]
//	big <path> <n>               append one record of n bytes
//	sleep <ms>
//	# comment                    printed, not run
func runClientREPL(c Client, name string) {
	fi, _ := os.Stdin.Stat()
	scripted := fi.Mode()&os.ModeCharDevice == 0

	sc := bufio.NewScanner(os.Stdin)
	for {
		if !scripted {
			fmt.Print("> ")
		}
		if !sc.Scan() {
			return // EOF
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			fmt.Println(line)
			continue
		}
		if scripted {
			fmt.Println("> " + line)
		}

		f := strings.Fields(line)
		if len(f) < 2 {
			fmt.Println("error: missing argument")
			continue
		}
		var err error
		switch f[0] {
		case "create":
			err = c.Create(f[1])
		case "open":
			err = c.Open(f[1])
		case "delete":
			err = c.Delete(f[1])
		case "close":
			err = c.Close(f[1])
		case "append":
			err = appendWithRetry(c, f[1], []byte(strings.Join(f[2:], " ")+"\n"))
		case "read":
			if len(f) < 4 {
				err = errors.New("usage: read <path> <offset> <len>")
				break
			}
			off, err1 := strconv.Atoi(f[2])
			n, err2 := strconv.Atoi(f[3])
			if err1 != nil || err2 != nil {
				err = errors.New("offset and len must be numbers")
				break
			}
			var b []byte
			b, err = c.Read(f[1], off, n)
			if err == nil {
				fmt.Printf("%q\n", b)
			}
		case "cat":
			var b []byte
			b, err = c.Read(f[1], 0, 1<<20)
			if err == nil {
				fmt.Print(string(b))
			}
		case "spam":
			n, err1 := intArg(f, 2)
			if err1 != nil {
				err = err1
				break
			}
			for i := 0; i < n && err == nil; i++ {
				err = appendWithRetry(c, f[1], []byte(fmt.Sprintf("[%s-%03d]\n", name, i)))
			}
		case "big":
			n, err1 := intArg(f, 2)
			if err1 != nil {
				err = err1
				break
			}
			err = appendWithRetry(c, f[1], []byte(strings.Repeat(name, n)[:n]))
		case "sleep":
			ms, err1 := strconv.Atoi(f[1])
			if err1 != nil {
				err = errors.New("usage: sleep <ms>")
				break
			}
			time.Sleep(time.Duration(ms) * time.Millisecond)
		default:
			err = errors.New("unknown command " + f[0])
		}

		if err != nil {
			fmt.Println("error:", err)
		} else if f[0] != "read" && f[0] != "cat" && f[0] != "sleep" {
			fmt.Println("ok")
		}
	}
}

// intArg parses f[i] as a positive integer.
func intArg(f []string, i int) (int, error) {
	if len(f) <= i {
		return 0, errors.New("missing number")
	}
	n, err := strconv.Atoi(f[i])
	if err != nil || n <= 0 {
		return 0, errors.New("expected a positive number, got " + f[i])
	}
	return n, nil
}

// dumpCS prints every chunk this chunkserver holds (kill -USR1 <pid>).
// The demo script looks for the "---- N chunks ----" line; keep its format.
func dumpCS(cs *chunkServer) {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	var handles []uint64
	for h := range cs.offsetMap {
		handles = append(handles, h)
	}
	sort.Slice(handles, func(i, j int) bool { return handles[i] < handles[j] })

	log.Printf("---- %d chunks ----", len(handles))
	for _, h := range handles {
		ch := &cs.disk[cs.offsetMap[h]]
		role := "secondary"
		if time.Now().Before(ch.leaseExpireTime) {
			role = fmt.Sprintf("PRIMARY (%.1fs left)", time.Until(ch.leaseExpireTime).Seconds())
		}
		log.Printf("chunk %d  size %5d  v%d  %s", h, ch.size, ch.version, role)
	}
}

// dumpMaster prints the live chunkservers and every chunk of every file.
func dumpMaster(m *master) {
	m.mu.Lock()
	defer m.mu.Unlock()

	log.Printf("---- %d chunkservers alive ----", len(m.chunkServers))
	var names []string
	for name := range m.fileMap {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		for i, hs := range m.fileMap[name].chunkhandlelist {
			lease := "no lease"
			if time.Now().Before(hs.leaseTime) {
				lease = fmt.Sprintf("lease %.1fs left", time.Until(hs.leaseTime).Seconds())
			}
			log.Printf("%s #%d: chunk %d  replicas [%s %s %s]  primary=%s  v%d  %s  pending=%v",
				name, i, hs.chunkhandle, hs.cs1, hs.cs2, hs.cs3, hs.primary, hs.version, lease, hs.pending)
		}
	}
}

# FALL2026-P3
Project Name: Google File System Implementation

Use this repository for all your official project work.  Each partner's contributions should be visible via the commit history. Be sure your work is visible;  the commit history may affect your project grade.

Please include your source code in the `src` directory and any project presentations and documentation in the `docs` directory.  The `docs` directory already contains a few blank template files that you should use to summarize your progress at the end of sprints 1 and 2.

## An on-track project should achieve the following goals at each sprint

| Area | Sprint 1 | Sprint 2 |
|---|---|---|
| Core component | Normal-case operation working end to end. | Failure handling implemented for the stated failure model. Recovery paths exercised. |
| Testing | A harness that can inject the faults in the failure model, with at least a few tests that check specification properties. | A set of tests for each failure mode in the failure model, checking specification properties rather than only "didn't crash". |
| Benchmarks | Metrics chosen; benchmark code started. | Benchmarks produce numbers that vary a meaningful parameter (load, cluster size, fault rate). |
| Demo app | Not started is fine. | Started, small, and able to demonstrate fault tolerance. |

## Key Ideas

This project implements a simplified version of Google File System in Go. It contains a single master that maintains metadata, multiple chunkservers that store file data, and clients that use a client API to interact with the file system. The master, chunkservers, and client interact through TCP messages, and are implemented in **master.go**, **chunk_server.go**, **client.go**, and **messages.go**, respectively.

The client API supports `Create`, `Delete`, `Open`, `Close`, `Read`, and `RecordAppend`. `RecordAppend` acts as writes, the only difference is they can only append to the end of files instead of anywhere in a file. Each client has a limit of three open files, and creating a file does not automatically open it, the client still needs to call `Open`. To call `Read` or `RecordAppend`, the client should have the file open. File data is split into 10,000 byte chunks which are stored on various chunk servers. To protect against data loss, each chunk is replicated on three different chunkservers.

Key ideas:

- **Lazy allocation:** chunks are allocated when data is appended.
- **Replication:** the primary chooses RecordAppend order, replicates to each secondary, and commits locally after successful secondary acknowledgments.
- **Retries:** callers retry temporary append failures; lost acknowledgments can cause duplicates.
- **Chunk boundaries:** RecordAppend doesn't split into chunks, unused space is padded when necessary.
- **Read failover:** Clients will try all chunkserver replicas to read before returning Error.
- **Failure detection and repair:** Master detects dead chunkservers through heartbeats. Masters will reassign chunks when possible, during reassignment the chunkserver can't have the lease or be read from.
- **Leases and deletion:** 60 second RecordAppend leases, delete will delete metadata immediately.



## Requirements

- **Go 1.27 or newer**, as declared in `go.mod`. All Go dependencies are from the standard library.
- **macOS for the intended scripted demo**, which uses Bash and opens Terminal windows.
- **Linux/WSL can run the Go program and tests.** On Windows, use WSL.
- **Python 3** for benchmark tables/CSV and **matplotlib** for plots.

Commands below run from the repository root unless stated otherwise. 

## Repository layout

| Path | Contents |
| --- | --- |
| `src/master.go` | Master implementation |
| `src/chunk_server.go` | Chunkserver implementation |
| `src/client.go`, `src/client_api.go` | Client implementation and interface |
| `src/message.go` | Protocol messages and JSON/TCP helpers |
| `src/main.go`, `src/demo.go`, `src/debug.go` | Executable roles, client commands, diagnostics |
| `src/demo.sh` | macOS presentation demo |
| `src/gfs_test.go`, `src/benchmark_test.go` | Correctness tests and benchmarks |
| `src/plot_bench.py` | Benchmark tables, CSV, plots |
| `docs/` | Proposal, sprint summaries, benchmark figures |
| `AI_DISCLOSURE.md` | AI disclosure|
| `gfs`, `demo_logs/` | Generated executable and demo logs |


## Scripted demo on macOS

The intended presentation demo is `src/demo.sh`, run on **macOS**:

```bash
bash src/demo.sh
```

The script builds `gfs`, starts one master and four chunk servers on ports **9000–9004**, and opens seven Terminal windows for master, server, and client logs. Press Enter in the control terminal to advance through:

1. Create, open, append, read, and local close behavior.
2. Concurrent appends from clients A and B.
3. Chunk padding and a cross-chunk read.
4. Primary crash, append retries, failover, and re-replication.
5. Deletion and heartbeat-driven garbage collection.
6. Concurrent reads.

The demo uses six-second leases. It replaces previous logs in `demo_logs/` and cleans up its tracked server processes on exit. Ctrl+C stops the demo.

For a single-terminal run without opening macOS Terminal windows:

```bash
bash src/demo.sh --no-windows
```

## Correctness tests

Tests are in `src/gfs_test.go`. They start their own local clusters on dynamically assigned ports; no manually started cluster is needed.

```bash
# Full suite, without cached results
go test ./src

# Verbose output
go test ./src -v

# Specific test
go test ./src -run '^TestAppendPrimaryCrashFailover$' -v
```

Alternatively, run `cd src` followed by `go test`.

Tests cover file operations, open limits, EOF and chunk boundaries, replica failover, concurrent appends, padding, leases, crash detection, re-replication, lost acknowledgments, duplicate/delayed messages, and master-failure limitations.

## Benchmarks and plots

Existing benchmark output is in `src/bench.txt` and `src/bench_results.txt`, with plots in `docs/bench_out/`.

To run, from the repository root:

```bash
# Skip correctness tests and run benchmarks
go test ./src -run '^$' -bench . -benchtime=2s | tee src/bench_results.txt

# Only read benchmarks
go test ./src -run '^$' -bench '^BenchmarkRead' -benchtime=2s

# Tables and CSV; graphs require matplotlib
python3 src/plot_bench.py src/bench_results.txt --out docs/bench_out
```

Benchmarks in `src/benchmark_test.go` measure read/append throughput and latency, concurrent workloads, crash detection/recovery, re-replication, and metadata overhead. Recovery benchmarks report `recovery-ms`; their `ns/op` also includes cluster setup. Do not enable the race detector when collecting performance numbers.

Optional plotting dependency setup:

```bash
python3 -m venv /tmp/gfs-plot-env
source /tmp/gfs-plot-env/bin/activate
python3 -m pip install matplotlib
python3 src/plot_bench.py src/bench_results.txt --out docs/bench_out
deactivate
```

Without matplotlib, the script still generates tables and CSV. 


## Build and manual startup

Build the complete package, including the client and demo support:

```bash
go build -o gfs ./src
```

Run each command in a separate terminal from the repository root, starting the master first. Use the same lease duration on the master and chunk servers; six seconds makes failover easier to demonstrate.

```bash
# Master
./gfs -role master -port 9000 -lease 6s -debug

# Three chunk servers, each in its own terminal
./gfs -role chunkserver -port 9001 -master localhost:9000 -lease 6s -debug
./gfs -role chunkserver -port 9002 -master localhost:9000 -lease 6s -debug
./gfs -role chunkserver -port 9003 -master localhost:9000 -lease 6s -debug

# Spare server for re-replication
./gfs -role chunkserver -port 9004 -master localhost:9000 -lease 6s -debug

# Interactive client
./gfs -role client -name A -master localhost:9000 -debug
```

Enter these commands in the client:

```text
create /example
open /example
append /example hello from A
read /example 0 100
close /example
delete /example
```

Start another client with `-name B` to access the same files; each client opens files independently. Ctrl+D ends a client. Stop manually launched servers with Ctrl+C in their terminals.

| Client command | Behavior |
| --- | --- |
| `create <path>` / `delete <path>` | Create/delete a file |
| `open <path>` / `close <path>` | Update local open-file state |
| `append <path> <words...>` | Append text plus newline; retry `ErrRetry` up to 100 attempts with 200 ms sleeps |
| `read <path> <offset> <length>` | Print quoted bytes, including padding |
| `cat <path>` | Read and print up to 1 MiB from offset zero |
| `spam <path> <n>` | Append `n` records tagged with the client name |
| `big <path> <n>` | Append one record of `n` bytes |
| `sleep <ms>` | Pause the client command stream |

Send `kill -USR1 <pid>` to a running master or chunk server to print its state to its output/log.

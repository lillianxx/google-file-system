# Google File System Implementation

This project implements a simplified version of Google File System in Go, based on [*The Google File System*](https://research.google/pubs/the-google-file-system/) (Ghemawat, Gobioff, Leung, SOSP 2003). It contains a single master that maintains metadata, assigns replicas, and grants write leases to primary chunkservers; multiple chunkservers that store file data; and clients that use a client API to interact with the file system. The master, chunkservers, and client interact through TCP messages and are implemented in **master.go**, **chunk_server.go**, **client.go**, and **message.go**, respectively.

The client API supports `Create`, `Delete`, `Open`, `Close`, `Read`, and `RecordAppend`. `RecordAppend` is the only write operation, allowing writing to the end of a file instead of anywhere in a file. Each client has a limit of three open files. Creating a file does not automatically open it, the client still needs to call `Open`. To call `Read` or `RecordAppend`, the client should have the file open. File data is split into 10,000 byte chunks which are stored on various chunk servers. To protect against data loss, each chunk is replicated on three different chunkservers.

Key ideas:
- **Lazy allocation:** chunks are allocated when data is first appended.
- **Concurrent Appends:** the primary chooses RecordAppend order, replicates to each secondary, and commits locally after successful secondary acknowledgments. Each chunk has one lease-holding primary at a time, and the client is told an append succeeded only after every replica has it.
- **Retries:** callers retry temporary append failures; lost acknowledgments can cause duplicates.
- **Chunk boundaries:** a write (RecordAppend) is never split across chunks. Unused space is padded when a record doesn't fit.
- **Parallel reads:** file data goes directly between clients and chunkservers and never through the master, so many clients can read at once. Each chunk has three replicas, so a read tries each replica until one answers.
- **Lightweight master:** the master only handles metadata. It grants a 60-second lease (the default) so the primary, not the master, orders each append. Delete removes metadata immediately, and chunkservers later drop the data through heartbeat-driven garbage collection.
- **Failure detection and repair:** the master detects dead chunkservers through heartbeats and copies their chunks to a spare. While a chunk is being copied, the new replica can't be read from or chosen as primary. Re-replication is automatic, so each chunk returns to three replicas when a spare chunkserver is available.

The repository also includes benchmarks for throughput and latency with 1–16 concurrent clients, tests for concurrent appends and concurrent reads, failure-injection tests (crashes, lost, duplicated and delayed messages, lease expiry), and a scripted multi-terminal demo.

## Limitations

- The master is a single point of failure and keeps all metadata in memory (no operation log).
- Chunks are stored in memory, so a restarted chunkserver comes back empty.
- No checksum safety.
- One flat namespace/no directories.
- No load balancing for chunk placement or reads.
- A chunkserver that the master drops does not rejoin until it is restarted.
- At least once delivery, a retried append can be stored twice.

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

# P3 Sprint Summary Template

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | [1 or 2] |
|---|---|
| **Partner 1** | Alexandra Yin, jianyuy |
| **Partner 2** | Lillian Xia, lillianx |
| **Commit summarized** | The commit is for sprint 2, we have finished all the details we listed in our sprint 2 goals including a bit from the final goal.|

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
|Implement RecordAppend including leases|Done|
|Implement what the client does if any calls fail|Done |
|Improve master such that it can detect when chunkserver fail/crash and will reassign chunk metadata|Done|
|Write test cases for these goals|Done|

*For any goal not done, say briefly why and what you will do about it.

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*
- 
For design decisions, we stuck to our original design with client/master/chunkservers communicating through RPCs over TCP. We decided to add two functions StopClient and stopCS, which can stop clients/chunk servers for testing their failures. 
In recordAppend, we decided to change it slightly from the GFS implementation because it uses physical servers and sends replicates based on physical distance which we can't do, we also don't have an actual cache the chunkServers use so caching doesn't make sense. We kept the overall result of recordAppend the same, with the client receiving an acknowledgement when the recordAppend succeeds/fails and the data being replicated on all 3 servers with leases, but instead of the clients sending the data to each chunkServer and the chunkServer caching the data, the client sends the data to the primary chunkserver and the primary sends the data to the secondary servers.
We also implemented version numbers, which is an important part of GFS that we missed when writing our proposal. 
## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*
We test the normal behavior of create delete open close and read in our gfs_test.go file. We also have test cases designated for concurrency as well. 
We added tests for recordAppend, lease, and chunkserver crashes/reassigning data for this sprint. Our tests check that the chunkservers, master, and clients act as expected when called in Read/RecordAppend for different scenarios such as when padding is needed in a chunk, when recordappend call goes past the chunk size limit, or a normal read after a successful recordappend. 

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*
we measure the read throughput and the maximum/ average delay per read operation. The append throughput and the maximum/average delay per append operation. The operation recovery time after a chunkserver fails. And the last, overhead of metadata, calculated by metadata/all data. We change the reading and appending size of each operation to gain a comperhensive overview of the performance for our gfs. The number of concurrent reading clients also varies in our benchmark evaluation. We test on different lease expiry time as well. 
![Read performance](bench_out/read.png)
![Append performance](bench_out/append.png)
![Recovery times](bench_out/recovery.png)

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*
We have not started our demo application, features it will show include create/delete/open/close for files and reading/appending to files from different clients concurrently. For fault tolerance, we plan on allowing the demo user to stop chunkServers and check that the chunk is still available to users despite one or some chunkServers crashing.

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
|Alexandra|heartbeats, lease, recordappend, test cases, metrics |
|Lillian|heartbeats, reassigning chunks, recordappend, test cases|

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
|Write interface for demo|Alexandra & Lillian|
|Calculate benchmarks|Did in sprint 2|
|Edge test cases|Lillian|
|Create presentation|Alexandra|
If time runs short, we will skip creating extra edge test cases


## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?* 

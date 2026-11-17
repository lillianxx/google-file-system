# P3 Sprint Summary Template

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | [1] |
|---|---|
| **Partner 1** | [Alexandra Yin, jianyuy] |
| **Partner 2** | [Lillian Xia, lillianx] |
| **Commit summarized** | [Commit hash of the state this summary describes] |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
|Basic Client API implementation|Done|
|All RPCs between client/master/chunk servers working|Done|
|Heartbeats sent between chunkserver/master|Done|
|Implement create/open/close/read|Done|
|Master assigns chunks to available chunk servers|not started|
|Master keeps a list of all files|Done|
|Client can open/close files|Done|
|Write test cases for everything implemented here|Done|


*For any goal not done, say briefly why and what you will do about it.*
The goal that was not started was because to assign chunks to available chunk servers, we would need to write to the file. However, we planned on implementing writing(recordAppend) in sprint 2, so assigning chunks should have been part of sprint 2. We will implement it with recordAppend in sprint 2.

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?
- 
 For design decisions, we mostly stuck to our original design with client/master/chunkservers communicating through RPCs over TCP. 
We decided to add two functions StopClient and stopCS, which can stop clients/chunk servers for testing their failures.
The remaining parts of our core component is mainly related to recordAppend. We plan on implementing it similar to the GFS paper with some changes to leasing, which was specified in our proposal. 

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*
We test the normal behavior of create delete open close and read in our gfs_test.go file. We also have test cases designated for concurrency as well. For read, since we don't have record append yet so we create a helper function that distribute chunks directly to chunk servers and record the corresponding metadata on master. 
When we didn't finish implementing client apis and run the test cases, some of them didn't pass.

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*
we don't have performance evaluation plan in our sprint 1

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*
we don't have demonstration app in our sprint1.

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
|Alexandra|Test cases, message.go, main.go, heartbeats, read, RPCs between chunk servers and master/clients|
|Lillian|client_api.go, setting up skeleton for client/master/chunk_server, create/delete/open/close, RPCs between master and clients|

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
|Implement RecordAppend including leases|---Alexandra and Lillian since this is the core component and it requires a lot of work|
|Implement what the client does if any calls fail|---Alexandra|
|Improve master such that it can detect when chunkserver fail/crash and will reassign chunk metadata|---Lillian|  
|Write test cases for these goals|---Alexandra|
we will discuss and agree with the setup and distribute our work so the final owner may differ 

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?
If a giant asteroid destroys cmu it could stop us from meeting our goals. 

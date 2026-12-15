# Exercise 8: The crash report, live

In Exercise 7, each batch run copied a finished range of records into the
lake. A stream never finishes: now a Spark Structured Streaming query computes
the **crash report** (users with more than 2 severe crashes in a 10-second
interval, from the lecture demo) micro-batch by micro-batch and writes
alerts into the Kafka topic `crash_alerts`.

| | Exercise 7 (batch) | Exercise 8 (stream) |
|---|---|---|
| Input | a finished range of records per run | records that never stop, some late |
| Remembers where it stopped | your choice: state file, lake, ... | Spark's *checkpoint* |
| Question | is every record there exactly once? | **when is an interval complete?** |

Two teams read the alerts:

| Team | Needs |
|---|---|
| **On-call engineer** | an alert at most **20 s** after the interval ends, for 95 % of the problems (*p95*) |
| **Operations team** | a **correct** report (at least 99 % of the rows), late records included |

*p95* (95th percentile): 95 % of the alerts arrive within this time, the
slowest 5 % may take longer; *p50* (the median): half of them.

The catch: 5 % of the records arrive **late**, by up to 30 s (phones keep
their logs while offline). Waiting for them makes the alerts slow; not
waiting makes the report wrong.

**Your task:** choose an architecture that decides who waits, implement it in
a few lines, and check what each team gets.

## Part 0: setup

Stop the containers of Exercise 7 (`docker compose down` in that folder).
Then, in this folder (same images as Exercise 7, nothing new to download):

```bash
docker compose up -d
```

Open <http://localhost:8888/?token=lab> and the notebook
`work/exercise8.ipynb`. Kafka UI is at <http://localhost:8080>, the **Spark
UI** at <http://localhost:4040> (once the notebook has started Spark). The
notebook creates the topics and writes the log records itself.

## Part 1

1. **Read and run the example.** Sections 1-4 of the notebook hold all the
   code: the Spark query (read, crash report, write) and the two teams'
   readers (`pager`, `ops_view`); section 5 runs it (~3 minutes). While it
   runs, watch the query in the **Spark UI** (*Structured Streaming*) and
   the topic `crash_alerts` in Kafka UI. Keep the Spark UI open for the
   whole exercise: it shows what your query does in every micro-batch.
   Which team is not served, and why?

> **ANSWER:**
> 
> The example uses a watermark of 5 seconds (the time waiting for late 
> records before an interval is complete and its state can be dropped) 
> and the output mode `append` (the micro-batch writes every row once, 
> when its interval is complete (after the watermark)).
> 
> - **On-call engineer** is served. In append mode, Spark writes an interval 
> only when the watermark has passed its end. The watermark is the newest 
> event-time minus 5s, so an interval is closed about 5s after it ends. 
> The next micro-batch then writes it. That is why all rows of one interval 
> arrive together, about 7s after the end of the interval. 7s is below 
> the limit of 20s.
> - **Operations team** isn't served. 5% of the records are late, by up to 30s. 
> Spark waits only 5s, so it drops every record that is older than the 
> watermark. The counts are too low, and some problems are missing (a user 
> with 3 crashes, one of them late, only shows 2). The report has fewer 
> than 99% correct rows.
> 
> ![img.png](images/part1_1.png)


2. **Choose an architecture:**
   - **A — Wait:** one stream that waits long enough for late records
     (watermark 30 s). Every alert is final.
   - **B — Alert early, correct later:** one stream that sends an alert as
     soon as it sees 3 crashes and a new version whenever the count changes
     (output mode `update`). Readers keep the latest version of each alert.
   - **C — Stream for speed, batch for correctness (Lambda):** a fast stream
     for the on-call engineer; the operations team gets a report computed in
     batch from the lake, with Exercise 7's job.

> **ANSWER:**
>
> - **Option A** (wait): With a watermark of 30s in `append` mode, every alert would come 
> about 30s after the interval ends, plus the micro-batch time. That is slower 
> than the 20s the on-call engineer needs, so this team would not be served.
> 
> - **Option B** (alert early, correct later): The two teams want different things: the 
> on-call engineer wants the first alert fast, the operations team wants the final count. 
> In B, one stream gives both. The alert is written as soon as a user has 3 crashes. 
> When a late record changes the count, Spark writes a new version. The watermark is 
> 30s because the late records are up to 30s late. Spark keeps the count of each interval 
> for 30s, so a late record can still update it. Nothing important is dropped. It is the 
> simplest design: one query, one code path, one topic.
> 
> - **Option C** (stream for speed, batch for correctness): It works, but it costs more: two 
> code paths (a stream and the batch job of Exercise 7), and the alerts and the report 
> can disagree (a problem is paged with count 3, and the batch report says 4, or a 
> problem is in the report but was never paged). The batch report also needs extra time 
> to compute (`check_all` shows how long).

> What B costs:
> - **Which team waits?**: Nobody waits for the alert. But the counts are final only when 
> the watermark has passed the end of the interval, about 30s later. The operations team 
> should use the report after that.
>
> - **What every reader of `crash_alerts` must do?**: A problem can have several messages 
> (same key): updates (new count) and repeats (same count, written again after a crash). 
> Every reader must choose: the pager keeps the first message, `ops_view` keeps the latest.
> 
> - **Can the alerts and the report disagree?**: The count in the first alert can be lower 
> than the final count (for example 3 and then 4), but it is the same problem. There is 
> only one path, so a problem cannot be in the report without an alert.



3. **Implement** `start_query()` (section 6 of the notebook). For C, also
   `ops_report()`.
> **ANSWER:**
> ```python
>   def start_query():
>       records = read_stream().withWatermark("event_time", "30 seconds")   # keep the counts for 30 s
>       return write_alerts(crash_report(records), mode="update")           # alert at once, new version on change
> ```



4. **Check** it (section 7): `check_all(start_query, pager, ops_view)` runs
   your query on 2 minutes of live records and restarts it once. For C:
   `check_all(start_query, pager, ops_report=ops_report)`.
> **ANSWER:**
> 
> How it runs:
> - **Micro-batches**: Spark reads the new records of logs since the last micro-batch, 
> updates the counts, and writes the rows that changed to crash_alerts. The next 
> micro-batch starts when the previous one ends. Each micro-batch is a small run 
> of Exercise 7.
> 
> - **State**: For every open interval and user, Spark keeps a count. It is saved between 
> micro-batches.
> 
> - **Watermark** (30s):  Spark says: "no record older than the newest event time minus 
> 30s will come". When the watermark passes the end of an interval, the interval is 
> closed and its state is deleted. A record for a closed interval is dropped.
> 
> - **Checkpoint**: It stores the offsets Spark has read (where it stopped), the state, 
> and the watermark.
> 



5. **Look inside** (section 8): right after your check, take the three
   Spark UI screenshots the notebook asks for.
> **ANSWER:**
> - **Screenshot 1: ui-runs.png**
> ![img.png](images/ui-runs.png)
> 
> The check made two runs of the query `crash_alerts`: the first one ends 
> with FAILED (the simulated crash), the second one is the restart. The 
> ID is the same, the Run ID is new. So the restart reused the checkpoint: 
> the same query, the offsets (it continued where it stopped and did not 
> start at the end of the topic), the state (the open counts), and the 
> watermark.
> 
> 
> - **Screenshot 2: ui-delay.png**
> ![img.png](images/ui-delay-1.png)
> ![img_1.png](images/ui-delay-2.png)
> 
> The watermark gap is about 30s: the watermark is always 30s behind the 
> newest event time. In the example with `append` mode, the gap is the 
> reason for the delay of the alerts, because Spark waits for it. In my 
> query, the gap does not delay the alerts. In `update` mode Spark does 
> not wait for the watermark. The delay of an alert is only the time 
> until the next micro-batch ends, which is the batch duration (a few 
> seconds). The watermark only decides how long the state stays.
> 
> 
> - **Screenshot 3: ui-state.png**
> ![img.png](images/ui-state-1.png)
> ![img_1.png](images/ui-state-2.png)
> 
>   - What the query keeps: the counts of all intervals that are still open 
> (the last interval and the 30s of the watermark). That is more state 
> than in the example, because the watermark is longer. 
> 
>   - What the query loses: the late rows dropped by the watermark. With a 
> watermark of 30s and records late by at most 30s, this number should 
> be (almost) 0. In the example (5s) it should be much higher, because 
> most late records are older than 5s.



> **Which architecture of Exercise 7 does the checkpoint behave like?** 
> 
> Like A (state file). Spark writes the output first and notes the micro-batch in the 
> checkpoint afterwards. If the query stops in between (the crash point of the check), 
> the micro-batch is written again after the restart. That gives repeats: the same 
> duplicates we saw in Exercise 7 with a state file. So the readers must remove them, 
> like in C (remove duplicates when reading). Nothing is lost.
> 

> **What did it ignore?**
> - **Updates**: a new count for a problem that was already paged. B sends them on purpose 
> (output mode update: a new version when the count changes, for example when a late 
> crash arrives). 
> - **Repeats**: the same message again after the restart. The micro-batch was written, the 
> query stopped before the checkpoint, and Spark wrote it again.
> 
> ![img.png](images/part1_5.png)
> 

> **Why does B produce them?** 
> 
> Because B writes early and corrects later, there are several messages for one problem. 
> And Spark writes with "at least once", so after a crash some messages come twice.
> 

> **What would the on-call engineer get without its if?** 
> 
> One page for every message instead of one per problem: the first alert, then one more 
> for each update and each repeat. The same problem would wake the engineer many times. 
> In the checker, the page time would also be the time of the last version of the count, 
> so the delay would be as long as in the architecture that waits.
> 

> **The output of `check_all`.**
> ![img.png](images/part1_5.1.png)
> 
> Both teams are served. The on-call engineer gets p95 = 18.4s (limit 20s),
> and 100% of the report rows are correct (limit 99%). 
>
> The 822 messages became 649 pages, because the pager ignored 132 updates 
> and 41 repeats. The repeats are the proof of the simulated crash, 
> and nothing was lost.

The notebook uses Spark. You may use another technology if it meets the
same goal: alerts in the topic `crash_alerts` (see `write_alerts` in the
notebook for the format) and, for C, a report that `ops_report()` returns.

In `Exc_8/solution/README.md`, explain:

1. **Your decision:** which architecture, why, and what it costs: which
   team waits, what every reader of `crash_alerts` must do, or whether the
   alerts and the report can disagree.
2. **Your query in Spark:** how it runs (micro-batches, state, watermark,
   checkpoint), with your three screenshots as evidence: why is your alert
   delay what it is, what does the query keep and lose, and what did the
   restart reuse? Which architecture of Exercise 7 does the checkpoint
   behave like?
3. **The pager:** what did it ignore in your run, and why does your
   architecture produce those messages? What would the on-call engineer
   get without its `if`?
4. **The output of `check_all`.**

Add your notebook as `Exc_8/solution/exercise8.ipynb` and the screenshots
as `ui-runs.png`, `ui-delay.png` and `ui-state.png`. Be ready to present
your solution in about 5 minutes in the next exercise session (03.12.2026).

## Submission

Push `Exc_8/solution/` to your fork and add the link to the Moodle
submission. **Deadline: 02.12.2026, 18:00.**

<details>
<summary>Troubleshooting</summary>

- **Container name already in use / port already allocated:** the containers
  of Exercise 7 are still running: `docker compose down` in that folder.
- **`No module named ...` or `Failed to find data source: kafka`:** check
  your internet connection, restart the kernel and run the cells again.
- **`check_all` says "Your query failed":** read the error below it (often a
  typo in `start_query()`), fix it and run the cell again.
- **The times look one hour off:** they are in UTC.
- **The Spark UI is empty or not reachable:** it exists only while the
  notebook's kernel runs. After a kernel restart, run `check_all` again. If
  another notebook holds port 4040, the UI is at <http://localhost:4041>.
- **Clean up:** `docker compose down` removes the containers and the topics.

</details>

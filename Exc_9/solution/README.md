# Exercise 9: The dashboard, on demand

Exercise 7 copied the topic `logs` into a lake, run after run. Exercise 8 computed one question, the crash
report, in advance and pushed alerts. Now the operations team wants a **dashboard they can ask**: Apache
Pinot, a real-time OLAP database, reads the topic itself (no job in between) and computes each answer when
a screen asks for it (*pull*).

| | Exercise 7 (batch) | Exercise 8 (stream) | Exercise 9 (real-time OLAP) |
|---|---|---|---|
| Computes | when the job runs | in advance, per micro-batch (push) | when someone asks (pull) |
| Remembers where it stopped | your choice: state file, lake, ... | Spark's checkpoint | in Pinot's segments |
| Late records | in the next run | wait for them (watermark) | counted at the next query |
| Question | is every record there exactly once? | when is an interval complete? | **where should the work happen?** |

The dashboard has two panels and is open on **50 screens that refresh every 5 s** (10 refreshes per second):

- **crash report**: users with more than 2 severe crashes in a 10-second interval;
- **error rate**: the number of records per 10-second interval and status.

| Requirement | |
|---|---|
| **Fast** | each panel answers in at most **100 ms** (p95), while the 50 screens refresh |
| **Scales** | each panel touches at most **1,000,000 records** per query, so it stays fast when the log grows |
| **Fresh** | a log record counts at most **5 s** after it was written (p95) |
| **Correct** | at least **99 %** of the rows of each panel right, late records included |
| **New questions** | answered from the raw records within **5 s**, without changing a table |

No extra hardware: Pinot gets 2 CPU cores on every laptop (`docker-compose.yml`).

*p95* (95th percentile): 95 % of the answers are faster, the slowest 5 % may take longer.

**Your task:** design where Pinot does the work of each panel, implement it in a few lines, and show with
`check_all` what the dashboard gets.

## Part 0: setup

Stop the containers of Exercise 8 (`docker compose down` in that folder). Then, in this folder (only Pinot
is new, ~1.5 GB):

```bash
docker compose --profile generator pull
docker compose up -d

docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --create --topic logs --partitions 4 --replication-factor 1

docker compose run --rm generator
```

The generator writes 2,000,000 log records. Open <http://localhost:8888/?token=lab> and the notebook
`work/exercise9.ipynb`. The **Pinot UI** is at <http://localhost:9000>, Kafka UI at <http://localhost:8080>.
Docker needs at least 6 GB of memory.

## Part 1

1. **Run the example** (sections 1-3 of the notebook: the table that reads the topic, the two panels as
   SQL, the raw records without any index; `check_all`, ~3 minutes, with the Pinot UI open). Which
   requirements are not met? Look at *SCALES*: does each panel spend its work on **finding** rows or on
   **counting** them?
> **ANSWER:**
>
> The example is one table (`logs`) with the raw records and no index. Both panels are SQL queries that 
> Pinot computes every time a screen asks, over all records (more than 2 million). 
> 
> - **Fast**: Not met. Alone, the crash report needs almost 3s and the error rate 123 ms.
> With the 50 screens (10 refreshes per second) the queries piled up: 81 of 81 crash report answers and
> 76 of 81 error rate answers took more than 5s, so the check stopped the screens after 8s of 45s.
> The crash report is the heavy panel: it uses the 2 CPU cores and slows down the error rate too.
> - **Scales**: Not met. Each query touches about 2 million records. The limit is 1 million. 
>   - The crash report touches 2,039,996 records. 2,033,456 values scanned to find the rows and only 
>   6,540 records read. Almost all of its work is finding. 
>   - The error rate touches 2,000,000 records. It has no `WHERE`, so it finds nothing (0 values scanned) 
>   and spends all its work on reading and counting every record.
> - **Fresh**: Not met. p50 = 0.0 s means that half of the measurements were up to date. 
> p95 = 8.0 s means that the slowest 5% showed data that was 8s old or more. The limit is 5s,
> so it is not met. I think the slow queries use the CPU and Pinot reads the new records late.
> - **Correct**: Met. 150 of 150 and 15 of 15 rows. Pinot computes the panel when it is asked, 
> so a late record is just one more row. It is counted by the next query, with no watermark. 
> - **New questions**: Met. 35 ms and 2,365 ms (the limit is 5s). The table logs keeps all 
> the raw records.


2. **Design** (sections 4-5 of the notebook): for each panel, decide where its work should happen (when a
   screen asks or when a record arrives; in `logs` or in a new table) and which Pinot features do it. Section 4
   is the toolbox: indexes, ingestion transforms, a star-tree index, a rollup table, each with what it costs.
   The lecture slides "Where does the work happen?" and "Precomputing pays when many rows become few" help.
   One design for both panels or one per panel: your call. Stuck? Section 5 has hints.
> **ANSWER:**
> 
> One table `logs` with the raw records, and a different feature for each panel.
> - Why a different feature? 
>   - The crash report has a finding problem: it scans about 2 million values to find a 
>   few thousand rows. 
>   - The error rate has a counting problem: it reads and counts every record. 
> - Where should the work happen? 
>   - Crash report: the rule "is it a severe crash?" is decided once, at write time 
>   (a transform). An index finds the rows at query time. 
>   - Error rate: the counts are added up in advance, at write time (when a segment 
>   is sealed). 
> - Which Pinot features do it? 
>   - Crash report: `TRANSFORMS (severe_crash, interval_start) + INVERTED_INDEX` on 
>   `severe_crash` (and on user_id, for the new question about one user). 
>   - Error rate: `TRANSFORMS (interval_start) + STAR_TREE`. I used the star-tree of 
>   the toolbox, which has four columns (`interval_start, status, severe_crash, user_id`).
>   The error rate uses the first two.


3. **Implement** it (section 5): your tables and the two queries.
> **ANSWER:**

```python

schema = copy.deepcopy(SCHEMA)

schema["dimensionFieldSpecs"] += [INTERVAL_START, SEVERE_CRASH]   # two columns, computed when Pinot reads a record

logs = realtime_table(schema)

logs["ingestionConfig"] = {"transformConfigs": TRANSFORMS}       # write time: interval_start and severe_crash

# crash report: an inverted index finds the severe crashes (severe_crash = 1) without scanning every record.
logs["tableIndexConfig"]["invertedIndexColumns"] = ["severe_crash", "user_id"]

# error rate: counts added up in advance for every interval and status, when a segment is sealed
logs["tableIndexConfig"]["starTreeIndexConfigs"] = [STAR_TREE]

TABLES = [(schema, logs)]

CRASH_REPORT = """
SELECT interval_start, user_id, COUNT(*) AS crash_count
FROM logs
WHERE severe_crash = 1
GROUP BY interval_start, user_id
HAVING COUNT(*) > 2
LIMIT 100000"""

ERROR_RATE = """
SELECT interval_start, status, COUNT(*) AS records
FROM logs
GROUP BY interval_start, status
LIMIT 100000"""

```

4. **Check** it (section 6): `check_all(TABLES, CRASH_REPORT, ERROR_RATE)`.
> **ANSWER:**
>
> ![img.png](images/img1.png)
> 
> Every requirement is met.
> - In the example the 50 screens made the queries pile up, and the check stopped 
> them after 8s. With my design all 450 refreshes (45s) ran. 
> - Fresh is also better because the queries are cheap: Pinot has free CPU to read 
> the new records.
> - Correct stays at 100%: both queries count the late records, because Pinot 
> computes the panel when it is asked.

5. **Look inside** (section 7): take the three screenshots of the Pinot UI the notebook asks for.
> **ANSWER:**
>
> - **ui-stats** (query console):
> ![img.png](images/ui-stats.png)
>   - My design: timeUsedMs (10), numDocsScanned (records read) (240210),
>   numEntriesScannedInFilter (values scanned to find the rows) (0), 
>   numEntriesScannedPostFilter (values read to aggregate) (480630).
>   - Example's version: timeUsedMs (2042), numDocsScanned (2240000),
>   numEntriesScannedInFilter (0), numEntriesScannedPostFilter (4480000).
> 
> What it means:
> - About 9 times less work. My design reads 240,210 records (10.7 % of the table) 
> instead of all 2,240,000, and 480,630 values instead of 4,480,000. 
> - The filter value is 0 in both, because this panel has no WHERE: it finds nothing, 
> it only counts. That is why its improvement comes from the star-tree (counting in 
> advance) and not from an index. 
> - About the time: 10 ms against 2,042 ms is a single run in the console, so I do not 
> trust it as much as the work numbers. The check_all times (alone: 15 ms against 
> 123 ms) are more reliable.
> 

> - **ui-plan** (query console): 
> ![img.png](images/ui-plan.png)
> 
> What it means:
> - The operator that does the work is the star-tree (`FILTER_STARTREE_INDEX`). The 
> plan reads the count `count__*` that was already added up when the segment was 
> sealed. It does not read and count every record. In the example, the lowest 
> operator would be a full scan of all records (I did not run the plan of the 
> example). The plan says 20 segments: I think these are the sealed ones, because 
> they are the only ones that have a star-tree; the 4 consuming segments are not in 
> the picture.
> 

> - **ui-segment** (cluster manager):
> ![img.png](images/ui-segment.png)
> 
> What it means:
> - This is where Pinot remembers how far it has read the topic: in the segments. 
> Each segment stores the Kafka offsets of its records. The next segment of 
> partition 0 starts at offset 100,000, and so on. There is no consumer group and 
> no state file. After a restart, Pinot continues after the last sealed segment 
> and reads the consuming part again.

You may use another technology if it meets the same requirements (`check_all` measures Pinot: explain how
you measured yours).

In `Exc_9/solution/README.md`, explain:

1. **Your design:** for each panel, where its work happens and which Pinot features do it, and why. **One
   alternative you rejected**, and why (a measurement if you tried it, an argument if not). What it costs:
   what your tables store, and what you would have to change if the operations team wanted a new panel next
   month (for example crashes of *any* severity).
2. **Inside Pinot**, with your three screenshots: how much less work does your faster panel do than the
   example's, and which operator of the plan does it? Where does Pinot remember how far it has read the
   topic (which architecture of Exercise 7 is that)? Why are late records counted without a watermark, and
   what does that cost compared with Exercise 8?
3. **The output of `check_all`.**

Add your notebook as `Exc_9/solution/exercise9.ipynb` and the screenshots as `ui-stats.png`, `images/ui-plan.png`
and `images/ui-segment.png`. Be ready to present your solution in about 5 minutes in our next session
(21.01.2027).

## Submission

Push `Exc_9/solution/` to your fork and add the link to the Moodle submission. **Deadline: 16.12.2026, 18:00.**

<details>
<summary>Troubleshooting</summary>

- **Container name already in use / port already allocated:** the containers of Exercise 8 (or of another
  exercise) are still running: `docker compose down` in that folder.
- **The topic has 1 partition:** the generator ran before the topic was created. Delete it
  (`docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic logs`) and repeat
  Part 0.
- **`pinot` stays `unhealthy` or restarts, or `check_all` waits for minutes:** Docker is short of memory.
  Give it at least 6 GB and stop other containers.
- **`Pinot rejected the table config ...`:** the message says what is wrong (often a column that is not in
  the schema, or a typo in a key). Fix it and run the cell again; nothing else changed.
- **`CRASH_REPORT failed in Pinot`:** usually a typo in the SQL or a column the table does not have. Try the
  query with `sql(CRASH_REPORT)` first.
- **The times look one hour off:** they are in UTC.
- **Clean up:** `docker compose down` removes the containers, the topic and the tables.

</details>

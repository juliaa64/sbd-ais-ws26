# Exercise 9: The dashboard, on demand

Apache Pinot reads the log records of the topic `logs` itself and answers SQL queries on them. The operations
team wants a dashboard with two panels, open on 50 screens that refresh every 5 seconds (10 refreshes per second):

- **crash report**: the users with more than 2 severe crashes in a 10-second interval (Exercises 7 and 8);
- **error rate**: the number of records per 10-second interval and status (Info, Warning, Failure).

| Requirement | |
|---|---|
| **Fast** | each panel answers in at most **100 ms** (p95), while the 50 screens refresh |
| **Scales** | each panel touches at most **1,000,000 records** per query, so it stays fast when the log grows |
| **Fresh** | a log record counts on the dashboard at most **5 s** after it was written (p95) |
| **Correct** | at least **99 %** of the rows of each panel right, late records included |
| **New questions** | answered from the table `logs` within **5 s**, without changing a table |

No extra hardware: Pinot gets 2 CPU cores on every laptop (see `docker-compose.yml`), so everybody measures on
the same machine.

All the Pinot code is in this notebook: the schema, the table, the queries (sections 1-2) and a toolbox of
Pinot features (section 4). `tools/pinotlib.py` is only the test bench: it creates your tables, writes live
records, plays the 50 screens and checks what they get. You design where Pinot does the work of each panel,
write the tables and the two queries (section 5), check them (section 6) and look inside Pinot (section 7).
Save your final version of this notebook into your `solution/` folder.

**Keep the Pinot UI open while you work: <http://localhost:9000>.** *Query Console* runs any SQL and shows how
much work each query did; *Tables* shows the tables and their segments.


```python
import sys; sys.path.append("/home/jovyan/tools")
from pinotlib import check_all, create_tables, sql, explain, segments, produce    # the test bench
import copy
```

## 1. Pinot reads the topic itself

There is no job between Kafka and Pinot: a **REALTIME table** is a Kafka consumer. For each of the 4 partitions
of `logs`, Pinot fills a **consuming segment** in memory; its records can be queried at once. Every 100,000
records it **seals** the segment: writes it to disk in its final, compact form and starts a new one. Inverted
and text indexes are kept up to date in the consuming segment too; a star-tree is built only when a segment
is sealed.

Where did Pinot stop reading? Each segment stores the Kafka offsets of the records it holds (`segments()` in
section 3 shows them). Pinot uses no consumer group: after a restart it continues after the last sealed segment
and reads the consuming part again.

A **schema** names the columns; the **table config** says where the records come from and how to store them.


```python
SCHEMA = {                                             # the columns of a log record (the JSON of the generator)
    "schemaName": "logs",
    "dimensionFieldSpecs": [
        {"name": "status", "dataType": "STRING"},         # Info, Warning, Failure
        {"name": "severity", "dataType": "STRING"},       # Low, Medium, High, Critical (failures are High or Critical)
        {"name": "source_ip", "dataType": "STRING"},
        {"name": "user_id", "dataType": "STRING"},
        {"name": "content", "dataType": "STRING"}],       # 20 words; some mention a crash
    "dateTimeFieldSpecs": [
        {"name": "timestamp", "dataType": "LONG", "format": "1:MILLISECONDS:EPOCH", "granularity": "1:MILLISECONDS"}],
}

def realtime_table(schema, time_column="timestamp"):
    """A table (named like its schema) that reads the topic `logs`, from the first record on."""
    return {
        "tableName": schema["schemaName"],
        "tableType": "REALTIME",
        "segmentsConfig": {"timeColumnName": time_column, "replicasPerPartition": "1"},
        "tenants": {},
        "tableIndexConfig": {
            "loadMode": "MMAP",
            "streamConfigs": {
                "streamType": "kafka",
                "stream.kafka.topic.name": "logs",
                "stream.kafka.broker.list": "kafka:29092",
                "stream.kafka.consumer.type": "lowlevel",           # Pinot reads each partition itself
                "stream.kafka.consumer.factory.class.name":
                    "org.apache.pinot.plugin.stream.kafka30.KafkaConsumerFactory",
                "stream.kafka.decoder.class.name":
                    "org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder",
                "stream.kafka.consumer.prop.auto.offset.reset": "smallest",   # a new table reads the whole topic
                "realtime.segment.flush.threshold.segment.rows": "100000",  # seal a segment every 100,000 records
                "realtime.segment.flush.threshold.time": "24h"}},
        "metadata": {}}
```

## 2. The dashboard: computed when asked (pull)

Each panel is one SQL query that Pinot computes **when a screen asks**, over every record it has read so far.
A late record is simply one more row: the next query counts it in its interval. No watermark, no state to
finalize, unlike the stream of Exercise 8. The price: every refresh of every screen computes the panel again.

`check_all` reads the columns of each query by position: **interval start (ms), user or status, a count**.
Keep the `LIMIT`: without it Pinot returns only 10 rows.


```python
CRASH_REPORT = """
SELECT FLOOR("timestamp" / 10000) * 10000 AS interval_start, user_id, COUNT(*) AS crash_count
FROM logs
WHERE REGEXP_LIKE(content, '(?i)crash') AND severity IN ('High', 'Critical')
GROUP BY interval_start, user_id
HAVING COUNT(*) > 2
LIMIT 100000"""

ERROR_RATE = """
SELECT FLOOR("timestamp" / 10000) * 10000 AS interval_start, status, COUNT(*) AS records
FROM logs
GROUP BY interval_start, status
LIMIT 100000"""

EXAMPLE_CRASH_REPORT, EXAMPLE_ERROR_RATE = CRASH_REPORT, ERROR_RATE
```

## 3. The example: the raw records, no index

One table, `logs`, with the records as they come, no index. `check_all`:

1. replaces all tables in Pinot by yours and waits until they have read the topic (the 2,000,000 records of
   Part 0, and the records of earlier checks);
2. writes 1 minute of live records (2,000 per second, 5 % of them late by up to 30 s), and meanwhile plays the
   50 screens: 10 refreshes per second, each runs both panels;
3. compares the dashboard with the truth, asks two new questions and prints the result.

It takes about 3 minutes. While it runs, open the Pinot UI: *Tables → logs_REALTIME* shows the segments
filling up. If the screens cannot keep up, `check_all` stops them early (otherwise a slow laptop would be busy
for minutes).


```python
EXAMPLE = [(SCHEMA, realtime_table(SCHEMA))]
check_all(EXAMPLE, CRASH_REPORT, ERROR_RATE)
```

    tables logs created; Pinot reads the topic `logs` (2,000,000 records) into them
      ...   0 s  records read: logs: starting
      ...  16 s  records read: logs: 400,000
      ...  32 s  records read: logs: 400,000
      ...  47 s  records read: logs: 800,000
      ...  63 s  records read: logs: 1,200,000
      ...  79 s  records read: logs: 1,600,000
      ... all of the topic read after 92 s
      118 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
      131 s  the dashboard cannot keep up (queries pile up): load stopped after 8 s; waiting for the queries still running
      179 s  120,000 live records written (6,019 late); waiting until Pinot has read them
    
    THE CHECK: Pinot read the topic (2,000,000 records before the check) into logs in 92 s;
               then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
               while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
    THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
               150 problems (crash report) and 15 rows (error rate).
    
    FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
      crash report: time per answer, 50 screens refreshing      p50 5,000 ms · p95 5,000 ms       NOT MET
        time per answer alone (one query, nothing else running) 2,931 ms
        answers that failed or took over 5 s                    81 of 81
      error rate: time per answer, 50 screens refreshing        p50 5,000 ms · p95 5,000 ms       NOT MET
        time per answer alone (one query, nothing else running) 123 ms
        answers that failed or took over 5 s                    76 of 81
        the screens stopped after 8 s of 45 s                   queries piled up
    
    SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
            so that it stays fast when the log grows
      crash report: records touched per query                   2,039,996                         NOT MET
        values scanned to find the rows (filter)                2,033,456
        records read (the rows found)                           6,540
        values read to count them (aggregate)                   13,080
      error rate: records touched per query                     2,000,000                         NOT MET
        values scanned to find the rows (filter)                0
        records read (the rows found)                           2,000,000
        values read to count them (aggregate)                   4,000,000
    
    FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
      delay until a live record counts (error rate)             p50 0.0 s · p95 8.0 s             NOT MET
    
    CORRECT: at least 99 % of the rows of each panel right, late records included
      crash report: rows right                                  150 of 150 (100.0 %)              MET
      error rate: rows right                                    15 of 15 (100.0 %)                MET
    
    NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
      what happened to one user? (their last 20 failures)       35 ms                             MET
      which IP addresses caused the most vulnerability alerts?  2,365 ms                          MET
    
    COST: what the tables store
      logs: rows                                                2,120,000
      logs: size of its sealed segments                         406 MB
    
    RESULT: NOT fast · NOT scales · NOT fresh · correct · new questions answered



```python
segments("logs")
# Each sealed segment holds a fixed range of Kafka offsets of one partition; the consuming ones grow.
# Where does Pinot keep how far it has read the topic? Which architecture of Exercise 7 is that?
```

    segment                                        records   Kafka offsets (partition: from - to)   state
    logs__0__0__20261203T1155Z                      100000   0: 0 - 100000                          sealed (on disk, final)
    logs__0__1__20261203T1155Z                      100000   0: 100000 - 200000                     sealed (on disk, final)
    logs__0__2__20261203T1156Z                      100000   0: 200000 - 300000                     sealed (on disk, final)
    logs__0__3__20261203T1156Z                      100000   0: 300000 - 400000                     sealed (on disk, final)
    logs__0__4__20261203T1156Z                      100000   0: 400000 - 500000                     sealed (on disk, final)
    logs__0__5__20261203T1156Z                       88436   0: 500000 - ...                        consuming (in memory, queryable, still growing)
    logs__1__0__20261203T1155Z                      100000   1: 0 - 100000                          sealed (on disk, final)
    logs__1__1__20261203T1155Z                      100000   1: 100000 - 200000                     sealed (on disk, final)
    logs__1__2__20261203T1156Z                      100000   1: 200000 - 300000                     sealed (on disk, final)
    logs__1__3__20261203T1156Z                      100000   1: 300000 - 400000                     sealed (on disk, final)
    logs__1__4__20261203T1156Z                       77578   1: 400000 - ...                        consuming (in memory, queryable, still growing)
    logs__2__0__20261203T1155Z                      100000   2: 0 - 100000                          sealed (on disk, final)
    logs__2__1__20261203T1155Z                      100000   2: 100000 - 200000                     sealed (on disk, final)
    logs__2__2__20261203T1156Z                      100000   2: 200000 - 300000                     sealed (on disk, final)
    logs__2__3__20261203T1156Z                      100000   2: 300000 - 400000                     sealed (on disk, final)
    logs__2__4__20261203T1156Z                      100000   2: 400000 - 500000                     sealed (on disk, final)
    logs__2__5__20261203T1157Z                       29441   2: 500000 - ...                        consuming (in memory, queryable, still growing)
    logs__3__0__20261203T1155Z                      100000   3: 0 - 100000                          sealed (on disk, final)
    logs__3__1__20261203T1155Z                      100000   3: 100000 - 200000                     sealed (on disk, final)
    logs__3__2__20261203T1156Z                      100000   3: 200000 - 300000                     sealed (on disk, final)
    logs__3__3__20261203T1156Z                      100000   3: 300000 - 400000                     sealed (on disk, final)
    logs__3__4__20261203T1156Z                      100000   3: 400000 - 500000                     sealed (on disk, final)
    logs__3__5__20261203T1157Z                       24545   3: 500000 - ...                        consuming (in memory, queryable, still growing)


## 4. The toolbox: where Pinot can do the work

Look at *SCALES* in the example's output: how much of the log each panel touches per query. Each panel does two
kinds of work:

- **find** the rows it needs (*values scanned to find the rows*);
- **read and count** them (*records read*, *values read to count them*).

Each feature below moves one kind of work, either to a cheaper place at **query time** or to **write time**
(when Pinot reads a record from Kafka). The blocks in the next cell are complete and tested: copy what your
design needs, and use the expressions as they are.

| Feature | What it does | Makes cheaper | Work happens | Costs | Lecture slide |
|---|---|---|---|---|---|
| **Inverted index** (`INVERTED_INDEX`) | lists, for each value of a column, the rows that have it | finding rows by `=` / `IN` | query time (index kept up to date at write time) | memory, disk, ingestion work | What an index can and cannot do |
| **Text index** (`TEXT_INDEX` + `RAW_CONTENT`) | lists, for each word, the rows that contain it | finding rows by a word: `TEXT_MATCH(content, 'crash')` | query time | a Lucene index per segment; matches words: 'crash' finds 'Crash' but not 'crashed' ('crash*' would) | What an index can and cannot do |
| **Ingestion transforms** (`TRANSFORMS`) | computes a column once per record when Pinot reads it (`interval_start`, `severe_crash`) | filtering and grouping on a simple column instead of an expression | write time | the rule is fixed: records read before a change keep the old value | Where does the work happen? |
| **Star-tree index** (`STAR_TREE`) | stores counts already added up for every combination of its columns | counting many records | write time, when a segment is sealed | the newest (consuming) segments are still read record by record; only queries on its columns use it | Precomputing pays when many rows become few |
| **Rollup table** (`ROLLUP_SCHEMA`, `ROLLUP_INGESTION`) | a second table on the same topic that stores one row per group with a count, not the records | counting many records | write time, as records arrive | the raw records are not in it (keep `logs`); Pinot reads the topic twice | No materialized views in Pinot: what instead? |

`content` is stored as it is (`RAW_CONTENT`) when it gets a text index: a dictionary of almost unique sentences
would only cost space. Pinot has no materialized views: the star-tree and the rollup table are what it offers
instead.


```python
# Inverted index: add to the table's "tableIndexConfig"
INVERTED_INDEX = {"invertedIndexColumns": ["severity", "status", "user_id"]}   # value -> the rows that have it

# Text index on content: add RAW_CONTENT to "tableIndexConfig" and TEXT_INDEX as the table's "fieldConfigList";
# query it with TEXT_MATCH(content, 'crash')
RAW_CONTENT = {"noDictionaryColumns": ["content"]}                              # store content as it is
TEXT_INDEX = [{"name": "content", "encodingType": "RAW", "indexTypes": ["TEXT"]}]   # word -> the rows with it

# Ingestion transforms: two columns computed from each record when Pinot reads it (use the expressions as they
# are). Add the columns to the schema's "dimensionFieldSpecs" and the transforms as the table's
# "ingestionConfig": {"transformConfigs": TRANSFORMS}
INTERVAL_START = {"name": "interval_start", "dataType": "LONG"}    # the start of the record's 10-second interval
SEVERE_CRASH = {"name": "severe_crash", "dataType": "INT"}         # 1 for a severe crash, else 0
TRANSFORMS = [
    {"columnName": "interval_start", "transformFunction": 'round("timestamp", 10000)'},   # rounds down
    {"columnName": "severe_crash", "transformFunction":
        "CASE WHEN regexp_like(content, '(?i)crash') AND regexp_like(severity, '^(High|Critical)$') "
        "THEN 1 ELSE 0 END"},
]

# Star-tree index (needs the transformed columns): add to "tableIndexConfig" as "starTreeIndexConfigs": [STAR_TREE].
# COUNT(*) added up in advance for every combination of these columns; a query uses it when it groups and filters
# only on them (GROUP BY interval_start, not an expression on "timestamp")
STAR_TREE = {"dimensionsSplitOrder": ["interval_start", "status", "severe_crash", "user_id"],
             "skipStarNodeCreationForDimensions": [],
             "functionColumnPairs": ["COUNT__*"],
             "maxLeafRecords": 100}                # add up further while a group has over 100 records

# Rollup table: one row per interval, status and crash_user, with the number of records it stands for.
# Its table: realtime_table(ROLLUP_SCHEMA, "interval_start") with "ingestionConfig": ROLLUP_INGESTION and
# "noDictionaryColumns": ["records"] in its "tableIndexConfig" (the count must be stored as it is)
CRASH_USER = {"columnName": "crash_user", "transformFunction":           # the user, only for a severe crash
    "CASE WHEN regexp_like(content, '(?i)crash') AND regexp_like(severity, '^(High|Critical)$') "
    "THEN user_id ELSE '' END"}
ROLLUP_SCHEMA = {
    "schemaName": "logs_rollup",
    "dimensionFieldSpecs": [{"name": "status", "dataType": "STRING"},
                            {"name": "crash_user", "dataType": "STRING"}],  # '' for all other records
    "metricFieldSpecs": [{"name": "records", "dataType": "LONG"}],          # how many records the row stands for
    "dateTimeFieldSpecs": [{"name": "interval_start", "dataType": "LONG", "format": "1:MILLISECONDS:EPOCH",
                            "granularity": "10:SECONDS"}],
}
ROLLUP_INGESTION = {
    "transformConfigs": [TRANSFORMS[0], CRASH_USER],
    "aggregationConfigs": [{"columnName": "records", "aggregationFunction": "COUNT(*)"}],
}
```

## 5. Your design

Decide, **for each panel**, where its work should happen and which features of the toolbox do it. One design
for both panels or a different one per panel: your call. Write it down first (the next cell), then implement
it. Keep a table `logs` with the raw records: the new questions are asked there.

`create_tables(TABLES)` creates the tables without the check, and `sql("SELECT ...")` runs a query and shows
its work: useful to try a feature before you check the whole design.

**My design** (edit this cell; it is the start of your write-up)

- **Crash report:** its work is mostly **finding rows** · it should happen **at write time (the
  decision of "is this a severe crash") and at query time (an index finds the rows without scanning)** ·
  features: **`TRANSFORMS` (`severe_crash`, `interval_start`) + `INVERTED_INDEX` on `severe_crash`**.
- **Error rate:** its work is mostly **reading and counting every record** · it should happen **at write time**
   · features: **`TRANSFORMS` (`interval_start`) + `STAR_TREE` on `interval_start` and `status`**.
- **An alternative I rejected, and why:** the **rollup table**. Pinot would read the topic twice (the 2 cores are
  shared with the 50 screens), it stores only counts, so we still need `logs` for the new questions, and a panel
  with other columns next month would need another rollup and a new read of the topic. The star-tree lives in
  the table `logs` we keep anyway. Its price: the star-tree is built only for sealed segments, so the newest
  records are read one by one (argument, not measured).

**Stuck?** Open one hint at a time.

<details><summary>Hint 1: read the example</summary>

In *SCALES*, the crash report scans about 2 million values to **find** a few thousand rows: finding is its
expensive part. The error rate finds nothing (no `WHERE`): it **reads and counts every record**. One panel is a
search problem, the other a counting problem. Do they need the same feature?
</details>

<details><summary>Hint 2: the lecture</summary>

Slide "What an index can and cannot do": an index finds rows, it does not count them. Slide "Precomputing pays
when many rows become few": precomputed counts help when many records fall into few groups. How many groups does
each panel have per 10-second interval (users with severe crashes for the crash report, 3 statuses for the error
rate)? Which feature fits which panel?
</details>

<details><summary>Hint 3: three architectures to start from</summary>

- **A, index the raw records:** `INVERTED_INDEX`, `RAW_CONTENT` and `TEXT_INDEX` on `logs`; the crash report
  uses `TEXT_MATCH(content, 'crash')`. The work stays at query time.
- **B, precompute inside the table:** `INTERVAL_START`, `SEVERE_CRASH`, `TRANSFORMS` and `STAR_TREE` on
  `logs`; both panels group by `interval_start` (the crash report filters `severe_crash = 1`). The raw records
  stay in the table.
- **C, a rollup table:** `logs` as in the example plus `logs_rollup` (`ROLLUP_SCHEMA`, `ROLLUP_INGESTION`);
  both panels read `logs_rollup` with `SUM(records)`. The raw records are only in `logs`.

Each of them makes **one** choice for both panels; you may also choose per panel. Whatever you take, explain in
your write-up which alternative you rejected and why.
</details>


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

## 6. Check it

`check_all` prints what the dashboard got:

- **Fast**: the time per answer of each panel while the 50 screens refresh. **p50** (the median): half of the
  answers came faster; **p95**: 95 % came faster. Below it, the same panel **alone** (one query, nothing else
  running). The screens share Pinot's 2 cores: one expensive panel slows down the other.
- **Scales**: how many records one query of each panel touches: values scanned to find the rows plus records
  read. A panel that touches every record gets slower with every record the log grows by, whatever the
  machine.
- **Fresh**: how long after a live record was written it counted in the error rate.
- **Correct**: the rows of each panel compared with the truth, counted over every live record, late ones
  included.
- **New questions**: two questions nobody planned for, asked on the table `logs`.
- **Cost**: the rows each table stores and the size of its sealed segments.

The tables stay in Pinot after the check: look at them in section 7.


```python
check_all(TABLES, CRASH_REPORT, ERROR_RATE)
```

    tables logs created; Pinot reads the topic `logs` (2,120,000 records) into them
      ...   0 s  records read: logs: starting
      ...  16 s  records read: logs: 400,000
      ...  32 s  records read: logs: 800,000
      ...  48 s  records read: logs: 1,200,000
      ...  63 s  records read: logs: 1,600,000
      ...  79 s  records read: logs: 1,984,024
      ... all of the topic read after 90 s
       95 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
      145 s  450 dashboard refreshes done; waiting for the last answers
      155 s  120,000 live records written (6,018 late); waiting until Pinot has read them
    
    THE CHECK: Pinot read the topic (2,120,000 records before the check) into logs in 90 s;
               then 120,000 live records in 60 s, 6,018 of them late (by up to 30 s),
               while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
    THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
               145 problems (crash report) and 15 rows (error rate).
    
    FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
      crash report: time per answer, 50 screens refreshing      p50 22 ms · p95 49 ms             MET
        time per answer alone (one query, nothing else running) 36 ms
      error rate: time per answer, 50 screens refreshing        p50 15 ms · p95 39 ms             MET
        time per answer alone (one query, nothing else running) 15 ms
    
    SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
            so that it stays fast when the log grows
      crash report: records touched per query                   10,351                            MET
        values scanned to find the rows (filter)                0
        records read (the rows found)                           10,351
        values read to count them (aggregate)                   26,668
      error rate: records touched per query                     220,171                           MET
        values scanned to find the rows (filter)                0
        records read (the rows found)                           220,171
        values read to count them (aggregate)                   440,513
    
    FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
      delay until a live record counts (error rate)             p50 0.0 s · p95 0.6 s             MET
    
    CORRECT: at least 99 % of the rows of each panel right, late records included
      crash report: rows right                                  145 of 145 (100.0 %)              MET
      error rate: rows right                                    15 of 15 (100.0 %)                MET
    
    NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
      what happened to one user? (their last 20 failures)       14 ms                             MET
      which IP addresses caused the most vulnerability alerts?  1,464 ms                          MET
    
    COST: what the tables store
      logs: rows                                                2,240,000
      logs: size of its sealed segments                         447 MB
    
    RESULT: fast · scales · fresh · correct · new questions answered


## 7. Look inside: the Pinot UI

Right after your `check_all`, open <http://localhost:9000> and take three screenshots:

1. **Query Console**: run the panel your design made faster (copy it from section 5; if both, take the one
   that gained more). Below the result, Pinot shows its work: `timeUsedMs`, `numDocsScanned`
   (records read), `numEntriesScannedInFilter` (values scanned to find the rows),
   `numEntriesScannedPostFilter` (values read to aggregate). Run the example's version of the same panel
   (`EXAMPLE_CRASH_REPORT` or `EXAMPLE_ERROR_RATE`, printed with `print(...)`) and compare. Screenshot of yours:
   `ui-stats.png`.
2. **Query Console**: `EXPLAIN PLAN FOR` followed by the same query. Read the plan from the bottom up: which
   operator finds and counts the rows? A full scan (`FILTER_MATCH_ENTIRE_SEGMENT`, `FILTER_FULL_SCAN`), an
   index (`FILTER_INVERTED_INDEX`, `FILTER_TEXT_INDEX`), the star-tree (`STAR_TREE`) or another table?
   Screenshot: `ui-plan.png`. (`explain(query)` prints the same here.)
3. **Cluster Manager → logs_REALTIME** → click a segment in the list (a sealed one: `logs__0__0__...`). Its
   *Metadata* box holds `segment.realtime.startOffset` and `segment.realtime.endOffset`: the Kafka offsets the
   segment holds. Screenshot: `ui-segment.png`.


```python

```

# Clickstream Log Analytics Pipeline

End-to-end log pipeline on **4.0M synthetic web/API/CDN events**: S3 raw zone, PySpark ETL with data-quality quarantine, Hadoop-Streaming-style MapReduce, DynamoDB serving table, PostgreSQL query tuning, dashboard extracts.

## Honest scope
- Data is **synthetic** (`src/gen_logs.py`), with 31,898 deliberately injected bad records (malformed, null/negative latency, duplicates).
- **S3 and DynamoDB are emulated locally with `moto`** and accessed through the real `boto3` API. Timings are not AWS performance figures. Pointing `src/common.py` at real AWS needs only a changed endpoint and credentials.
- **MapReduce** is a Hadoop-Streaming-style `mapper | sort | reducer`, run locally, not on a Hadoop cluster. Cross-checked against Spark RDD and SQL.
- **Dashboard**: plotly HTML plus CSV extracts in `extracts/`, ready to load into Tableau Public or QuickSight. No Tableau/QuickSight workbook is included.

## Stages
| Stage | File | Result |
|---|---|---|
| Generate | gen_logs.py | 4,007,970 lines |
| Ingest to S3 | ingest.py | 3 objects, 101.9 MB |
| ETL (Spark) | etl.py | 3,976,072 clean rows; 31,898/31,898 bad records caught |
| MapReduce | mapper.py, reducer.py, mapreduce_job.py | matches Spark and SQL on all 48 keys |
| DynamoDB | dynamo_serving.py | 8,640 items, PK endpoint / SK hour |
| Query tuning | pg_tuning.py | see below |
| Extracts | extracts.py | CSVs + dashboard.html |

## PostgreSQL 16 tuning (median of 5 warm EXPLAIN ANALYZE runs, 3.98M rows)
Baseline: unindexed heap. Tuned: daily range partitions, composite, covering and partial indexes, materialised-view rollup.
Speedups per query are in `data/pg_result.json`; point lookup and dashboard rollup improve by orders of magnitude, scan-heavy aggregates by about 2x to 5x.

## Run
`pip install pyspark duckdb moto[server] boto3 pyarrow psycopg2-binary plotly pytest`, start `moto_server -p 5000` and PostgreSQL, then `bash run_all.sh`. Needs Java 17+.

## Optional: real AWS and Hadoop cluster
- `aws/CHECKLIST.md`: run the same boto3 code against real S3, DynamoDB and Athena.
- `hadoop/`: 3-node HDFS + YARN cluster in Docker; `run_streaming.sh` runs the same mapper/reducer via Hadoop Streaming (untested template).

## Data source and retrieval
There is no live data source. All events are synthetic, generated locally by
`src/gen_logs.py` with a fixed seed (42): 4,000,000 web, API and CDN events
over 30 days, with about 0.8% deliberately corrupted lines (malformed JSON,
null or negative latency, duplicated request ids). The generator writes the
injected bad-record count to `data/raw/_injected.json`, which is what the ETL
result is checked against. Ingest reads the local files into a moto-emulated
S3 bucket through the boto3 API; nothing is fetched from the internet and no
real AWS account is used. Pointing `src/common.py` at real AWS is documented
in `aws/CHECKLIST.md` but has not been run.

## Error handling
- The Spark ETL (`src/etl.py`) reads raw JSON in PERMISSIVE mode with a corrupt
  record column, so malformed lines are captured instead of failing the job.
- Malformed lines and rows with null or negative `latency_ms` are written to
  `data/quarantine`; valid rows are deduplicated on `request_id` and written
  as day-partitioned Parquet.
- Counts are reconciled in `data/etl_result.json` (events in, malformed,
  invalid, duplicates, clean rows), and `tests/test_pipeline.py` asserts that
  detected bad records equal the injected count and that clean plus bad equals
  events in.
- The MapReduce output is cross-checked against Spark and SQL on all 48 keys,
  and the test suite asserts those committed comparisons still hold.

## Error analysis and limitations
- Validation covers malformed JSON, latency and duplicate ids only. Other
  fields are not range-checked: an impossible status code or an unparseable
  timestamp would pass through, with the timestamp becoming null.
- Deduplication keeps an arbitrary copy of a duplicated `request_id`; there is
  no ordering rule for which copy survives.
- The mapper and reducer assume well-formed tab-separated input from the
  cleaned extract and will raise on a malformed line; they are not a second
  data-quality gate.
- CI runs the unit tests against the committed result JSON files; it does not
  rerun Spark, PostgreSQL, moto or the full 4M-event pipeline, so timings and
  counts are from the recorded local run, not re-measured in CI.
- S3 and DynamoDB are moto emulations and MapReduce is a local
  mapper-sort-reducer, so no figure here is an AWS or Hadoop cluster result.
  The Hadoop Docker template in `hadoop/` is untested.

## How to run and test
```bash
pip install pytest
pytest -q                  # checks committed results plus a mapper/reducer round trip
```
The full pipeline additionally needs `pyspark duckdb moto[server] boto3
pyarrow psycopg2-binary plotly`, Java 17+, a moto server on port 5000 and a
local PostgreSQL, then `bash run_all.sh` (see Run above).

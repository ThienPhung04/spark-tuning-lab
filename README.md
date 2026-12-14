# Spark Tuning Lab

A reproducible performance-tuning lab I put together using synthetic, intentionally skewed payment data. It has two parts:
- **Local SQLite:** tests selective access with a composite covering index.
- **Optional Spark:** compares sort-merge vs. broadcast joins, and regular vs. salted two-stage aggregation.

Every run verifies that all query variants return the exact same rows before reporting timings — nothing is assumed to be faster without measuring.

## Quick start (no Docker)

Requires Python 3.10+. Run from the repo root:

```sh
python -m spark_tuning generate --rows 100000
python -m spark_tuning local --repeats 5
python -m pip install -e ".[dev]"
python -m pytest -q
```

Check `work/local-report.json` for the query plan, row count/total verification, median and per-run timings, and index build cost. The generator uses a fixed seed so runs are repeatable, and regenerating overwrites the synthetic CSVs. Note that the local experiment runs on in-memory SQLite, not Spark.

## Spark experiment (optional)

You can run this with Docker Desktop (Linux containers; the first build needs internet), or locally with Python 3.11/3.12 + Java 17 by installing `.[spark,dev]` and running `python -m spark_tuning spark`.

```sh
docker compose build
docker compose run --rm lab python -m spark_tuning generate --rows 100000
# Bump to 1M rows only after the 100k run works cleanly.
docker compose run --rm lab python -m spark_tuning spark --repeats 3 --partitions 8
docker compose run --rm lab python -m pytest -q
```

Results are written to `work/spark-report.json`. A few things to keep in mind about how the Spark run is set up:
- It caches both inputs, disables AQE and auto-broadcast so each join/aggregation strategy is isolated, and runs on 2 local workers.
- Timings cover collecting the small grouped output, not data generation or cache warmup. Execution plans are pulled from Spark's JVM diagnostic interface.
- Salted aggregation adds an extra stage, so it isn't always faster (especially since Spark already does partial aggregation). And never force a broadcast join without checking the actual dimension size first.
- This lab doesn't measure cluster-wide cost or guarantee speedups. For real production benchmarks, you'd also want to track shuffle bytes, spill, task duration skew, input scale, cache state, and randomize the run order.

All amounts are integer VND with no PII, and roughly 70% of payments hit `merchant 0` to simulate heavy skew. See `HUONG_DAN_INTERVIEW.md` for a walkthrough and interview prep notes.

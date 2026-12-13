# Real-Time Data Pipeline

[![Pipeline tests](https://github.com/DanielBurnick/Real-Time-Data-Pipeline/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/DanielBurnick/Real-Time-Data-Pipeline/actions/workflows/tests.yml)

**Release 1.0.1 | AI-assisted engineering portfolio**

A standalone Python engineering portfolio project demonstrating reliable processing of synthetic streaming events, five-second OHLCV aggregation, and transactional recovery. Built as an AI-assisted demonstration separate from the proprietary Market Intelligence Platform.

## Quick start

Requires Python 3.10+; no third-party dependencies or API keys.

```bash
python main.py
```

Double-click `start_windows.bat` on Windows, or use the command above. The server binds only to `127.0.0.1`. It tries port 8765 first and automatically selects a free local port if that port is reserved or occupied. Open the **Dashboard:** URL printed in the terminal if your browser does not open automatically. The stream starts paused. Click **Start stream**, adjust the target rate, and watch the measured metrics and latest bars. Click **Simulate failure** while running, then **Recover** to resume from the durable cursor. Pause or press Ctrl+C in the terminal to stop. A subsequent launch against the same database resumes at the saved offset when you click Start.

```bash
python main.py --symbols 100 --rate 5000 --db data/stress.sqlite3
```

To choose a known port or request an OS-assigned free port explicitly:

```bash
python main.py --port 18765
python main.py --port 0
```

An explicitly requested busy port reports an error rather than silently changing it.

The pacing target is adjustable from 10 to 20,000 source records/sec (rounded down to a multiple of ten by batch pacing). Actual throughput depends on hardware and workload. Source event timestamps are deterministic synthetic time (1,000 records per simulated second), not wall-clock timestamps. Changing pacing does not alter the source sequence. Use a new database for a different symbol count. Run only one dashboard writer per database.

## Architecture

```mermaid
flowchart TD
    A[Deterministic synthetic source] --> B[Transactional ingestion]
    B --> C[Unique event IDs]
    C --> D[Event-time aggregation]
    D --> E[SQLite OHLCV bars]
    B --> F[Durable source checkpoint]
    C --> G[SQLite raw events]
    E --> H[Local browser dashboard]
    F --> H
    F -. Replay after failure .-> A
```

- **Replayable source:** deterministic events, duplicate records and intentionally late arrivals.
- **Event-time bars:** five-second UTC buckets; open and close determined by timestamp and event ID, not arrival order. Prices use integer cents. Late events revise provisional bars.
- **Atomic persistence:** raw event inserts, bar updates and the source cursor commit in one SQLite transaction (WAL, synchronous FULL).
- **Duplicate rejection:** unique event IDs prevent repeated events from increasing volume or counts.
- **Recovery:** injected exceptions roll back partially processed batches; reconnecting reads the last committed source cursor and regenerates uncommitted records.
- **Observability:** estimated paced throughput, batch duration, counters, and latest bars. The dashboard estimates throughput using batch processing time and intended pacing; it does not include all OS scheduling overhead. The unpaced benchmark measures wall-clock elapsed time. Session failure/recovery counters reset on process restart; event counters persist.

## Tests

```bash
python -m unittest discover -s tests -v
```

Tests cover OHLCV ordering and ties, duplicates, late arrivals against an independent reference calculation, transaction rollback, configuration validation, recovered versus uninterrupted database contents, port fallback, explicit-port error behavior, and HTTP-level controls with actual process termination/relaunch and resumed ingestion. The nine tests can run locally or via the included GitHub Actions workflow (Python 3.10 and 3.13 on Linux and Windows). The workflow is configured but has not yet run on GitHub.

## Benchmark

```bash
python benchmark.py --events 100000 --symbols 50 --batch 1000
```

The benchmark runs unpaced against a temporary database and prints measured records/sec, batch durations and reconciliation counts. Unlike the dashboard, it does not enforce a real-time pacing target. Results are hardware-dependent; no throughput guarantee is implied.

### Measured Windows benchmarks

Recorded on the developer's Windows 11 desktop on December 13, 2026, using Python 3.13.13, 100 synthetic symbols and batches of 1,000 records. These are single-run measurements from the original release; the ingestion and benchmark code are unchanged in 1.0.1.

```bash
python benchmark.py --events 1000000 --symbols 100 --batch 1000
python benchmark.py --events 10000000 --symbols 100 --batch 1000
```

| Metric | 1 million records | 10 million records |
|---|---:|---:|
| Source records | 1,000,000 | 10,000,000 |
| Elapsed time (s) | 4.501 | 46.815 |
| Source records/sec | 222,179 | 213,607 |
| Unique events | 972,973 | 9,729,730 |
| Duplicates rejected | 27,027 | 270,270 |
| Five-second OHLCV bars | 20,000 | 200,000 |
| Median batch time (ms) | 4.247 | 4.245 |
| Maximum batch time (ms) | 12.273 | 38.365 |
| Unaccounted committed source records | 0 | 0 |

Throughput retained approximately 96.14% of the one-million-record result at ten times the workload. Median batch time remained essentially unchanged; the maximum increased. The benchmark uses a temporary file-backed SQLite database with WAL and synchronous FULL, not an in-memory store. The measurements include synthetic event generation and transactional ingestion, but exclude setup, final snapshot and cleanup. This is not a sustained external-network ingestion benchmark or a hardware power-loss test.

Machine-readable results are included in [`benchmarks/windows-2026-12-13.json`](benchmarks/windows-2026-12-13.json).

## Dashboard validation

On Windows, the dashboard was exercised at configured rates of 1,000, 5,000, 10,000 and 20,000 source records/sec. At the end of the session, the dashboard reported 913,700 committed source records, 889,006 unique events, 24,694 duplicates rejected, 9,150 bars, one simulated failure and one recovery. The counter reconciliation passed (accepted + duplicates = source cursor). These counters persisted after closing and reopening the application. The 1.0.1 HTTP integration test additionally verifies resumed ingestion after process termination and relaunch; that test was run in Linux. The updated release still needs a Windows smoke test.

![Original Windows dashboard at the end of the paced test](docs/dashboard-windows.webp)

*Screenshot from 1.0.0, paused after the 20,000 records/sec target test. The graph shows the paced estimate, not independently measured sustained network throughput. In 1.0.1 the graph heading explicitly says estimated paced throughput.*

## Release notes — 1.0.1

- Default port fallback on address-in-use or permission errors; OS-assigned port support and actual-port URL/origin validation.
- Local Host validation for HTTP requests.
- Three additional server tests, including process restart and resumed ingestion.
- Clarified dashboard throughput estimates; documented measured benchmark results.
- CI matrix includes Linux and Windows. No changes to the ingestion or benchmark algorithm.


## Project layout

```
main.py               Local HTTP server and entry point
benchmark.py          Disposable ingestion benchmark
pipeline/source.py    Deterministic synthetic events
pipeline/storage.py   Transactions, deduplication, OHLCV, cursor
pipeline/engine.py    Pacing, pause, fault injection, recovery
web/index.html        Dependency-free browser dashboard
tests/test_pipeline.py  Automated correctness tests
tests/test_server.py    Port and process restart tests
benchmarks/             Recorded Windows benchmark results
docs/                   Dashboard screenshot
```

## Scope and limitations

This is a portfolio demonstration, not a production trading system. No real market data, brokerage connections, API credentials or proprietary strategy rules are included. The deterministic source can replay its entire history; a real external feed would require its own durable replay or buffering mechanism. The database grows as events arrive; there is no retention policy, authentication, distributed processing, or finalized-bar watermark. The local HTTP server is not intended for public deployment. The simulated failure is a transaction-level exception, not a hardware power-loss test.

Review and run the project before presenting it as part of your portfolio. AI assisted the implementation; be prepared to explain the design and verification decisions.

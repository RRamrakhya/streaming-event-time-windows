# Event-Time Windows, Watermarks and Late Data

How stream processors decide *when a window is complete* when events arrive late and out of order, built from scratch in pure Python, and **measured** against a batch ground truth so the trade-off is visible.

[![CI](https://github.com/RRamrakhya/streaming-event-time-windows/actions/workflows/ci.yml/badge.svg)](https://github.com/RRamrakhya/streaming-event-time-windows/actions/workflows/ci.yml)

**Author:** Kareena Ramrakhya · [github.com/RRamrakhya](https://github.com/RRamrakhya)

## The production problem

"Count clicks per minute." Sounds easy until you notice that a click made at 12:00:58 on a phone with a weak signal reaches your server at 12:01:40. Which minute does it belong to?

* Using **arrival time** (processing time) is simple and wrong: results depend on network hiccups.
* Using **event time** is correct, but now you must decide *when to stop waiting* for stragglers. Wait too little and results are incomplete; wait too long and results are late.

Stream engines (Flink, Beam/Dataflow, Spark Structured Streaming, Kafka Streams) solve this with the same three ideas, which this repo implements so you can see them work:

| Idea | Meaning |
|---|---|
| **Watermark** | "No event older than W will arrive any more." Here `W = max(event time seen) − out_of_orderness`. A window fires once the watermark passes its end. |
| **Allowed lateness** | After a window has fired, keep it alive for a while; late events update it and a **corrected** result is emitted. |
| **Side output** | Events later than that are not silently lost; they are collected for audit or reprocessing. |

## What is implemented

* `WindowOperator`: **tumbling** windows (fixed, non-overlapping) and **sliding** windows (overlapping), per key, with watermark, allowed lateness, state eviction (memory stays bounded) and a late-data side output.
* `SessionOperator`: **session windows** (a window closes after `gap` seconds of inactivity), including **merging** of sessions when a late event bridges two of them.
* `batch_truth`: what a batch job over the complete data would compute, used as ground truth for every setting.

Everything is dependency-light (NumPy only for the data generator) and runs in memory, so the logic is easy to read; there is no Kafka or cluster involved.

## Architecture

```mermaid
flowchart LR
  SRC["Event stream<br/>out of order, late events"] --> OP["WindowOperator<br/>tumbling / sliding / session"]
  OP --> WM{"watermark<br/>= max event time - allowed lateness"}
  WM -->|"window end <= watermark"| EMIT["emit final result"]
  WM -->|"event older than watermark"| LATE["late side output<br/>counted, not silently dropped"]
  EMIT --> TRUTH["compare with batch_truth()"]
```

The diagram above is Mermaid, which GitHub renders directly. The same diagram is exported as an image at `docs/architecture.png` (source: `docs/architecture.mmd`).

![Architecture diagram](docs/architecture.png)

### How this maps to Azure, Snowflake, Databricks and SQL Server

This repo implements the *mechanics* in plain Python so you can see exactly what a watermark does. In your stack the same concepts appear as:

| Concept here | Azure / Databricks |
|---|---|
| `WindowOperator` tumbling / sliding windows | Spark **Structured Streaming** `groupBy(window("event_time", "10 minutes"))` in a Databricks notebook |
| Allowed lateness and watermark | `.withWatermark("event_time", "10 minutes")` in Structured Streaming; **Stream Analytics** has `TIMESTAMP BY` with a late-arrival tolerance |
| Event source | Azure Event Hubs (Kafka-compatible endpoint) |
| Late side output | A separate Delta table (or counter) for events beyond the watermark |
| Results | Delta table consumed by Power BI (Direct Lake / DirectQuery on a Databricks SQL warehouse) |

Reference mapping only; no streaming service is used, and the repo's events are generated in memory.

## Data

Fully **synthetic**: 20,000 events from 5 sensors over one hour, with a realistic delay mix: 85% arrive within 0 to 3 s, 12% after about 20 s on average, and 3% after 60 to 180 s. In the stream this makes 34% of events arrive after a newer event. No real data is used.

## Real output

Unedited output of `python -m event_windows.demo` (also in `docs/demo_output.txt`):

```text
Stream: 20,000 events, 5 sensors, 1 hour, 60-second tumbling windows
  6,849 events (34.2%) arrive after a newer event; delays: 85% 0-3s, 12% ~20s average, 3% 60-180s

== 1. Why processing-order windows are wrong: ignore watermarks (out_of_orderness=0, lateness=0)
  events counted 18,504 of 20,000; dropped to side output 1,496 (7.5%); windows with the exact batch count 7/300

== 2. Trade-off table (60s tumbling windows). Compare every setting to the batch result
  columns: events counted | % of events | windows exact | on-time results later corrected | corrections emitted | avg result delay (stream-time seconds between window end and its first result)
  out_of_orderness allowed_lateness  counted       %     exact wrong first  updates   delay
                0s               0s   18,504  92.52%    7/300          293        0    0.2s
                5s               0s   18,843  94.22%    9/300          291        0    5.1s
               30s               0s   19,279  96.39%   34/300          266        0   30.2s
              200s               0s   20,000 100.00%  300/300            0        0  200.0s
                0s             200s   20,000 100.00%  300/300          293    1,496    0.2s
                5s              60s   19,556  97.78%   79/300          291      713    5.1s
                5s             200s   20,000 100.00%  300/300          291    1,157    5.1s
  Reading it: a bigger watermark delay buys completeness but every result arrives later; allowed lateness keeps the
  results fast and fixes them afterwards (at the price of consumers having to accept corrections).

== 3. Sliding windows: 120s windows every 30s, each event lands in 4 windows
  windows=615, exact vs batch=True, dropped=0

== 4. Session windows (gap 20s) for one user clicking in bursts
  session [100, 132) clicks=3  (end = last click + 20s gap)
  session [170, 195) clicks=2  (end = last click + 20s gap)
  session [300, 330) clicks=2  (end = last click + 20s gap)
  late side output: [126]
  late event at t=120 bridges sessions at t=100 and t=140 -> [(100, 165, 3)]

== 5. What the side output holds (setting: out_of_orderness=5, allowed_lateness=0)
  1,157 events were too late for their window; they are kept for audit/reprocessing, not discarded silently
  re-aggregating them offline restores the exact batch totals: True (nothing is lost, only delayed)
```

### Reading the output

The table in section 2 is the point of the repo. Each row is one configuration, scored against the batch result:

* **Row 1** (no tolerance): 7.5% of the events are too late and only 7 of 300 windows have the exact batch count, even though results appear immediately. This is the "just use arrival time" outcome.
* **Rows 2 to 4** (wait `out_of_orderness` seconds before firing): completeness climbs (94.2%, 96.4%, 100%) but every result is delayed by exactly that many seconds (5.1 s, 30.2 s, 200 s). With a 200 s watermark delay the answer is perfect but every result is more than three minutes old.
* **Rows 5 to 7** (allowed lateness): results fire immediately (0.2 s to 5.1 s after the window ends) and are **corrected afterwards**. Rows 5 and 7 reach 100% completeness; row 6, whose 60 s of lateness is shorter than the slowest stragglers, stops at 97.8%. The price is 713 to 1,496 corrections that downstream consumers must handle (upserts, not appends).
* **Sliding windows** (section 3) match the batch result exactly with enough slack.
* **Session windows** (section 4): bursts are separated by gaps, and a late click at t=120 correctly merges two sessions into one.
* **Side output** (section 5): nothing is lost, only delayed; reprocessing the side output restores the exact totals.

## Design decisions and trade-offs

* **There is no free setting.** The watermark delay trades latency for completeness; allowed lateness trades *stable* results for completeness. Choose from your business need: a fraud alert wants low latency and accepts corrections, a billing report wants completeness and accepts delay.
* **Derive the watermark from data, not from the clock** of the machine, so replaying history (backfill) behaves like live.
* **Window boundaries are start-inclusive, end-exclusive**, which avoids double counting at the edge (tested).
* **Bounded state**: closed windows are evicted once `watermark ≥ end + allowed_lateness`.
* **Sessions do not support allowed lateness** in this implementation; such events go to the side output. It is documented rather than hidden.

## Tests

`python -m pytest -q` runs 16 tests, including: window assignment arithmetic, in-order streams equal batch, windows fire exactly when the watermark passes, late events reach the side output, corrections within lateness, lateness expiry, **conservation** (counted + dropped = total for many settings), more slack never loses more events, bounded state, arrival-order independence with enough slack, and session split/merge.

## Limitations

* Single process, in-memory, one watermark for the whole stream. Real engines track a watermark **per partition** and take the minimum, and checkpoint state for fault tolerance.
* No exactly-once sinks, joins or backpressure: those are engine features, not windowing logic.

## Further reading (search by title)

* Akidau et al., "The Dataflow Model" (VLDB 2015), and Tyler Akidau, "Streaming 101/102".
* Apache Beam / Flink documentation on watermarks and late data.

## Run it yourself

Requires Python 3.12 or newer (CI uses 3.12). Everything runs locally and offline; no accounts, keys or downloads are needed.

```bash
git clone https://github.com/RRamrakhya/streaming-event-time-windows.git
cd streaming-event-time-windows
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q                # 16 tests
python -m event_windows.demo
```

## Project layout

```text
streaming-event-time-windows/
├── .github/
│   └── workflows/
│       └── ci.yml
├── docs/
│   ├── architecture.mmd
│   ├── architecture.png
│   └── demo_output.txt
├── event_windows/
│   ├── __init__.py
│   ├── demo.py
│   └── windows.py
├── tests/
│   └── test_windows.py
├── .gitignore
├── README.md
└── requirements.txt
```

A GitHub Actions workflow (`.github/workflows/ci.yml`) installs the pinned requirements, runs the tests and the demo on every push.


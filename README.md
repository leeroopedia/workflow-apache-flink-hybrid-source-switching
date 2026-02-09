# Apache Flink Hybrid Source Switching

> Chain multiple Flink data sources into a sequential pipeline for seamless bounded-to-unbounded transitions, enabling gap-free backfill-to-streaming workflows.

## Overview

### What is this?

Hybrid Source Switching lets you read historical data from one source and then automatically switch to a real-time source in a single Flink job. Instead of running separate batch and streaming pipelines, you define an ordered chain of sources that execute one after another, with the runtime handling all the coordination.

### Why use this?

Without HybridSource, backfilling historical data and then switching to real-time processing requires running two separate jobs, manually tracking where the historical data ends, and ensuring the streaming job picks up exactly where the batch job left off. This workflow eliminates that gap by:

- Automatically detecting when a bounded source is exhausted
- Coordinating all parallel readers to switch at the same time
- Optionally passing positional context from the completed source to the next one (e.g., end timestamp to Kafka start offset)
- Maintaining checkpoint consistency across source boundaries

### When to use this?

Use this workflow when you need to process historical backfill data followed by real-time streaming in a single Flink job.

**Example use cases:**
- Read historical CSV/Parquet files, then switch to Kafka for real-time events
- Replay a database snapshot, then switch to a CDC (Change Data Capture) stream
- Chain multiple bounded sources for staged data ingestion before tailing a live stream

---

## Quick Start

### Prerequisites

- Python 3.8+
- Apache Flink 1.18+ (via PyFlink)
- Kafka cluster (for the real-time source)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-flink-hybrid-source-switching.git
cd workflow-apache-flink-hybrid-source-switching
pip install -r requirements.txt
```

### Basic Usage

```bash
# Validate your pipeline configuration
python scripts/validate_config.py --config config/pipeline_config.yaml

# Run the hybrid source pipeline
python scripts/run_pipeline.py --config config/pipeline_config.yaml

# Dry-run (build without executing, validates config and source chain)
python scripts/run_pipeline.py --config config/pipeline_config.yaml --dry-run
```

---

## Project Structure

```
workflow-apache-flink-hybrid-source-switching/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml        # Source chain and checkpoint configuration
├── src/
│   ├── __init__.py
│   ├── sources/                     # Source construction and chaining
│   │   ├── __init__.py
│   │   ├── hybrid_source_builder.py # HybridSourceChainBuilder (Step 1)
│   │   └── source_factory.py        # FileSource/KafkaSource factories
│   ├── pipeline/                    # Pipeline orchestration
│   │   ├── __init__.py
│   │   └── hybrid_pipeline.py       # Full pipeline assembly (Steps 1-5)
│   ├── events/                      # Coordination event types
│   │   ├── __init__.py
│   │   └── source_events.py         # SourceReaderFinishedEvent, SwitchSourceEvent
│   └── state/                       # Checkpoint state structures
│       ├── __init__.py
│       └── checkpoint_state.py      # HybridSourceEnumeratorState, HybridSourceSplit
├── scripts/
│   ├── run_pipeline.py              # Main entry point
│   └── validate_config.py           # Configuration validator
└── tests/
    ├── __init__.py
    ├── test_validate_config.py      # Config validation tests
    ├── test_events.py               # Event type tests
    └── test_checkpoint_state.py     # State structure tests
```

**Why this structure?** The code is organized by responsibility in the hybrid source workflow. `sources/` handles source construction and chaining (Step 1), `pipeline/` orchestrates execution (Steps 2-5), `events/` defines the coordination protocol between readers and the enumerator (Steps 3-4), and `state/` manages checkpoint consistency across source boundaries (Step 5). This mirrors the separation of concerns in Flink's own `flink-connector-base` source hybrid package.

---

## Configuration

Pipeline behavior is controlled via `config/pipeline_config.yaml`.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `pipeline.name` | Pipeline job name | `"hybrid-source-switching-pipeline"` |
| `pipeline.parallelism` | Number of parallel task slots | `4` |
| `checkpointing.interval_ms` | Checkpoint trigger interval | `30000` |
| `checkpointing.mode` | `EXACTLY_ONCE` or `AT_LEAST_ONCE` | `EXACTLY_ONCE` |
| `sources[].type` | Source type: `"file"` or `"kafka"` | — |
| `sources[].boundedness` | `"BOUNDED"` or `"CONTINUOUS_UNBOUNDED"` | — |
| `sources[].config.path` | File path (file sources) | — |
| `sources[].config.bootstrap_servers` | Kafka brokers (kafka sources) | — |
| `sources[].config.topic` | Kafka topic (kafka sources) | — |
| `sources[].config.group_id` | Consumer group (kafka sources) | — |
| `sources[].config.start_offset` | `"earliest"`, `"latest"`, `"from_previous"` | `"earliest"` |

### Source Chain Rules

- At least 2 sources are required
- All sources except the last **must** be `BOUNDED`
- The last source determines overall pipeline boundedness
- Setting `start_offset: "from_previous"` uses a source factory for dynamic position handoff

---

## Detailed Usage

### Step-by-Step Guide

The workflow executes 5 steps, mapped to Flink's HybridSource internals:

**Step 1: Define Source Chain** (`src/sources/hybrid_source_builder.py`)
- Uses `HybridSource.builder(firstSource).addSource(nextSource).build()`
- Sources are registered with boundedness declarations
- Source factories enable deferred construction with switch context

**Step 2: Initialize First Source** (Flink runtime)
- Runtime calls `HybridSource.createEnumerator()` and `createReader()`
- The enumerator wraps the first source's enumerator via `SplitEnumeratorContextProxy`
- Readers are initialized and begin receiving splits

**Step 3: Process Current Source** (Flink runtime)
- Readers call `pollNext()` on the current underlying reader
- When a reader exhausts its splits, it sends `SourceReaderFinishedEvent` to the coordinator
- The enumerator waits for **all** readers to finish before switching

**Step 4: Switch to Next Source** (Flink runtime)
- The enumerator closes the current source and creates the next one
- If a `SourceFactory` was used, it receives the `SourceSwitchContext` with the previous enumerator
- `SwitchSourceEvent` is broadcast to all readers to transition them

**Step 5: Handle Checkpoints** (`src/state/checkpoint_state.py`)
- `HybridSourceEnumeratorState` wraps current source index + underlying state
- `HybridSourceSplit` wraps splits with source index for correct deserialization
- On recovery, the chain replays to the checkpointed source index

### Advanced: Dynamic Position Handoff

To derive the next source's start position from the previous source's end state:

```yaml
sources:
  - type: file
    boundedness: BOUNDED
    config:
      path: /data/historical

  - type: kafka
    boundedness: CONTINUOUS_UNBOUNDED
    config:
      bootstrap_servers: localhost:9092
      topic: events
      group_id: my-group
      start_offset: from_previous  # Triggers source factory usage
```

This uses Flink's `SourceFactory` interface, which receives a `SourceSwitchContext` at switch time. The context provides access to the previous source's enumerator for extracting positional metadata (e.g., end timestamp, last offset).

---

## Development

### Running Tests

```bash
# Run all tests
pytest tests/ -v

# Run specific test file
pytest tests/test_validate_config.py -v
```

### Code Style

This project follows standard Python conventions with type hints on all function signatures.

---

## References

- [Apache Flink HybridSource Documentation](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/hybridsource/)
- [Apache Flink Source Repository](https://github.com/apache/flink) — `flink-connectors/flink-connector-base/src/main/java/org/apache/flink/connector/base/source/hybrid/`
- [FLIP-27: Refactor Source Interface](https://cwiki.apache.org/confluence/display/FLINK/FLIP-27%3A+Refactor+Source+Interface) — the underlying source architecture

---

## License

Apache License 2.0

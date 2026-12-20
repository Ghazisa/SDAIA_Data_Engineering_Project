# Madad: Order-Event Mini-Lakehouse

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Ghazisa/SDAIA_Data_Engineering_Project/blob/main/notebooks/Madad.ipynb)

Workshop project for **Madad · Modern Data Engineering**, a three-day PySpark and Delta Lake workshop adapted from SDAIA Academy's AE-306.

> **Status:** Day 1 complete. Raw order events are landed in a Delta Bronze table. Days 2 and 3 are in progress.

## Business question

The fulfilment team wants reliable shipment signals. The goal is an auditable, point-in-time dataset that a modelling team could later use to predict late shipments. No model is trained or deployed in this project.

## Architecture

```mermaid
flowchart LR
    RAW["Raw JSON Lines<br/>source/initial.jsonl"] --> BRONZE[("Bronze<br/>Delta table")]
    BRONZE -.-> SILVER[("Silver<br/>valid events")]
    BRONZE -.-> QUAR[("Quarantine<br/>rejected arrivals")]
    SILVER -.-> GOLD[("Gold<br/>09:00 UTC snapshots")]
    STREAM["New file drops<br/>Structured Streaming"] -.-> BRONZE
```

Solid arrow: built on Day 1. Dotted arrows: Day 2 and Day 3.

## Stack

- Google Colab, CPU runtime
- PySpark 4.0.1 and Delta Lake 4.0.0 (`delta-spark`)
- Java 17 or 21
- Local Spark (`local[2]`), session time zone UTC
- Synthetic data only

## How to run (Day 1)

1. Open [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb) in Colab with the badge above, and use a CPU runtime.
2. Run the two Setup cells. Wait for `Setup OK • Spark 4.0.1 • Delta 4.0.0 • UTC`.
3. Run the Day 1 cells in order. Each one ends with a `PASS` line.

The workspace is a temporary folder. If the runtime resets, run Setup and Day 1 again.

## Day 1: Land the data

**What I built**

- Wrote 12 synthetic order events to `source/initial.jsonl`, one JSON object per line.
- Loaded them into a **Delta Bronze** table. Each row keeps the original line unchanged in `payload`, plus `source_file` for provenance.
- Bronze keeps every arrival as received, including records that later stages must reject or deduplicate:
  - `A10`: a replay of event `E02` under a new arrival ID
  - `A11`: an arrival with no `event_id`
  - `A12`: an unknown event type
- Compared **ETL** and **ELT** on one business question: which orders have a valid `CREATED` event on 10 November 2026?
  - ETL transforms the raw file before loading, and saves the result as its own Delta table.
  - ELT lands the raw data first, then transforms it from Bronze.
- Read Bronze from a new Spark session to show the data lives in storage, not in a DataFrame variable.

**Evidence**

| Check | Result |
|---|---|
| Arrivals in `initial.jsonl` | 12 |
| Arrivals landed in Bronze | 12 |
| Original JSON text kept in `payload` | Yes |
| `source_file` on every row | `initial.jsonl` |
| ETL answer | O1, O2, O3 |
| ELT answer | O1, O2, O3 |
| Bronze row count from a new Spark session | Same as the original session |

## Progress

- [x] Day 1: Land raw data in Bronze
- [ ] Day 2: Validate, Silver and Quarantine, point-in-time Gold
- [ ] Day 3: Stream new arrivals and reconcile
- [ ] Technical self-check report

## Limitations

- 12 synthetic events. Results show correctness, not performance.
- The query-plan comparison (`explain()`) between ETL and ELT is not a benchmark.
- Delta tables live in Colab's temporary storage and are lost when the runtime resets.

## Repository layout

```
README.md
notebooks/Madad.ipynb
```

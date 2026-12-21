# Madad: Order-Event Mini-Lakehouse

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Ghazisa/SDAIA_Data_Engineering_Project/blob/main/notebooks/Madad.ipynb)

Capstone project for **Madad · Modern Data Engineering**, a three-day PySpark and Delta Lake workshop adapted from the [SDAIA Academy](https://github.com/SDAIAAcademy) AE-306 reference.

> **Status:** Days 1 and 2 complete. Bronze, Silver, Quarantine and Gold are built and verified. Day 3 is in progress.

## Business question

At 09:00 UTC, what did we actually know about each order that needs follow-up? The goal is an auditable, point-in-time dataset that a modelling team could later use to predict late shipments. No model is trained or deployed in this project.

## Who benefits

- **Fulfilment team:** the real status of each order at follow-up time.
- **Data and quality team:** which source file a record came from, why it was rejected, and how outputs were recovered after an error.
- **Modelling team:** clean snapshots that do not include information that arrived after decision time.

## Architecture

```mermaid
flowchart LR
    RAW["Raw JSON Lines<br/>source/initial.jsonl"] --> BRONZE[("Bronze<br/>Delta table")]
    BRONZE --> SILVER[("Silver<br/>valid events")]
    BRONZE --> QUAR[("Quarantine<br/>rejected arrivals")]
    SILVER --> GOLD[("Gold<br/>09:00 UTC snapshots")]
    STREAM["New file drops<br/>Structured Streaming"] -.-> BRONZE
```

Solid arrows: built on Days 1 and 2. Dotted arrow: Day 3.

**Snapshot rule:** an event enters the 09:00 UTC snapshot only if both its event time and its arrival time are strictly before 09:00.

## Stack

- Google Colab, CPU runtime
- PySpark 4.0.1 and Delta Lake 4.0.0 (`delta-spark`)
- Java 17 or 21
- Local Spark (`local[2]`), session time zone UTC
- Synthetic data only

## How to run from scratch

1. Open [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb) in Colab with the badge above, and use a CPU runtime.
2. Run the two Setup cells. Wait for `Setup OK • Spark 4.0.1 • Delta 4.0.0 • UTC`.
3. Run Day 1, then Day 2, in order. Each code cell ends with a `PASS` line.

The workspace is a temporary folder. If the runtime resets, run Setup and the earlier days again.

## Day 1: Land the data

- Wrote 12 synthetic order events to `source/initial.jsonl` and loaded them into a **Delta Bronze** table, keeping the original line in `payload` and the file name in `source_file`.
- Bronze keeps every arrival, including the replay `A10`, `A11` with no `event_id`, and `A12` with an unknown event type.
- Compared **ETL** and **ELT** on one question: which orders have a valid `CREATED` event on 10 November 2026? Both returned O1, O2, O3.

| Check | Result |
|---|---|
| Arrivals in source and in Bronze | 12 and 12 |
| Original JSON text and source file kept | Yes |
| ETL answer / ELT answer | O1, O2, O3 / O1, O2, O3 |
| Bronze read from a new Spark session | Same row count |

## Day 2: Validate and publish

- Applied a data contract to every Bronze arrival: required keys, approved warehouse (`N`, `S`), approved event type, and valid times.
- **Silver** keeps one valid event per `event_id` (the earliest valid arrival).
- **Quarantine** keeps rejected arrivals with a reason. A matching resend goes to a separate replay audit and does not become a second event.
- **Gold** publishes one row per eligible order per day at 09:00 UTC.
- Tested a broken input on purpose (delivery before shipment for O1). The quality gate rejected it, and Gold did not change. Then rebuilt only 10 November.

| Check | Result |
|---|---|
| Arrivals = Silver + Quarantine + replays | 12 = 9 + 2 + 1 |
| Quarantine | A11 `missing_key`, A12 `unknown_event_type` |
| Replay audit | A10 `exact_replay` |
| Gold rows | 5 (O1, O2, O3 on 10 Nov; O4, O5 on 11 Nov) |
| Strict cutoff | O3's shipment arrived at exactly 09:00, so O3 shows `was_shipped = 0` |
| Quality gate | `delivery_before_shipment: O1`, no new Gold version |
| Targeted backfill | 10 Nov rebuilt, 11 Nov unchanged |

Evidence: the `PASS` lines and the printed tables under each Day 1 and Day 2 cell in the notebook.

## Progress

- [x] Day 1: Land raw data in Bronze
- [x] Day 2: Validate, Silver and Quarantine, point-in-time Gold
- [ ] Day 3: Stream new arrivals and reconcile
- [ ] Technical self-check report

## Limitations

- 12 synthetic events. Results show correctness, not performance.
- The ETL and ELT query-plan comparison (`explain()`) is not a benchmark.
- Delta tables live in Colab's temporary storage and are lost when the runtime resets.

## Repository layout

```
README.md
notebooks/Madad.ipynb
```

## Credits

Starting notebook from the Madad workshop, guided by the [SDAIA Academy](https://github.com/SDAIAAcademy) AE-306 reference. The run, results and documentation are my own.

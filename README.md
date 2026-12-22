# Madad: Order-Event Mini-Lakehouse

A three-day data engineering project that turns raw order events into a reliable daily snapshot, using PySpark and Delta Lake.

**Developer:** Ghazi Aljubayri

**Project type:** Individual capstone project

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Ghazisa/SDAIA_Data_Engineering_Project/blob/main/notebooks/Madad.ipynb)

**Status:** all three days are complete. Please review [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb) on the `main` branch.

## The problem

Order events can arrive late, arrive twice, or have missing values. The team needs one clear answer: **at 09:00 UTC, what did we really know about each order?**

## Who benefits

- **Fulfilment team:** sees the real status of each order.
- **Data team:** can trace every record and see why it was rejected.
- **Modelling team:** gets clean data for later use.

This project prepares data only. It does not train a model.

## How it works

```mermaid
flowchart LR
    A["Batch file"] --> B[("Bronze")]
    S["Streamed files"] --> B
    B --> C[("Silver")]
    B --> Q[("Quarantine")]
    B --> R[("Replay audit")]
    C --> G[("Gold")]
```

- **Bronze:** every record, exactly as it arrived.
- **Silver:** valid events, one row per event.
- **Quarantine:** rejected records with the reason.
- **Replay audit:** events that were sent again.
- **Gold:** one row per order per day, using only what happened **and** arrived before 09:00 UTC.

**IDs and times:** `order_id` is the order, `event_id` is what happened to it, and `arrival_id` is each time a record reached us. `event_time` is when it happened, and `arrival_time` is when we received it.

## Results

| Day | Result | Evidence in the notebook |
|---|---|---|
| 1 | 12 records in Bronze. ETL and ELT both gave O1, O2, O3 | Day 1 cells |
| 2 | 12 = 9 valid + 2 quarantined + 1 replay, with 5 Gold rows | Day 2, cells 1 and 2 |
| 2 | A delivery dated before its shipment (O1) was blocked, Gold did not change, and only 10 Nov was rebuilt | Day 2, cell 3 |
| 3 | The stream read 2 then 3 records, and a rerun read 0 | Day 3, cell 1 |
| 3 | 17 = 12 valid + 3 quarantined + 2 replays, with 5 Gold rows. Batch matched streaming, and single-order features matched the full table | Day 3, cell 2 |
| Check | Technical self-check: 65 / 65 (not the project grade) | Last cell |

**Why is A16 not a second event?** It is the same shipment (`E04`) sent again, so Silver keeps it once.

**Why is E15 not in the 09:00 snapshot?** It happened at 08:55 but arrived at 10:05, so nobody knew about it at 09:00.

## How to run

1. Open the notebook in Colab with the badge above, on a CPU runtime.
2. Run the two Setup cells and wait for `Setup OK`.
3. Run Day 1, Day 2 and Day 3 in order, then the self-check.

It needs internet for the first setup, but no API key or GPU. If the runtime resets, start again from Setup.

**Tools:** PySpark 4.0.1, Delta Lake 4.0.0, Java 17 or 21.

## Repository structure

```text
SDAIA_Data_Engineering_Project/
├── README.md
└── notebooks/
    └── Madad.ipynb
```

## Limitations

- The data is small and synthetic, so it does not show speed or scale.
- The stream reads local files. It is not a real-time service.
- The tables are temporary and are lost when the runtime resets.

## Training program

This project was completed in the three-day **Madad · Modern Data Engineering** workshop (December 2026), delivered by Meaad Al-Marri and guided by the [SDAIA Academy](https://github.com/SDAIAAcademy) AE-306 reference.

The starter code and data come from the [Madad workshop repository](https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs). The notes and results are from this project's own run.

# Status graph experiment

Companion code for the article *"When Events Arrive Out of Order"*.

A synthetic reproduction of late, duplicated and out-of-order status events hitting a payment record in PostgreSQL, comparing seven write strategies:

| Strategy | Description |
|---|---|
| A | Adjacency-only guard in application code, one shared rule (read, check, write) |
| A3 | Drifted per-handler whitelists in application code (each handler has its own list; one negative check) |
| A2 | Transitive reachability rule in application code, non-atomic |
| B | Database guards the status (`CASE … reachable`); amount and callbacks follow incoming events |
| D | Last-writer-wins by source timestamp: atomic, amount and outbox move together, but order comes from the clocks of different upstream systems (per-source offset up to `SKEW_MS`, default 150 ms; real events are 100 ms apart) |
| E | Reachability rule in application code under `SERIALIZABLE`, retried on serialization failures |
| C | Status graph: reachability enforced in `WHERE`, status-dependent fields move with the status, callbacks only from accepted transitions (outbox in the same statement) |

## Setup

- Correctness: 1,000 flows per run (deposit, deposit with refund retry loop, successful payout, failed payout), 5 runs per strategy; 30% event duplication, random order, 16 concurrent workers, small random handler delays
- Cost: `PERF=1` removes the artificial delays; 5,000 flows per run (~20,000 events), 3 runs per strategy
- Intermediate events carry a provisional amount, terminal events the final one
- Hardware for the numbers below: 2-vCPU virtual machine, PostgreSQL 16.15

## Correctness (range across 5 runs, per 1,000 flows) — `results-correctness.json`

| Strategy | Wrong final status | Final status, wrong amount | Callback stream moves backward | Duplicate callbacks | Extra retry-loop passes | Callbacks sent (ideal 4,054–4,166) |
|---|---|---|---|---|---|---|
| A | 584–621 | 0 | 1–6 | 1–6 | 0–1 | 2,756–2,835 |
| A3 | 175–210 | 0 | 90–117 | 4–8 | 5–9 | 3,065–3,171 |
| A2 | 1–3 | 0 | 5–11 | 2–7 | 0–4 | 2,825–2,899 |
| B | 0 | 463–501 | 840–870 | 377–429 | 1–4 | 4,945–5,092 |
| D | 190–217 | 0 | 80–123 | 9–17 | 0 | 2,648–2,747 |
| E | **0** | **0** | **0** | **0** | 0–4 | 2,814–2,891 |
| C | **0** | **0** | **0** | **0** | 1–4 | 2,810–2,891 |

## Cost (`PERF=1`, range across 3 runs of 5,000 flows) — `results-perf.json`

| Strategy | Events/s | p50 ms | p99 ms | Round trips per accepted event | Correct |
|---|---|---|---|---|---|
| A2 | 7,447–8,250 | 1.65–1.77 | 4.44–6.42 | 5 | no |
| B | 6,098–6,435 | 2.40–2.51 | 4.54–5.31 | 4 | no |
| D | 12,727–13,826 | 0.96–1.05 | 3.21–4.05 | 1 | no |
| E | 7,531–7,946 | 1.75–1.87 | 4.80–5.25 | 5, plus 47–65 retries per run | yes |
| C | 11,411–12,812 | 1.09–1.22 | 3.13–3.83 | 1 | yes |

## Last-writer-wins vs. clock skew (3 runs × 1,000 flows) — `results-lww-skew*.json`

| Max per-source clock offset | 0 ms | 25 ms | 50 ms | 100 ms | 150 ms |
|---|---|---|---|---|---|
| Wrong final status (D) | 0 | 0 | 0–1 | 93–121 | 190–217 |

## Ordered delivery (`ORDERED=1 WORKERS=1`, what example-based tests do) — `results-ordered.json`

Each flow in its real order, no duplicates, one worker: every strategy except D finishes with zero errors. The defects above appear only under shuffled, duplicated, concurrent delivery.

Flows and delivery order are seeded; worker timing is not, so exact counts vary between runs. The pattern does not.

## Run

Requires Node.js 20+ and a PostgreSQL 16 instance (defaults: unix socket in `/tmp`, user `postgres`; override with `PGHOST`, `PGUSER`, etc.).

```bash
npm install
npm start                                   # 5 runs × 1,000 flows per strategy
PERF=1 npx tsx src/run-all.ts 3 5000        # cost, no artificial delays
SKEW_MS=50 ONLY=D_last_writer_wins_by_source_ts npx tsx src/run-all.ts 3 1000
ORDERED=1 WORKERS=1 npx tsx src/run-all.ts 1 300
# OUT=file.json sets the output file (default results.json)
npm run typecheck
```

Code: `src/experiment.ts` (graph, flows, strategies, metrics), `src/run-all.ts` (runner).

## License

MIT

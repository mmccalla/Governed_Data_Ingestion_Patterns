# Instructions for agents

This repository ingests data with five patterns (P1 files, P2 API, P3 events, P4 database log, P5 table snapshots) and one shared set of controls. The [engineering guide](docs/engineering-guide.md) tells you how to use and build it. The [design document](docs/Governed_Data_Ingestion_Patterns.md) gives the design decisions (D1 to D31).

## Rules

1. Do not weaken a control to make a run or a test pass. A control that cannot run fails (D28).
2. Do not change these items by hand: the PostgreSQL ledger tables `govingest_*`, the source position, the evidence objects and the `main` branch of a trusted table.
3. A successful job is not a release. Only the ledger gives the released snapshot. Read it with `govingest released-snapshot <spec>` or `trusted.read_committed`.
4. Do not deploy to a cloud. The code still asks for a signed residency witness that nothing creates. Decision D31 replaces it with a direct check, which is not built yet. Do not build a signer. See the [decision log](docs/decision-log.md).
5. Write a failing test before you correct a defect. Then run `make ci BASE=main`. Run `govingest assemble` if you changed `products/` or `src/govingest/assemble.py`.
6. Add a decision with its reason and its limits to the [decision log](docs/decision-log.md).

## Status of a run and what to do

`govingest run <spec>` prints the run record. Each pipeline has one lock, so it is safe to run the command again.

| Status | Meaning | What to do |
|---|---|---|
| `published` | The ledger released the new snapshot. | Nothing |
| `no_new_data` | The source had nothing new. The last release stays. | Nothing |
| `failed` | No release. The position did not move. | Read `error`, correct the cause and run again. |
| `published_post_step_error` | A candidate is prepared, but it is not released. Consumers read the last release. | Run again. If it repeats, read `error`. |
| `checkpoint_pending` | The same, for a run without new data. | Run again. |
| `release_abandoned` | Evidence record only. The rules changed before the release, or an erasure had priority. | Nothing. The next run reads the same data again. |
| `erasure_pending_retention` | The trusted rows, old snapshots and quarantined copies are deleted. Landing copies remain until their retention ends. | Read `release_restored`. If it is `false` and no reason is given, run the pipeline again. If a reason is given, see below. |
| `erasure_failed` | The erasure is not complete. Governed reads are denied. | Correct the cause and run the same `govingest erase` command again. |

## How a pipeline starts again after a stop (D30)

| Stop | What the code does | Code |
|---|---|---|
| Erasure | It revokes all earlier releases. Then it releases the table without the key. The new record names the release that OPA approved (`carried_from_run_id`). | `runner._restore_release` |
| Changed policy, contract or deployment settings while a candidate was prepared | It removes the candidate, moves `main` back to the base snapshot, writes evidence and processes the data again with the current rules. | `runner._abandon`, `trusted.roll_back` |
| Crash between the evidence object and its position in PostgreSQL | The database holds the hash of the record before the object exists. The next run accepts only this exact record. | `evidence.Recorder._settle` |

The tests for these cases are in `tests/test_restart.py`.

## Cases that a person must decide

Stop and report these cases. Do not repair them.

- `error` contains `main is not the candidate and not its base snapshot`. A different writer changed the trusted table.
- `release_restored` is `false` and `release_not_restored_reason` says that `main` is not the last released snapshot. The cause is the same.
- `release_restored` is `false` because the contract changed after the last release. Governed reads start again after the next run that has new data.
- `evidence chain differs from durable head`. An evidence object is absent or changed.

## Known limits

- A trusted table can have 100,000 rows at most. A larger table does not release (`MAX_RECONCILIATION_ROWS`).
- Cloud deployment is blocked, as rule 4 says. No cloud test of this change exists.
- Each new evidence record reads the full chain of its pipeline, so the time increases with the number of runs.

The [trust hardening page](docs/trust-hardening.md) gives the proof limits of each control.

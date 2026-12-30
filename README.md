# cdc-lakehouse-pipeline

[![CI](https://github.com/dileepambati-cloud/cdc-lakehouse-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/dileepambati-cloud/cdc-lakehouse-pipeline/actions/workflows/ci.yml)

Change data capture from an operational Postgres database into a Delta lakehouse: every insert,
update and delete in a claims application shows up downstream within seconds, in order, without
nightly full extracts and without touching the application.

```
 claims app (Postgres)          Kafka Connect             Kafka                  Spark Structured Streaming        Delta
 ┌──────────────────┐  WAL     ┌──────────────┐  events  ┌──────────────┐        ┌───────────────────────┐       ┌──────────────────────────┐
 │ members          │ ───────> │  Debezium    │ ───────> │ cdc.claims_  │ ─────> │ bronze: raw change log │ ───>  │ bronze  (append only)    │
 │ providers        │ logical  │  Postgres    │  1 topic │ app.<table>  │        │ silver: MERGE in order │ ───>  │ silver  (current state)  │
 │ claims           │ decoding │  connector   │ per table│              │        │ history: SCD type 2    │ ───>  │ history (every version)  │
 └──────────────────┘          └──────────────┘          └──────────────┘        └───────────────────────┘       └──────────────────────────┘
```

## Why

Nightly extracts of a claims system miss what happens in between: a claim that was submitted,
adjudicated and paid in one day shows up once, a voided claim just disappears, and the extract
puts load on the production database. Reading the database's own write-ahead log instead gives
every change, in commit order, at almost no cost to the source.

The hard parts are downstream, and that is what this project is about:

- applying changes **in the right order** even when Kafka redelivers or a batch is replayed
- **deletes** - a voided claim has to disappear from the current-state table, not linger
- keeping **history** (which address did this member have when the claim was paid?)
- proving it with tests, not screenshots

## Layout

```
source/init/        claims app schema, seed data, CDC setup (publication, replica identity, debezium role)
generator/          keeps the source busy: new claims, status changes, address moves, voids
docker-compose.yml  postgres 16 (wal_level=logical), kafka 3.8 (KRaft), debezium connect 2.7
Makefile            up / down / reset / psql / changes
```

## The source system

Three tables in `claims_app`: `members`, `providers`, `claims`. A claim moves
`SUBMITTED -> ADJUDICATED -> PAID | DENIED`; a submitted claim can be voided (deleted). The
database maintains `updated_at`, and `claims.version` goes up on every update - useful later for
checking that changes were applied in order.

CDC setup, in [`source/init/01_schema.sql`](source/init/01_schema.sql):

| Setting | Why |
|---|---|
| `wal_level=logical` | Debezium reads logical decoding output; Postgres ships with `replica` |
| `REPLICA IDENTITY FULL` | updates and deletes carry the whole old row, so a delete still says which member it was |
| `cdc_publication` | Debezium (pgoutput) reads only these three tables |
| `debezium` role | replication + SELECT, no write - the connector can't change the source |

## Run it

```bash
make up         # postgres, kafka, connect - waits until all three are healthy
make psql       # look around the source
pip install -r generator/requirements.txt
make changes    # a minute of activity
make down
```

## CI

| Job | Checks |
|---|---|
| lint | ruff check + format |
| stack-smoke | compose file valid, whole stack comes up healthy, `wal_level` is logical, publication has the 3 tables, debezium role can replicate, Connect has the Postgres plugin, the generator makes changes |

## Roadmap

- [x] Source database, docker stack, change generator, CI smoke test
- [ ] Debezium connector: register, snapshot, live change events in Kafka
- [ ] Spark: bronze change log + silver current state with ordered MERGE (inserts, updates, deletes)
- [ ] SCD2 history, replay safety, end-to-end test in CI (change in Postgres -> row in Delta)
- [ ] Lag and data quality checks, final write-up

## License

MIT

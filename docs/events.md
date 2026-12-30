# What a change event looks like

One topic per table: `cdc.claims_app.members`, `cdc.claims_app.providers`, `cdc.claims_app.claims`.
The message **key** is the primary key, so every change to one row goes to the same partition
and stays in order. The **value** is the change itself (plain JSON, no embedded schema).

Below is the life of one claim, from the CI run that verified it (claim 501: inserted,
adjudicated, then voided). Fields trimmed to the interesting ones.

```
key   {"claim_id": 501}

value (insert)                       value (update)                        value (delete)
{                                    {                                     {
  "op": "c",                           "op": "u",                            "op": "d",
  "before": null,                      "before": {                           "before": {
  "after": {                             "claim_id": 501,                      "claim_id": 501,
    "claim_id": 501,                     "status": "SUBMITTED",                "member_id": 1,
    "member_id": 1,                      "version": 1, ...                     "status": "ADJUDICATED",
    "status": "SUBMITTED",             },                                      "version": 2, ...
    "billed_amount": "250.00",         "after": {                            },
    "allowed_amount": null,              "status": "ADJUDICATED",            "after": null,
    "version": 1, ...                    "allowed_amount": "150.00",         "source": {"lsn": 26901504, ...}
  },                                     "version": 2, ...                 }
  "source": {"lsn": 26869168, ...}     },
}                                      "source": {"lsn": 26901000, ...}
                                     }
```

| Field | Meaning | How the lakehouse uses it |
|---|---|---|
| `op` | `r` snapshot read, `c` insert, `u` update, `d` delete | `d` removes the row from silver; the rest upsert |
| `before` | row before the change (full row - `REPLICA IDENTITY FULL`) | delete events take the key and the last values from here |
| `after` | row after the change, `null` for deletes | the new current state |
| `source.lsn` | position in the Postgres WAL | ordering: within one key, a higher LSN always wins |
| `source.ts_ms` | when the change was committed in Postgres | lag = arrival time - commit time |
| `ts_ms` | when Debezium processed it | |

Type notes:

- `NUMERIC` columns arrive as strings (`decimal.handling.mode=string`) - exact, no float rounding
- `DATE` arrives as days since 1970-01-01, `TIMESTAMPTZ` as an ISO-8601 string
- the initial snapshot sends every existing row once with `op = "r"` and no `before`

Why ordering by LSN and not by arrival: Kafka keeps order within a partition, but a consumer that
restarts, or a batch that's replayed, can see the same events again. Applying "highest LSN per
key wins" makes reprocessing harmless - that's what the silver MERGE does.

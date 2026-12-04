<!-- docs/en_US/returning.md -->
# DML read-back and RETURNING INTO

Oracle returns a written row through `<statement> RETURNING <columns> INTO
<binds>`. The backend executes the statement and fills the output binds; the
affected values arrive through those binds rather than through a result set.

`RETURNING INTO` is immediate for INSERT, UPDATE and DELETE, so the dialect's
`suggest_dml_returning` answers `RETURNING_INTO` whenever the matching
`supports_returning_insert/update/delete` probe is true, for every primary-key
shape:

- a single-row `save()` / `update()` / `delete()` gets `scope=SINGLE`;
- `bulk_create` gets `scope=PER_ROW`, because the backend runs the loop one row
  at a time and fills the binds for each row. This is a backend-execution
  property, not a single multi-row statement.

Oracle has no `last_insert_id` fallback. Without `RETURNING INTO`, the answer is
`FOLLOW_UP`, whose `follow_up` field carries an executable `FollowUpReadPlan`
(timing, key source, column scope, row scope, transaction requirement and lock):

| Operation | Key available | `key_source` | `timing` | `consistency` | `lock` |
|---|---|---|---|---|---|
| INSERT | caller-supplied key | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| INSERT | declared natural key | `NATURAL_KEY` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| UPDATE | caller-supplied key | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| UPDATE | no caller key | `WRITE_PREDICATE` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| DELETE | caller-supplied key | `PRIMARY_KEY` | `BEFORE_WRITE` | `SAME_TRANSACTION` | `ROW` |
| DELETE | no caller key | `WRITE_PREDICATE` | `BEFORE_WRITE` | `SAME_TRANSACTION` | `ROW` |

A follow-up read always runs in the write's transaction, so it observes the
version the write produced. INSERT and UPDATE read after the write, where the
write already holds the row until commit. DELETE must read before it, because
the row is gone afterwards, and takes a row lock so no other transaction can
replace the row between the read and the delete. Oracle has no `NOWAIT` on
UPDATE/DELETE, and `FOR UPDATE NOWAIT` raises ORA-00054 on a busy row, so the
pre-read waits rather than fails. The locked read carries no row limit, because
Oracle rejects `FOR UPDATE` combined with row limiting (ORA-02014).

Before 23ai the dialect reports no `FOR UPDATE` support: Oracle 18c and 21c
reject the row-limiting form the query API emits for `one()` with ORA-02014.
A DELETE there that needs a pre-read answers `NONE` (`writable` stays true),
with a reason and alternatives, rather than presenting an unlocked read as a
stable one. A single-row DELETE still uses `RETURNING INTO`.

An INSERT without either key answers `NONE`, meaning the row is writable but its
generated key cannot be read back. UPDATE and DELETE always have the write
predicate to read by, so they still answer `FOLLOW_UP`. A model mapped to a view
gets `writable=False`.

A multi-row `RETURNING INTO` is legal, but it does not produce one row per
affected row: every output bind comes back as one list inside a single row.
A zero-row statement leaves an empty list in the bind rather than its initial
value. A bulk DELETE therefore pre-reads instead of claiming a per-row return
it cannot fill.

See the core
[DML write-back](https://github.com/rhosocial/python-activerecord/blob/main/docs/en_US/backend/dml_returning.md)
chapter for the full decision flow and the bulk scope rules.

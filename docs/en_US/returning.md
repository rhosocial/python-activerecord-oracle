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
(timing, key source, column scope, row scope and consistency):

| Operation | Key available | `key_source` | `timing` | `consistency` |
|---|---|---|---|---|
| INSERT | caller-supplied key | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_SESSION` |
| INSERT | declared natural key | `NATURAL_KEY` | `AFTER_WRITE` | `SAME_SESSION` |
| UPDATE | caller-supplied key | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_SESSION` |
| UPDATE | no caller key | `WRITE_PREDICATE` | `AFTER_WRITE` | `SAME_SESSION` |
| DELETE | caller-supplied key | `PRIMARY_KEY` | `BEFORE_WRITE` | `SAME_TRANSACTION` |
| DELETE | no caller key | `WRITE_PREDICATE` | `BEFORE_WRITE` | `SAME_TRANSACTION` |

An INSERT without either key answers `NONE`, meaning the row is writable but its
generated key cannot be read back. UPDATE and DELETE always have the write
predicate to read by, so they still answer `FOLLOW_UP`. INSERT and UPDATE read
after the write; DELETE must read before it, because the row is gone afterwards.
A model mapped to a view gets `writable=False`.

See the core
[DML write-back](https://github.com/rhosocial/python-activerecord/blob/main/docs/en_US/backend/dml_returning.md)
chapter for the full decision flow and the bulk scope rules.

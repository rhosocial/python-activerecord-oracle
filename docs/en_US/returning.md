<!-- docs/en_US/returning.md -->
# Insert read-back and RETURNING INTO

Oracle returns a written row through `INSERT ... RETURNING <columns> INTO
<binds>`. The backend executes the row and fills the output binds; the inserted
values arrive through those binds rather than through a result set.

The dialect's `suggest_dml_returning` answers `RETURNING_INTO` for a table:

- a single-row `save()` gets `scope=SINGLE`;
- `bulk_create` gets `scope=PER_ROW`, because the backend runs the loop one row
  at a time and fills the binds for each row. This is a backend-execution
  property, not a single multi-row statement.

Oracle has no `last_insert_id` fallback. Without `RETURNING INTO`, a natural or
caller-supplied key yields `FOLLOW_UP` (same-transaction read); otherwise the
answer is `NONE`, meaning the row is writable but its generated key cannot be
read back. A model mapped to a view gets `writable=False`.

See the core
[DML write-back](https://github.com/rhosocial/python-activerecord/blob/main/docs/en_US/backend/dml_returning.md)
chapter for the full decision flow and the bulk scope rules.

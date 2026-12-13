# src/rhosocial/activerecord/backend/impl/oracle/suggestion/batch_limits_suggestion.py
"""Oracle's static batch dimensions: the IN-list expression ceiling.

The number that matters here is the **expression** count of an ``IN`` list,
not the bind-variable count of the statement. Oracle 18c and 21c reject more
than 1000 expressions in one list with ``ORA-01795`` ("maximum number of
expressions in a list is 1000"). ``bulk_delete`` compiles the selected keys
into exactly one such list (``DELETE ... WHERE pk IN (...)``), so a batch wider
than that ceiling cannot be sent at all, whatever the bind budget is.

Live measurements on this backend's servers:

* Oracle 21c -- ``DELETE ... WHERE id IN (...)`` accepted 1000 literal or
  bound entries and rejected 1001 (and 1500, 5000) with ``ORA-01795``.
* Oracle 26ai -- the same statement accepted 1001 and 10000 entries, and up to
  65535; 65536 failed with ``ORA-01795`` ("maximum ... is 65535"), because 23ai
  raised the limit.
* The bind ceiling is a separate, larger limit: a multi-row ``INSERT ... SELECT
  ... UNION ALL`` of 600 rows x 2 columns (1200 binds) succeeded on both 21c and
  26ai, and 16000 rows x 2 columns (32000 binds) succeeded on 21c. 65536 binds
  were rejected -- ``ORA-01745`` on 21c, ``ORA-16951`` ("exceeded maximum of
  65535") on 26ai -- while 65534 binds succeeded.

The bind ceiling therefore never lowers the IN-list ceiling, and the backend
declares the historical IN-list ceiling of 1000. It is the only value that
cannot overflow on any supported release: ``bulk_delete`` never exceeds 1000
parameters, and the other batch operations inherit the same cap. The value is
version-independent on purpose -- 26ai merely sends smaller batches than it
could.
"""

from ....suggestion import BatchLimitsSuggestion

#: The largest expression count one Oracle IN list accepts on 18c/21c.
ORACLE_IN_LIST_CEILING = 1000


class OracleBatchLimitsSuggestionMixin:
    """Answer the parameter budget one Oracle statement may carry."""

    def suggest_batch_limits(self) -> BatchLimitsSuggestion:
        """The universal safe cap: the pre-23ai IN-list expression ceiling.

        Both bulk delete (one bind per key in an ``IN`` list) and the other
        batch operations are sized from this value, so no operation type can
        overflow on any Oracle release the backend supports.
        """
        return BatchLimitsSuggestion(max_parameters=ORACLE_IN_LIST_CEILING)


__all__ = ["OracleBatchLimitsSuggestionMixin", "ORACLE_IN_LIST_CEILING"]

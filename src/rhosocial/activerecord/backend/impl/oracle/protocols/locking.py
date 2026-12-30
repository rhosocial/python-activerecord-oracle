# src/rhosocial/activerecord/backend/impl/oracle/protocols/locking.py
"""Protocol for Oracle-enhanced locking features."""

from typing import TYPE_CHECKING, Protocol, Tuple, runtime_checkable

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.query_parts import ForUpdateClause


@runtime_checkable
class OracleLockingSupport(Protocol):
    def supports_for_update_nowait(self) -> bool: ...
    def supports_for_update_wait(self) -> bool: ...
    def supports_for_update_of(self) -> bool: ...
    def format_for_update_clause(self, expr: "ForUpdateClause") -> Tuple[str, tuple]: ...
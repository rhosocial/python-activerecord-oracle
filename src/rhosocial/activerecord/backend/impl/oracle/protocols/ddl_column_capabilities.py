# src/rhosocial/activerecord/backend/impl/oracle/protocols/ddl_column_capabilities.py
"""Auto-generated protocol declarations (P7, 2026-09-01).

Functional-group principle: every public format_*/supports_* on a
backend mixin is declared here so dialect users can program against
the capability contract.  Regenerate via scripts/p7_generate_protocols.py
when mixins gain new public formatting methods.

This protocol pairs with ``OracleDDLColumnMixin`` in :mod:`.mixins.ddl_column`
(the column-definition domain); the drop-table half it used to share a module
with moved to ``OracleTableMixin`` in :mod:`.mixins.ddl_table`, and this
protocol keeps the column half it actually declares.
"""

from typing import Tuple

from typing import Protocol

class OracleDDLColumnSupport(Protocol):
    """Auto-generated capability protocol (P7)."""

    def format_column_definition(self, expr: 'ColumnDefinition') -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def format_table_constraint(self, expr: 'TableConstraint') -> Tuple[str, tuple]:
        ...  # pragma: no cover

# src/rhosocial/activerecord/backend/impl/oracle/mixins/dql.py
class OracleDQLMixin:
    __capability_kind__ = "container"

    def supports_having_without_group_by(self) -> bool:
        """Oracle applies HAVING to the whole result as a single group when GROUP BY is absent."""
        return True

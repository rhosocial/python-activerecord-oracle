# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_exchange_suggestion.py
"""Oracle's partition exchange suggestion."""

from __future__ import annotations

from ....expression.objects import Table
from ....suggestion import (
    PartitionExchangeRequest,
    PartitionExchangeSuggestion,
    PartitionProperty,
)
from ..expression.operators.partition_lifecycle import OracleExchangePartitionStatement
from ._common import OraclePartitionSuggestionBase, _refused, _valued

__all__ = ["OraclePartitionExchangeSuggestionMixin"]


class OraclePartitionExchangeSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``EXCHANGE PARTITION ... WITH TABLE``."""

    def suggest_partition_exchange(
        self, request: PartitionExchangeRequest
    ) -> PartitionExchangeSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        target = request.target[0] if len(request.target) == 1 else None
        if not isinstance(target, Table):
            return _refused(
                request,
                PartitionExchangeSuggestion,
                honoured=honoured,
                reasons={PartitionProperty.TARGET: "exchange needs one standalone Table reference"},
            )
        names = list(request.names)
        validation = request.validation
        if validation is False:
            validation_ok = self.supports_exchange_partition_without_validation()
        else:
            validation_ok = self.supports_exchange_partition_with_validation()
        if table is None or not names or not self.supports_exchange_partition():
            return _refused(
                request,
                PartitionExchangeSuggestion,
                honoured=honoured + (PartitionProperty.TARGET,),
                reasons={
                    PartitionProperty.NAMES: "exchange needs a supported table and partition name"
                },
            )
        if not validation_ok:
            return _refused(
                request,
                PartitionExchangeSuggestion,
                honoured=honoured + (PartitionProperty.TARGET, PartitionProperty.NAMES),
                reasons={
                    PartitionProperty.VALIDATION: (
                        "this Oracle version does not spell the requested validation form"
                    )
                },
            )
        operation = OracleExchangePartitionStatement(
            self,
            table,
            str(names[0]),
            target,
            including_indexes=bool(request.including_indexes),
            with_validation=validation is not False,
        )
        return _valued(
            request,
            PartitionExchangeSuggestion,
            (operation,),
            honoured=honoured
            + (
                PartitionProperty.NAMES,
                PartitionProperty.TARGET,
                PartitionProperty.VALIDATION,
            ),
        )

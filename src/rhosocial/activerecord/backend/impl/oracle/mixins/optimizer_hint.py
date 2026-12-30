# src/rhosocial/activerecord/backend/impl/oracle/mixins/optimizer_hint.py
class OracleOptimizerHintMixin(object):
    """Oracle optimizer hint implementation.

    Oracle supports rich optimizer hints via ``/*+ ... */`` comments,
    including INDEX, LEADING, PARALLEL, USE_NL, USE_HASH, HASH_JOIN,
    FIRST_ROWS(n), ALL_ROWS, OPTIMIZER_FEATURES_ENABLE,
    GATHER_PLAN_STATISTICS, and MONITOR.
    """

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def supports_optimizer_hint(self) -> bool:
        return True

    def supports_parallel_hint(self) -> bool:
        return True

    def supports_index_hint(self) -> bool:
        return True

    def supports_leading_hint(self) -> bool:
        return True

    def supports_optimizer_hints(self) -> bool:
        return True

    def supports_hint_with_arguments(self) -> bool:
        return True

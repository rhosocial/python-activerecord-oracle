# src/rhosocial/activerecord/backend/impl/oracle/mixins/vector.py
from typing import Any, Tuple, List, TYPE_CHECKING

from ..protocols.driver_values import ToString

if TYPE_CHECKING:  # pragma: no cover
    from ..expression.functions.vector import OracleVectorLiteralExpression, OracleVectorOperandExpression


class OracleVectorMixin(object):
    """Oracle vector data type implementation (Oracle 23ai+).

    Oracle 23.4 introduces native VECTOR storage with support for
    HNSW (Hierarchical Navigable Small World) vector indexes and
    In-Memory Aggregation for vector similarity search.
    """

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    MAX_VECTOR_DIMENSION = 65535

    SUPPORTED_DISTANCE_METRICS = ('COSINE', 'EUCLIDEAN', 'DOT', 'MANHATTAN', 'HAMMING')

    def supports_vector_type(self) -> bool:
        return self.version_at_least((23, 0, 0))

    def supports_vector_index(self) -> bool:
        return True

    def get_max_vector_dimension(self) -> int:
        return self.MAX_VECTOR_DIMENSION

    #: Metric name -> the switch that answers for it. Oracle's
    #: ``VECTOR_DISTANCE`` grammar names the metric as a string literal, so the
    #: closed set of metrics it accepts is answered by one switch per member.
    _DISTANCE_METRIC_SWITCHES = {
        'COSINE': lambda self: self.supports_vector_distance_metric_cosine(),
        'EUCLIDEAN': lambda self: self.supports_vector_distance_metric_euclidean(),
        'DOT': lambda self: self.supports_vector_distance_metric_dot(),
        'MANHATTAN': lambda self: self.supports_vector_distance_metric_manhattan(),
        'HAMMING': lambda self: self.supports_vector_distance_metric_hamming(),
    }

    def supports_vector_distance_metric_cosine(self) -> bool:
        return 'COSINE' in self.SUPPORTED_DISTANCE_METRICS

    def supports_vector_distance_metric_euclidean(self) -> bool:
        return 'EUCLIDEAN' in self.SUPPORTED_DISTANCE_METRICS

    def supports_vector_distance_metric_dot(self) -> bool:
        return 'DOT' in self.SUPPORTED_DISTANCE_METRICS

    def supports_vector_distance_metric_manhattan(self) -> bool:
        return 'MANHATTAN' in self.SUPPORTED_DISTANCE_METRICS

    def supports_vector_distance_metric_hamming(self) -> bool:
        return 'HAMMING' in self.SUPPORTED_DISTANCE_METRICS

    def _format_vector_literal_value(self, vec: Any) -> str:
        """Format a raw vector value as Oracle VECTOR string literal."""
        if vec is None:
            return 'NULL'
        if isinstance(vec, ToString):
            return vec.to_string()
        try:
            import oracledb  # type: ignore
            if isinstance(vec, oracledb.Vector):
                return str(vec)
        except (ImportError, AttributeError):
            pass
        if isinstance(vec, (list, tuple)):
            return '[' + ','.join(str(v) for v in vec) + ']'
        if isinstance(vec, str):
            return vec
        raise TypeError(f"Cannot format vector literal from {type(vec).__name__}")

    def format_vector_literal_expression(self, expr: "OracleVectorLiteralExpression") -> Tuple[str, tuple]:
        """Format a OracleVectorLiteralExpression as Oracle VECTOR string literal."""
        return self._format_vector_literal_value(expr.vec), ()

    def _format_vector_operand_raw(self, operand: Any, params: List[Any]) -> str:
        """Format a single raw vector operand for embedding in SQL."""
        if operand is None:
            return 'NULL'
        if isinstance(operand, str):
            params.append(operand)
            return self.p()
        if isinstance(operand, ToString):
            params.append(operand.to_string())
            return self.p()
        if isinstance(operand, (list, tuple)):
            params.append('[' + ','.join(str(v) for v in operand) + ']')
            return self.p()
        params.append(operand)
        return self.p()

    def format_vector_operand_expression(self, expr: "OracleVectorOperandExpression") -> Tuple[str, tuple]:
        """Format a OracleVectorOperandExpression into SQL and params."""
        params: List[Any] = []
        sql = self._format_vector_operand_raw(expr.operand, params)
        return sql, tuple(params)

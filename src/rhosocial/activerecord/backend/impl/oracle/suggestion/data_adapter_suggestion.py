# src/rhosocial/activerecord/backend/impl/oracle/suggestion/data_adapter_suggestion.py
"""Oracle's adapter-suggestion answer: the portable baseline plus its own pairs.

The framework defaults are the base; Oracle merges its own pairs on top,
including the neutral families it carries as ``VARCHAR2``/``CLOB`` text. The
answer is the core frozen suggestion value, and the merge is memoised on the
backend instance.

The sparse-enumeration table (``_OracleAdapterTable``) is part of the backend
mixin's contract and stays there; it is imported inside the method so this
module never imports the mixin package at import time.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time
from decimal import Decimal
from uuid import UUID

from rhosocial.activerecord.backend.adapters.bitstring import BitString
from rhosocial.activerecord.backend.adapters.geometry import Geometry
from rhosocial.activerecord.backend.adapters.network import IPAddress, MacAddress
from rhosocial.activerecord.backend.adapters.portable import PORTABLE_TYPE_MAPPINGS
from rhosocial.activerecord.backend.adapters.range import Multirange, Range
from rhosocial.activerecord.backend.adapters.vector import Vector
from rhosocial.activerecord.backend.base.type_adaption import (
    merge_adapter_suggestions,
)
from rhosocial.activerecord.backend.suggestion.definitions.data_adapters import (
    DataAdapterEntry,
    DataAdapterRequest,
    DataAdapterSuggestion,
    data_adapter_answer,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    TypeFallback,
    type_property_reports,
)

__all__ = ["OracleDataAdapterSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_DATA_ADAPTER_REQUEST = DataAdapterRequest()


class OracleDataAdapterSuggestionMixin:
    """Oracle's data-adapter suggestion: defaults plus its own carryings."""

    def suggest_data_adapters(
        self, request: DataAdapterRequest = _DEFAULT_DATA_ADAPTER_REQUEST
    ) -> DataAdapterSuggestion:
        """Provides default type adapter suggestions for Oracle.

        The framework defaults (``PORTABLE_TYPE_MAPPINGS``) are the base;
        Oracle merges its own pairs on top, including the neutral families it
        carries as ``VARCHAR2``/``CLOB`` text. Native scalar types are absent,
        which is the "pass through untouched" contract, with one exception:
        Oracle's ``''``-as-NULL quirk needs a correction adapter for ``str``
        fields, so the ``str`` entry is part of the answer even though the
        cached table hides it from enumeration (see ``_OracleAdapterTable`` in
        ``mixins/backend_mixin.py``). The answer is frozen into a plain
        ``dict``, so the entry has to be present rather than merely reachable
        through the cache's ``get``.
        """
        from ..mixins.backend_mixin import _OracleAdapterTable

        if self._default_suggestions_cache is not None:
            table = self._default_suggestions_cache.fresh_copy()
        else:
            type_mappings = [
                (bool, int),
                (datetime, str),
                (date, str),
                (time, str),
                (Decimal, float),
                (dict, str),
                (list, str),
                # Generic UUID columns are the conventional hyphenated text; RAW(16)
                # storage is selected per column with ``storage_format='bytes'``,
                # not as a default for every UUID field.
                (UUID, str),
                # ``str`` is a native type, but Oracle stores ``''`` as NULL, so a
                # non-Optional ``str`` field reads back ``None`` without its
                # correction adapter. It stays reachable through ``.get(str)``
                # while remaining out of the table's enumeration (see
                # ``_OracleAdapterTable``).
                (str, str),
                # Neutral families: Oracle carries them as text (the native
                # SDO_GEOMETRY / VECTOR / RAW forms are backend-specific topics).
                (Geometry, str),
                (Vector, str),
                (BitString, str),
                (Range, str),
                (Multirange, str),
                (MacAddress, str),
                (IPAddress, str),
            ]

            overrides = list(PORTABLE_TYPE_MAPPINGS) + type_mappings
            suggestions = merge_adapter_suggestions({}, overrides, self.adapter_registry)
            for py_type, db_type in type_mappings:
                if py_type not in suggestions:
                    self.log(
                        logging.DEBUG,
                        f"No adapter found for ({py_type.__name__}, {db_type.__name__}). "
                        "Suggestion will not be provided for this type.",
                    )

            self._default_suggestions_cache = _OracleAdapterTable(suggestions)
            table = self._default_suggestions_cache.fresh_copy()

        entries = {}
        for python_type, pair in table.items():
            if pair is None or pair[0] is None:
                entries[python_type] = DataAdapterEntry.refused(
                    (TypeFallback.SUPPLY_DECLARATION, TypeFallback.NATIVE_PASSTHROUGH),
                    "no adapter is registered for this type; declare one with "
                    "UseAdapter or let the driver bind it natively",
                )
            else:
                entries[python_type] = DataAdapterEntry.valued(*pair)
        # ``str`` is hidden from the cached table's enumeration (it is a native
        # type), but Oracle stores ``''`` as NULL: a non-Optional ``str`` field
        # reads back ``None`` unless this correction entry is reachable through
        # the answer's ``.get(str)``. The answer freezes the table into a plain
        # dict, which drops hidden keys, so carry ``str`` explicitly.
        str_pair = table.get(str)
        if str_pair is not None:
            entries[str] = DataAdapterEntry.valued(*str_pair)
        reports = type_property_reports(request.requested, request.requested)
        return data_adapter_answer(entries, request, DataAdapterSuggestion, reports)

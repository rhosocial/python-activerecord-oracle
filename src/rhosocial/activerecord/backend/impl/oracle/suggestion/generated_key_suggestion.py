# src/rhosocial/activerecord/backend/impl/oracle/suggestion/generated_key_suggestion.py
"""Oracle's generated-key answer.

Oracle has two database-generated key mechanisms: the SQL-standard identity
column from 12c onward and a sequence object from 9i onward. The two are not
interchangeable spellings -- an identity column carries its own parameter
clause, while a sequence is a separate object whose ``NEXTVAL`` the caller
wires into the column default -- so the answer never silently substitutes one
for the other.

``ANY`` names the dialect's documented default: identity when the server has
it, otherwise a sequence plan when sequence objects exist. A caller who names a
mechanism gets that mechanism or a refusal with the real alternatives.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping

from rhosocial.activerecord.backend.suggestion.definitions.generated_key import (
    GeneratedKeyAction,
    GeneratedKeyOrigin,
    GeneratedKeyPreference,
    GeneratedKeyProperty,
    GeneratedKeyRequest,
    GeneratedKeySequencePlan,
    GeneratedKeySuggestion,
    GeneratedMechanism,
    accepted_option_values,
    option_reports,
)
from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
)

from ....expression.statements import IdentityClause

__all__ = ["OracleGeneratedKeySuggestionMixin"]


class OracleGeneratedKeySuggestionMixin:
    """Oracle's answer for a requested generated-key declaration."""

    def _identity_option_probes(self) -> Mapping[Any, bool]:
        """The identity clause's own probes, keyed by the shared option names.

        ``accepted_option_values`` and ``option_reports`` speak the request's
        vocabulary; this is the one place that maps it onto Oracle's identity
        capability probes.
        """
        from rhosocial.activerecord.backend.suggestion.definitions.generated_key import (
            GeneratedKeyOption,
        )

        return {
            GeneratedKeyOption.GENERATION: self.supports_identity_generation_always(),
            GeneratedKeyOption.START: self.supports_identity_start(),
            GeneratedKeyOption.INCREMENT: self.supports_identity_increment(),
            GeneratedKeyOption.MINVALUE: self.supports_identity_minvalue(),
            GeneratedKeyOption.MAXVALUE: self.supports_identity_maxvalue(),
            GeneratedKeyOption.CYCLE: self.supports_identity_cycle(),
        }

    def _sequence_option_probes(self) -> Mapping[Any, bool]:
        """The sequence option probes, keyed by the shared option names.

        A sequence has no generation mode, so ``generation`` is refused: the
        caller's ``ALWAYS``/``BY DEFAULT`` request belongs to an identity
        clause, not to ``CREATE SEQUENCE``.
        """
        from rhosocial.activerecord.backend.suggestion.definitions.generated_key import (
            GeneratedKeyOption,
        )

        return {
            GeneratedKeyOption.GENERATION: False,
            GeneratedKeyOption.START: self.supports_sequence_start(),
            GeneratedKeyOption.INCREMENT: self.supports_sequence_increment(),
            GeneratedKeyOption.MINVALUE: self.supports_sequence_minvalue(),
            GeneratedKeyOption.MAXVALUE: self.supports_sequence_maxvalue(),
            GeneratedKeyOption.CYCLE: self.supports_sequence_cycle(),
        }

    def _identity_available(self) -> bool:
        """Whether this version accepts ``GENERATED ... AS IDENTITY``."""
        return self.supports_identity_column()

    def _sequence_available(self) -> bool:
        """Whether this version has a ``CREATE SEQUENCE`` object to offer."""
        return self.supports_sequence() and self.supports_create_sequence()

    def _available_mechanisms(self) -> tuple:
        """The mechanisms this version can actually honour, in answer order."""
        mechanisms = []
        if self._identity_available():
            mechanisms.append(GeneratedMechanism.IDENTITY)
        if self._sequence_available():
            mechanisms.append(GeneratedMechanism.SEQUENCE)
        return tuple(mechanisms)

    @staticmethod
    def _reports(request: GeneratedKeyRequest, honoured: tuple, reasons: dict) -> tuple:
        """One report per requested property, in request order."""
        return suggestion_property_reports(
            [property_.value for property_ in request.requested],
            list(honoured),
            reasons,
        )

    def _identity_answer(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Declare the column with Oracle's parameterised identity clause."""
        probes = self._identity_option_probes()
        values: Dict[str, Any] = accepted_option_values(request.options, probes)
        # ``IdentityClause`` takes the generation mode positionally, so it is
        # lifted out of the surviving options rather than passed twice.
        generation = values.pop("generation", "BY DEFAULT")
        reports = self._reports(
            request,
            (
                GeneratedKeyProperty.PREFERENCE,
                GeneratedKeyProperty.OPTIONS,
                GeneratedKeyProperty.STORAGE_TYPE,
            ),
            {
                GeneratedKeyProperty.SEQUENCE.value: (
                    "the identity clause creates no separate sequence object"
                ),
            },
        )
        return GeneratedKeySuggestion.valued(
            GeneratedMechanism.IDENTITY,
            GeneratedKeyOrigin.NATIVE,
            GeneratedKeyAction.GENERATE,
            storage_type=request.default_type,
            clause=IdentityClause(self, generation, **values),
            options=option_reports(request.options, probes, "IDENTITY"),
            property_reports=reports,
        )

    def _sequence_answer(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Return the sequence recipe; the column itself carries no clause."""
        probes = self._sequence_option_probes()
        reports = option_reports(request.options, probes, "SEQUENCE")
        property_reports = self._reports(
            request,
            (
                GeneratedKeyProperty.PREFERENCE,
                GeneratedKeyProperty.OPTIONS,
                GeneratedKeyProperty.SEQUENCE,
            ),
            {
                GeneratedKeyProperty.STORAGE_TYPE.value: (
                    "the column keeps its own declaration; the sequence supplies the value"
                ),
            },
        )
        return GeneratedKeySuggestion.valued(
            GeneratedMechanism.SEQUENCE,
            GeneratedKeyOrigin.NATIVE,
            GeneratedKeyAction.NO_ACTION,
            options=reports,
            sequence=GeneratedKeySequencePlan(
                create=True,
                name=None,
                schema=request.namespace,
                owned_by=request.owner,
                options=reports,
            ),
            property_reports=property_reports,
        )

    def _no_action_answer(
        self,
        request: GeneratedKeyRequest,
        reason: str,
        preference_honoured: bool = False,
    ) -> GeneratedKeySuggestion:
        """Answer a request on a version with no mechanism.

        ``ANY`` is not an explicit preference, so a server with neither
        mechanism gets ``NO_ACTION`` rather than a fabricated answer.
        """
        honoured = [GeneratedKeyProperty.OPTIONS]
        reasons = {
            GeneratedKeyProperty.SEQUENCE.value: reason,
            GeneratedKeyProperty.STORAGE_TYPE.value: reason,
        }
        if preference_honoured:
            honoured.append(GeneratedKeyProperty.PREFERENCE)
        else:
            reasons[GeneratedKeyProperty.PREFERENCE.value] = reason
        return GeneratedKeySuggestion.no_action(
            reason=reason,
            options=option_reports(request.options, {}, "NO_ACTION"),
            property_reports=self._reports(request, tuple(honoured), reasons),
        )

    def _refuse(
        self,
        request: GeneratedKeyRequest,
        preference: GeneratedKeyPreference,
        reason: str,
    ) -> GeneratedKeySuggestion:
        """Refuse an explicit preference, naming the mechanisms that do exist."""
        alternatives = self._available_mechanisms()
        if not alternatives:
            # A refusal must name an alternative; with none to name, the honest
            # answer is "no action" rather than an empty-handed refusal.
            return self._no_action_answer(request, reason)
        return GeneratedKeySuggestion.refused(
            alternatives=alternatives,
            reason=reason,
            options=option_reports(request.options, {}, preference.value),
            property_reports=self._reports(
                request,
                (GeneratedKeyProperty.OPTIONS,),
                {
                    GeneratedKeyProperty.PREFERENCE.value: reason,
                    GeneratedKeyProperty.SEQUENCE.value: reason,
                    GeneratedKeyProperty.STORAGE_TYPE.value: reason,
                },
            ),
        )

    def suggest_generated_key(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Answer with identity, a sequence recipe, or a refusal.

        ``ANY`` selects identity where the version supports it and falls back
        to a sequence plan otherwise. An explicit ``SEQUENCE`` request is
        honoured independently of identity, so a 12c+ caller can still ask for
        the object-based mechanism. ``AUTO_INCREMENT`` and ``SERIAL`` are
        refused with the real alternatives; neither is an Oracle spelling.
        """
        preference = request.preference

        if preference is GeneratedKeyPreference.ANY:
            if self._identity_available():
                return self._identity_answer(request)
            if self._sequence_available():
                return self._sequence_answer(request)
            return self._no_action_answer(
                request,
                "this Oracle version has neither a GENERATED ... AS IDENTITY "
                "clause nor a CREATE SEQUENCE object",
            )

        if preference is GeneratedKeyPreference.IDENTITY:
            if self._identity_available():
                return self._identity_answer(request)
            if self._sequence_available():
                reason = (
                    "Oracle has no GENERATED ... AS IDENTITY before 12c; "
                    "use a SEQUENCE object and wire its NEXTVAL into the "
                    "column default"
                )
            else:
                reason = (
                    "this Oracle version has neither a GENERATED ... AS IDENTITY "
                    "clause nor a CREATE SEQUENCE object"
                )
            return self._refuse(request, preference, reason)

        if preference is GeneratedKeyPreference.SEQUENCE:
            if self._sequence_available():
                return self._sequence_answer(request)
            if self._identity_available():
                reason = (
                    "this Oracle version has no CREATE SEQUENCE object; "
                    "declare the key with GENERATED ... AS IDENTITY instead"
                )
            else:
                reason = (
                    "this Oracle version has neither a GENERATED ... AS IDENTITY "
                    "clause nor a CREATE SEQUENCE object"
                )
            return self._refuse(request, preference, reason)

        if preference is GeneratedKeyPreference.AUTO_INCREMENT:
            if self._identity_available():
                reason = (
                    "Oracle has no AUTO_INCREMENT column marker; declare the key "
                    "with GENERATED ... AS IDENTITY instead"
                )
            elif self._sequence_available():
                reason = (
                    "Oracle has no AUTO_INCREMENT column marker; use a SEQUENCE "
                    "object and wire its NEXTVAL into the column default"
                )
            else:
                reason = (
                    "Oracle has no AUTO_INCREMENT column marker and this version "
                    "has neither a generated-key mechanism"
                )
            return self._refuse(request, preference, reason)

        # SERIAL is a PostgreSQL type family, not an Oracle mechanism.
        if self._identity_available():
            reason = (
                "SERIAL is a PostgreSQL type, not an Oracle mechanism; declare "
                "the key with GENERATED ... AS IDENTITY instead"
            )
        elif self._sequence_available():
            reason = (
                "SERIAL is a PostgreSQL type, not an Oracle mechanism; use a "
                "SEQUENCE object and wire its NEXTVAL into the column default"
            )
        else:
            reason = (
                "SERIAL is a PostgreSQL type, not an Oracle mechanism, and this "
                "Oracle version has neither a generated-key mechanism"
            )
        return self._refuse(request, preference, reason)

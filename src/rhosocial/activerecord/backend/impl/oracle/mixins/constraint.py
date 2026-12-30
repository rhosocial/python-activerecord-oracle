# src/rhosocial/activerecord/backend/impl/oracle/mixins/constraint.py
"""Oracle constraint capability switches.

This is the constraint domain, the one core names ``mixins/constraint``: the
probes that say whether a constraint *feature* exists on this engine. The
constraint-state actions (``ENABLE``/``DISABLE``/``MODIFY CONSTRAINT ...``) are
a separate domain in :mod:`.constraint_state`, and the out-of-line constraint
formatter that consults these probes is ``format_table_constraint`` in
:mod:`.ddl_column`. Keeping the probes here stops the constraint capability
from taking a neighbouring domain's group name.
"""


class OracleConstraintMixin:
    """Constraint capability probes for Oracle."""

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def supports_check_constraint(self) -> bool:
        """Whether CHECK constraints are supported *and enforced*. True.

        Measured on 21c XE 21.3.0.0.0 (18c and 23c agree): ``ALTER TABLE t ADD
        CONSTRAINT cc CHECK (v > 0)`` is accepted, ``user_constraints``
        records the ``C`` row as ``ENABLED``, and a violating INSERT is
        refused with ``ORA-02290: check constraint (...) violated``. So it is
        enforced, not merely accepted -- which is the distinction the probe
        asks about.

        The same measurement also settles the deferral question for CHECK:
        ``... CHECK (v > 0) DEFERRABLE INITIALLY DEFERRED`` is accepted, and
        the failure then moves to COMMIT as ``ORA-02091`` wrapping
        ``ORA-02290``. See ``OracleFeaturesMixin.supports_deferrable_constraint``
        and its per-kind siblings.
        """
        return True

    def supports_foreign_key_on_delete(self) -> bool:
        """``ON DELETE`` is accepted, but only for CASCADE and SET NULL.

        Measured on 21c XE (18c and 23c agree): the inline
        ``col NUMBER REFERENCES r(id) ON DELETE CASCADE`` and
        ``... ON DELETE SET NULL`` are accepted and the dictionary records
        ``delete_rule = 'CASCADE'`` / ``'SET NULL'``; ``ON DELETE RESTRICT``
        and ``ON DELETE NO ACTION`` are refused with ``ORA-00905: missing
        keyword`` (23c: ``ORA-02000: missing CASCADE keyword``) and
        ``ON DELETE SET DEFAULT`` with ``ORA-03001: unimplemented feature``.
        Oracle's ``references_clause`` has exactly one action branch,
        ``[ ON DELETE { CASCADE | SET NULL } ]``.

        This probe answers the coarse question, so it stays ``True``; the
        per-action narrowing lives on the referential-action probes declared
        in ``features.py``, and the ``format_table_constraint`` path in
        :mod:`.ddl_column` still refuses any action the backend cannot spell.
        """
        return True

    def supports_foreign_key_on_update(self) -> bool:
        """Oracle does not support FOREIGN KEY ``ON UPDATE``.

        There is no ``ON UPDATE`` branch in ``references_clause`` at all.
        Measured on 18c / 21c XE / 23c: ``ON UPDATE CASCADE`` and
        ``ON UPDATE RESTRICT`` are refused at the ``UPDATE`` keyword with
        ``ORA-00905: missing keyword`` on 18c/21c and ``ORA-02000: missing
        DELETE keyword`` on 23c.
        """
        return False

    def supports_fk_match(self) -> bool:
        """Oracle does not support FOREIGN KEY ``MATCH``.

        Measured on 21c XE: inline ``MATCH FULL`` / ``MATCH SIMPLE`` /
        ``MATCH PARTIAL`` are each refused with ``ORA-00907: missing right
        parenthesis``, and the out-of-line form with ``ORA-01735: invalid
        ALTER TABLE option``.  Same on 18c and 23c.
        """
        return False

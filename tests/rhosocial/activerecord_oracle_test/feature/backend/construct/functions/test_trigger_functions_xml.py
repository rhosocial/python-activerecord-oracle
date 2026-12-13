# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/functions/test_trigger_functions_xml.py
"""Offline snapshot tests for Oracle trigger DDL (mixins/trigger.py),
function-call formatting (mixins/functions.py + functions/*) and the
XMLType helper (types/xml.py).
"""
import pytest
from xml.etree.ElementTree import Element

from rhosocial.activerecord.backend.expression.value_types.parameter import Parameter
from rhosocial.activerecord.backend.expression.column_types.column import Column
from rhosocial.activerecord.backend.expression.functions.function_call import FunctionCall
from rhosocial.activerecord.backend.expression.objects import Function, Table, Trigger
from rhosocial.activerecord.backend.expression.statements.ddl_trigger import (
    CreateTriggerStatement, DropTriggerStatement, TriggerEvent, TriggerLevel,
    TriggerTiming,
)
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.functions import analytic
from rhosocial.activerecord.backend.impl.oracle.functions import json as json_funcs
from rhosocial.activerecord.backend.impl.oracle.functions import string as string_funcs
from rhosocial.activerecord.backend.impl.oracle.type_values.xml import OracleXMLType
from rhosocial.activerecord.backend.expression.types import TextType


@pytest.fixture
def dialect() -> OracleDialect:
    return OracleDialect(version=(23, 0, 0))


def _trigger(dialect: OracleDialect, **kwargs) -> CreateTriggerStatement:
    """Build a trigger; the three objects it names are built from the dialect."""
    defaults = dict(
        trigger=Trigger(dialect, "trg"), table=Table(dialect, "t"),
        timing=TriggerTiming.BEFORE, events=[TriggerEvent.INSERT],
        function=Function(dialect, "proc"), level=TriggerLevel.ROW,
    )
    defaults.update(kwargs)
    return CreateTriggerStatement(dialect=dialect, **defaults)


class TestTriggerCapabilities:
    def test_basic_capabilities(self):
        d = OracleDialect(version=(23, 0, 0))
        assert d.supports_trigger()
        assert d.supports_instead_of_trigger()
        assert d.supports_system_trigger()
        assert d.supports_disable_trigger()
        assert d.supports_trigger_body_plsql()

    def test_compound_trigger_version_gate(self):
        assert OracleDialect(version=(11, 1, 0)).supports_compound_trigger()
        assert not OracleDialect(version=(10, 2, 0)).supports_compound_trigger()


class TestCreateTriggerFormatting:
    def test_row_trigger_with_call(self, dialect):
        expr = _trigger(dialect, trigger=Trigger(dialect, "trg_audit"),
                        table=Table(dialect, "customers"),
                        events=[TriggerEvent.INSERT, TriggerEvent.UPDATE],
                        function=Function(dialect, "audit_proc"))
        sql, params = expr.to_sql()
        assert sql == (
            'CREATE OR REPLACE TRIGGER "TRG_AUDIT" BEFORE INSERT OR UPDATE '
            'ON "CUSTOMERS" FOR EACH ROW CALL "AUDIT_PROC"'
        )
        assert params == ()

    def test_update_of_columns(self, dialect):
        expr = _trigger(dialect, table=Table(dialect, "orders"),
                        events=[TriggerEvent.UPDATE],
                        function=Function(dialect, "do_it"),
                        update_columns=["status", "note"])
        sql, _ = expr.to_sql()
        assert sql == (
            'CREATE OR REPLACE TRIGGER "TRG" BEFORE UPDATE OF "STATUS", '
            '"NOTE" ON "ORDERS" FOR EACH ROW CALL "DO_IT"'
        )

    def test_instead_of_trigger_on_view(self, dialect):
        expr = _trigger(dialect, trigger=Trigger(dialect, "TRG"),
                        table=Table(dialect, "v"),
                        timing=TriggerTiming.INSTEAD_OF,
                        events=[TriggerEvent.INSERT],
                        function=Function(dialect, "p"),
                        level=TriggerLevel.STATEMENT)
        sql, _ = expr.to_sql()
        assert sql == 'CREATE OR REPLACE TRIGGER "TRG" INSTEAD OF INSERT ON "V" CALL "P"'

    def test_statement_level_becomes_compound_when_supported(self, dialect):
        expr = _trigger(dialect, level=TriggerLevel.STATEMENT)
        sql, _ = expr.to_sql()
        assert sql == ('CREATE OR REPLACE TRIGGER "TRG" BEFORE INSERT ON "T" COMPOUND TRIGGER CALL "PROC"')

    def test_statement_level_before_11g_not_implemented(self):
        old = OracleDialect(version=(10, 2, 0))
        expr = _trigger(old, function=Function(old, "proc"),
                        level=TriggerLevel.STATEMENT)
        with pytest.raises(NotImplementedError):
            expr.to_sql()

    def test_referencing_clause_not_implemented(self, dialect):
        expr = _trigger(dialect, referencing="REFERENCING NEW AS N")
        with pytest.raises(NotImplementedError):
            expr.to_sql()

    def test_condition_clause_not_implemented(self, dialect):
        expr = _trigger(dialect, condition="1 > 0")
        with pytest.raises(NotImplementedError):
            expr.to_sql()


class TestDropAndToggleTriggers:
    def test_drop_trigger(self, dialect):
        sql, params = DropTriggerStatement(dialect, Trigger(dialect, "trg_x")).to_sql()
        assert sql == 'DROP TRIGGER "TRG_X"'
        assert params == ()

    def test_drop_if_exists_renders_from_23ai(self, dialect):
        expr = DropTriggerStatement(dialect, Trigger(dialect, "trg_x"), if_exists=True)
        assert expr.to_sql() == ('DROP TRIGGER IF EXISTS "TRG_X"', ())

    def test_drop_if_exists_below_floor_refused(self):
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        old = OracleDialect(version=(19, 0, 0))
        expr = DropTriggerStatement(old, Trigger(old, "trg_x"), if_exists=True)
        with pytest.raises(UnsupportedFeatureError, match="DROP TRIGGER IF EXISTS"):
            expr.to_sql()

    def test_disable_and_enable(self, dialect):
        from rhosocial.activerecord.backend.impl.oracle.expression.statements.trigger import (
            OracleDisableTriggerStatement,
            OracleEnableTriggerStatement,
        )
        assert OracleDisableTriggerStatement(dialect, Trigger(dialect, "trg_a")).to_sql() == \
            ('ALTER TRIGGER "TRG_A" DISABLE', ())
        assert OracleEnableTriggerStatement(dialect, Trigger(dialect, "trg_a")).to_sql() == \
            ('ALTER TRIGGER "TRG_A" ENABLE', ())


class TestOracleFunctionFormatMixin:
    def test_listagg_plain(self, dialect):
        func = analytic.listagg(dialect, Column(dialect, "ename"), ",")
        assert func.to_sql() == ('LISTAGG("ENAME", ?)', (",",))

    def test_listagg_distinct_within_group_overflow(self, dialect):
        from rhosocial.activerecord.backend.impl.oracle.expression.functions import (
            OracleListaggFunction,
        )

        func = OracleListaggFunction(
            dialect,
            Column(dialect, "e"),
            Parameter(dialect, ";"),
            is_distinct=True,
            within_group_order_by="e",
            on_overflow="TRUNCATE",
        )
        sql, params = func.to_sql()
        # ON OVERFLOW sits inside the argument list. Oracle's grammar puts it
        # there and nowhere else -- the form with it after WITHIN GROUP is
        # ORA-00923. See test_listagg_overflow_placement.py.
        assert sql == ("LISTAGG(DISTINCT \"E\", ? ON OVERFLOW TRUNCATE) WITHIN GROUP (ORDER BY e)")
        assert params == (";",)

    def test_percentile_cont_and_disc(self, dialect):
        cont = analytic.percentile_cont(dialect, 0.5, "sal")
        assert cont.to_sql() == ("PERCENTILE_CONT(?) WITHIN GROUP (ORDER BY sal)",
                                 (0.5,))
        disc = analytic.percentile_disc(dialect, 0.5, "sal DESC")
        assert disc.to_sql() == ("PERCENTILE_DISC(?) WITHIN GROUP (ORDER BY sal DESC)",
                                 (0.5,))

    def test_json_table_with_columns(self, dialect):
        func = json_funcs.json_table(
            dialect, Column(dialect, "doc"), "$",
            "ROW PATH 'x' COLUMNS (a VARCHAR2(10))",
        )
        assert func.to_sql() == (
            'JSON_TABLE("DOC", ? COLUMNS (ROW PATH \'x\' COLUMNS (a VARCHAR2(10))))',
            ("$",),
        )

    def test_json_table_without_columns(self, dialect):
        from rhosocial.activerecord.backend.impl.oracle.expression.functions import (
            OracleJsonTableFunction,
        )

        func = OracleJsonTableFunction(
            dialect, Column(dialect, "doc"), Parameter(dialect, "$")
        )
        assert func.to_sql() == ('JSON_TABLE("DOC", ?)', ("$",))

    def test_plain_function_falls_back_to_generic(self, dialect):
        func = FunctionCall(dialect, "UPPER", Column(dialect, "name"))
        assert func.to_sql() == ('UPPER("NAME")', ())

    def test_alias_appended(self, dialect):
        func = FunctionCall(dialect, "UPPER", Column(dialect, "name"),
                                 alias="U")
        assert func.to_sql() == ('UPPER("NAME") AS "U"', ())

    def test_cast_types_wrap_result(self, dialect):
        func = FunctionCall(dialect, "MAX", Column(dialect, "v"))
        # CLOB is TextType's "clob" spelling, not a class of its own.
        func = func.cast(TextType(dialect, spelling="clob"))
        assert func.to_sql() == ('CAST(MAX("V") AS CLOB)', ())


class TestStringFunctionFactories:
    def test_char_length_keeps_the_default_length_spelling(self, dialect):
        """Oracle's LENGTH counts characters, which is CHAR_LENGTH's own
        semantics -- LENGTHB is the byte counter -- so the core default
        spelling is the right one and this dialect overrides nothing."""
        from rhosocial.activerecord.backend.expression.functions.string import (
            CharLengthFunction,
        )

        sql, params = CharLengthFunction(dialect, Column(dialect, "name")).to_sql()
        assert sql == 'LENGTH("NAME")'
        assert params == ()

    def test_coalesce_builds_the_classed_node(self, dialect):
        """COALESCE is a classed core node now, so the factory builds
        CoalesceFunction rather than hanging the name on a generic call."""
        from rhosocial.activerecord.backend.expression.functions.string import (
            CoalesceFunction,
        )
        from rhosocial.activerecord.backend.impl.oracle.functions.null import (
            coalesce_oracle,
        )

        call = coalesce_oracle(
            dialect, Column(dialect, "a"), Parameter(dialect, 0)
        )
        assert isinstance(call, CoalesceFunction)
        assert call.to_sql() == ('COALESCE("A", ?)', (0,))

    def test_decode_with_default(self, dialect):
        call = string_funcs.decode_expr(dialect, Column(dialect, "status"),
                                        "A", 1, "B", 2, default=0)
        assert call.to_sql() == ('DECODE("STATUS", ?, ?, ?, ?, ?)',
                                 ("A", 1, "B", 2, 0))

    def test_decode_without_default(self, dialect):
        call = string_funcs.decode_expr(dialect, Column(dialect, "status"), "A", 1)
        assert call.to_sql() == ('DECODE("STATUS", ?, ?)', ("A", 1))

    def test_regexp_substr(self, dialect):
        basic = string_funcs.regexp_substr(dialect, Column(dialect, "name"), "[0-9]+")
        assert basic.to_sql() == ('REGEXP_SUBSTR("NAME", ?, ?, ?)', ("[0-9]+", 1, 1))
        full = string_funcs.regexp_substr(dialect, Column(dialect, "name"),
                                          "[0-9]+", 2, 3, "i")
        assert full.to_sql() == ('REGEXP_SUBSTR("NAME", ?, ?, ?, ?)',
                                 ("[0-9]+", 2, 3, "i"))

    def test_regexp_instr(self, dialect):
        call = string_funcs.regexp_instr(dialect, Column(dialect, "col1"), "x", 1, 1, 1)
        assert call.to_sql() == ('REGEXP_INSTR("COL1", ?, ?, ?, ?)', ("x", 1, 1, 1))

    def test_regexp_like(self, dialect):
        plain = string_funcs.regexp_like(dialect, Column(dialect, "email"), ".+@.+")
        assert plain.to_sql() == ('REGEXP_LIKE("EMAIL", ?)', (".+@.+",))
        flagged = string_funcs.regexp_like(dialect, Column(dialect, "email"), ".+@.+", "i")
        assert flagged.to_sql() == ('REGEXP_LIKE("EMAIL", ?, ?)', (".+@.+", "i"))

    def test_regexp_replace(self, dialect):
        call = string_funcs.regexp_replace(dialect, Column(dialect, "phone"), "-", "", 1, 0)
        assert call.to_sql() == ('REGEXP_REPLACE("PHONE", ?, ?, ?, ?)', ("-", "", 1, 0))

    def test_regexp_count(self, dialect):
        call = string_funcs.regexp_count(dialect, Column(dialect, "txt"), "a", 1, "i")
        assert call.to_sql() == ('REGEXP_COUNT("TXT", ?, ?, ?)', ("a", 1, "i"))


class TestJsonScalarFactories:
    def test_json_value(self, dialect):
        call = json_funcs.json_value(dialect, Column(dialect, "doc"), "$.a")
        # The path is inline: Oracle refuses a bound one with ORA-40454.
        assert call.to_sql() == ("JSON_VALUE(\"DOC\", '$.a')", ())

    def test_json_query_and_exists(self, dialect):
        query = json_funcs.json_query(dialect, Column(dialect, "doc"), "$.a[*]")
        assert query.to_sql() == ("JSON_QUERY(\"DOC\", '$.a[*]')", ())
        exists = json_funcs.json_exists(dialect, Column(dialect, "doc"), "$.a")
        assert exists.to_sql() == ("JSON_EXISTS(\"DOC\", '$.a')", ())

    def test_json_value_with_returning_clause(self, dialect):
        call = json_funcs.json_value(dialect, Column(dialect, "doc"), "$.a",
                                     "VARCHAR2(100)")
        assert call.to_sql() == (
            "JSON_VALUE(\"DOC\", '$.a' RETURNING VARCHAR2(100))", (),
        )

    def test_json_query_with_returning_clause(self, dialect):
        call = json_funcs.json_query(dialect, Column(dialect, "doc"), "$.a[*]", "CLOB")
        assert call.to_sql() == (
            "JSON_QUERY(\"DOC\", '$.a[*]' RETURNING CLOB)", (),
        )


VALID_XML = '<root><name>John</name><item id="7">a</item></root>'


class TestOracleXMLType:
    def test_validity_flag(self):
        assert OracleXMLType(VALID_XML).is_valid is True
        assert OracleXMLType("not xml <").is_valid is False

    def test_extract_element_text(self):
        doc = OracleXMLType(VALID_XML)
        # The path namespace starts below the root element.
        assert doc.extract("/name") == "John"
        assert doc.extract("/missing") is None

    def test_extract_attribute(self):
        doc = OracleXMLType(VALID_XML)
        assert doc.extract("/item/@id") == "7"
        assert doc.extract("/name/@id") is None

    def test_extract_empty_path_returns_content(self):
        doc = OracleXMLType(VALID_XML)
        assert doc.extract("/") == VALID_XML

    def test_exists(self):
        doc = OracleXMLType(VALID_XML)
        assert doc.exists("/name") is True
        assert doc.exists("/nope") is False

    def test_to_string_preserves_document(self):
        assert OracleXMLType(VALID_XML).to_string() == VALID_XML
        invalid = OracleXMLType("plain text")
        assert invalid.to_string() == "plain text"

    def test_get_element_and_children(self):
        doc = OracleXMLType(VALID_XML)
        element = doc.get_element("/name")
        assert element is not None and element.tag == "name"
        assert doc.get_element("/missing") is None
        assert len(doc.get_children()) == 2
        assert doc.get_children("/missing") == []

    def test_from_element_round_trip(self):
        source = Element("top")
        doc = OracleXMLType.from_element(source)
        assert doc.content == "<top />"
        assert doc.root is source

    def test_from_dict_nested_structures(self):
        doc = OracleXMLType.from_dict({"a": 1, "b": {"c": ["x", "y"]}, "d": None})
        assert doc.content == ("<root><a>1</a><b><c><item>x</item>"
                               "<item>y</item></c></b><d>None</d></root>")
        assert doc.extract("/a") == "1"
        assert doc.extract("/b/c/item") == "x"

    def test_empty_content_is_invalid_but_inert(self):
        doc = OracleXMLType("")
        assert doc.is_valid is False
        assert doc.extract("/a") is None

# src/rhosocial/activerecord/backend/impl/oracle/expression/statements/ddl/routine.py
"""Oracle PL/SQL routine and package DDL expressions.

This module defines backend-specific expressions for Oracle stored
procedures, functions and packages:

* ``OracleRoutineParameterMode`` / ``OracleRoutineParameter`` — formal
  parameter declarations (name, optional ``IN``/``OUT``/``IN OUT`` mode,
  data type).
* ``OracleCreateProcedureStatement`` — ``CREATE [OR REPLACE] PROCEDURE
  p (x IN NUMBER) AS ...``.
* ``OracleCreateFunctionStatement`` — ``CREATE [OR REPLACE] FUNCTION
  f (x NUMBER) RETURN NUMBER AS ...``.
* ``OracleCreatePackageStatement`` — ``CREATE [OR REPLACE] PACKAGE pk
  AS ...``.
* ``OracleCreatePackageBodyStatement`` — ``CREATE [OR REPLACE] PACKAGE
  BODY pk AS ...``.
* ``OracleDropRoutineObjectType`` / ``OracleDropRoutineStatement`` —
  ``DROP PROCEDURE/FUNCTION/PACKAGE [BODY] ...``.

Routine bodies are passed through verbatim as raw PL/SQL strings; the
``AS`` / ``IS`` separator is chosen through the ``keyword`` argument.

All expressions delegate SQL generation to the dialect through the public
``format_*`` formatters implemented by ``OracleRoutineMixin``.
"""
from __future__ import annotations

from enum import Enum
from typing import List, Optional, TYPE_CHECKING, Union

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression
from rhosocial.activerecord.backend.expression.objects import (
    Function,
    Procedure,
    RoutineObject,
)

from ...objects import OraclePackage

if TYPE_CHECKING:  # pragma: no cover
    from ....dialect import OracleDialect


class OracleRoutineParameterMode(str, Enum):
    """Oracle routine parameter direction modes.

    A word, carried by the artifact as the str it is: ``(str, Enum)`` alone
    is not enough, because ``Enum.__str__`` wins over the mixin and writes
    ``OracleRoutineParameterMode.IN`` -- a name nothing on the wire can read.
    """

    __str__ = str.__str__

    IN = "IN"
    OUT = "OUT"
    IN_OUT = "IN OUT"


def normalize_routine_parameter_mode(
    mode: Union[str, OracleRoutineParameterMode],
) -> OracleRoutineParameterMode:
    """A member passes through; the word it carries becomes that member.

    The artifact carries the word, so a constructor reading one back gets a
    str and must be able to spell the member from it.
    """
    if isinstance(mode, OracleRoutineParameterMode):
        return mode
    normalized = str(mode).strip().upper()
    if normalized in OracleRoutineParameterMode._value2member_map_:
        return OracleRoutineParameterMode(normalized)
    raise ValueError(
        f"unsupported routine parameter mode: {mode!r}; expected one of "
        f"{[member.value for member in OracleRoutineParameterMode]}"
    )


class OracleRoutineParameter:
    """A formal parameter declaration for an Oracle routine.

    Args:
        name: the parameter name.
        data_type: the SQL data type, e.g. ``NUMBER`` or ``VARCHAR2(10)``.
        mode: ``IN``, ``OUT`` or ``IN OUT``; ``None`` renders no mode
            clause (Oracle defaults to ``IN``).

    Raises:
        ValueError: if ``name`` or ``data_type`` is empty.
        TypeError: if ``mode`` is not an :class:`OracleRoutineParameterMode`.
    """

    def __init__(
        self,
        name: str,
        data_type: str,
        mode: Optional[OracleRoutineParameterMode] = None,
    ):
        if not isinstance(name, str) or not name.strip():
            raise ValueError("parameter name must be a non-empty string")
        if not isinstance(data_type, str) or not data_type.strip():
            raise ValueError("parameter data_type must be a non-empty string")
        if mode is not None:
            mode = normalize_routine_parameter_mode(mode)
        self.name = name
        self.data_type = data_type
        self.mode = mode


class OracleCreateProcedureStatement(BaseExpression):
    """Oracle ``CREATE [OR REPLACE] PROCEDURE ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        procedure: the procedure to create, carrying its owner when it is not
            the caller's own.
        body: the PL/SQL body as a raw string, e.g. ``"BEGIN NULL; END;"``.
        parameters: optional list of :class:`OracleRoutineParameter`.
        or_replace: emit ``OR REPLACE`` (default True).
        keyword: the ``AS`` / ``IS`` separator between the signature and
            the body.

    Raises:
        TypeError: if ``procedure`` is not a ``Procedure``, or ``body`` is empty.
        ValueError: if ``body`` is empty or ``keyword`` is not ``AS``/``IS``.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        procedure: Procedure,
        body: str,
        parameters: Optional[List[OracleRoutineParameter]] = None,
        or_replace: bool = True,
        keyword: str = "AS",
    ):
        super().__init__(dialect)
        if not isinstance(procedure, Procedure):
            raise TypeError(
                f"procedure must be a Procedure, got {type(procedure).__name__}"
            )
        if not isinstance(body, str) or not body.strip():
            raise ValueError("body must be a non-empty string")
        if keyword not in ("AS", "IS"):
            raise ValueError("keyword must be 'AS' or 'IS'")
        self.procedure = procedure
        self.body = body
        self.parameters = list(parameters) if parameters else []
        self.or_replace = bool(or_replace)
        self.keyword = keyword

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_procedure_statement"


class OracleCreateFunctionStatement(BaseExpression):
    """Oracle ``CREATE [OR REPLACE] FUNCTION ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        function: the function to create, carrying its owner when it is not the
            caller's own.
        return_type: the SQL return data type, e.g. ``NUMBER``.
        body: the PL/SQL body as a raw string.
        parameters: optional list of :class:`OracleRoutineParameter`.
        or_replace: emit ``OR REPLACE`` (default True).
        return_keyword: ``RETURN`` (Oracle syntax) or ``RETURNS`` spelling.
        keyword: the ``AS`` / ``IS`` separator between the signature and
            the body.

    Raises:
        TypeError: if ``function`` is not a ``Function``.
        ValueError: if ``return_type`` or ``body`` is empty, or ``keyword`` /
            ``return_keyword`` is invalid.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        function: Function,
        return_type: str,
        body: str,
        parameters: Optional[List[OracleRoutineParameter]] = None,
        or_replace: bool = True,
        return_keyword: str = "RETURN",
        keyword: str = "AS",
    ):
        super().__init__(dialect)
        if not isinstance(function, Function):
            raise TypeError(
                f"function must be a Function, got {type(function).__name__}"
            )
        if not isinstance(return_type, str) or not return_type.strip():
            raise ValueError("return_type must be a non-empty string")
        if not isinstance(body, str) or not body.strip():
            raise ValueError("body must be a non-empty string")
        if return_keyword not in ("RETURN", "RETURNS"):
            raise ValueError("return_keyword must be 'RETURN' or 'RETURNS'")
        if keyword not in ("AS", "IS"):
            raise ValueError("keyword must be 'AS' or 'IS'")
        self.function = function
        self.return_type = return_type
        self.body = body
        self.parameters = list(parameters) if parameters else []
        self.or_replace = bool(or_replace)
        self.return_keyword = return_keyword
        self.keyword = keyword

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_function_statement"


class OracleCreatePackageStatement(BaseExpression):
    """Oracle ``CREATE [OR REPLACE] PACKAGE ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        package: the package to create, carrying its owner when it is not the
            caller's own. A package is a container of routines rather than a
            callable one, so it is an
            :class:`~...impl.oracle.expression.objects.OraclePackage`.
        body: the package specification as a raw string, e.g. ``"PROCEDURE
            p (x NUMBER);"``.
        or_replace: emit ``OR REPLACE`` (default True).
        keyword: the ``AS`` / ``IS`` separator before the body.

    Raises:
        TypeError: if ``package`` is not an ``OraclePackage``.
        ValueError: if ``body`` is empty, or ``keyword`` is not ``AS``/``IS``.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        package: OraclePackage,
        body: str,
        or_replace: bool = True,
        keyword: str = "AS",
    ):
        super().__init__(dialect)
        if not isinstance(package, OraclePackage):
            raise TypeError(
                f"package must be an OraclePackage, got {type(package).__name__}"
            )
        if not isinstance(body, str) or not body.strip():
            raise ValueError("body must be a non-empty string")
        if keyword not in ("AS", "IS"):
            raise ValueError("keyword must be 'AS' or 'IS'")
        self.package = package
        self.body = body
        self.or_replace = bool(or_replace)
        self.keyword = keyword

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_package_statement"


class OracleCreatePackageBodyStatement(BaseExpression):
    """Oracle ``CREATE [OR REPLACE] PACKAGE BODY ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        package: the package whose body is created, carrying its owner when it
            is not the caller's own.
        body: the package body as a raw string.
        or_replace: emit ``OR REPLACE`` (default True).
        keyword: the ``AS`` / ``IS`` separator before the body.

    Raises:
        TypeError: if ``package`` is not an ``OraclePackage``.
        ValueError: if ``body`` is empty, or ``keyword`` is not ``AS``/``IS``.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        package: OraclePackage,
        body: str,
        or_replace: bool = True,
        keyword: str = "AS",
    ):
        super().__init__(dialect)
        if not isinstance(package, OraclePackage):
            raise TypeError(
                f"package must be an OraclePackage, got {type(package).__name__}"
            )
        if not isinstance(body, str) or not body.strip():
            raise ValueError("body must be a non-empty string")
        if keyword not in ("AS", "IS"):
            raise ValueError("keyword must be 'AS' or 'IS'")
        self.package = package
        self.body = body
        self.or_replace = bool(or_replace)
        self.keyword = keyword

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_package_body_statement"


class OracleDropRoutineObjectType(str, Enum):
    """Objects ``DROP`` accepts for a routine."""

    __str__ = str.__str__

    PROCEDURE = "PROCEDURE"
    FUNCTION = "FUNCTION"
    PACKAGE = "PACKAGE"
    PACKAGE_BODY = "PACKAGE BODY"


def normalize_drop_routine_object_type(
    object_type: Union[str, OracleDropRoutineObjectType],
) -> OracleDropRoutineObjectType:
    """A member passes through; the word it carries becomes that member.

    The artifact carries the word, so a constructor reading one back gets a
    str and must be able to spell the member from it.
    """
    if isinstance(object_type, OracleDropRoutineObjectType):
        return object_type
    normalized = str(object_type).strip().upper()
    if normalized in OracleDropRoutineObjectType._value2member_map_:
        return OracleDropRoutineObjectType(normalized)
    raise ValueError(
        f"unsupported DROP routine object type: {object_type!r}; expected one of "
        f"{[member.value for member in OracleDropRoutineObjectType]}"
    )


class OracleDropRoutineStatement(BaseExpression):
    """Oracle ``DROP PROCEDURE/FUNCTION/PACKAGE [BODY] ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        object_type: the PL/SQL object kind to drop.
        routine: the object to drop. Its kind must agree with
            ``object_type`` -- a ``Procedure`` dropped as a ``FUNCTION`` would
            render a statement naming an object of the wrong kind.

    Raises:
        TypeError: if ``object_type`` is not an
            :class:`OracleDropRoutineObjectType`, if ``routine`` is not a
            :class:`RoutineObject`, or its kind disagrees with
            ``object_type``.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        object_type: Union[str, OracleDropRoutineObjectType],
        routine: RoutineObject,
    ):
        super().__init__(dialect)
        object_type = normalize_drop_routine_object_type(object_type)
        if not isinstance(routine, RoutineObject):
            raise TypeError(
                f"routine must be a RoutineObject, got {type(routine).__name__}"
            )
        expected = {
            OracleDropRoutineObjectType.PROCEDURE: Procedure,
            OracleDropRoutineObjectType.FUNCTION: Function,
            OracleDropRoutineObjectType.PACKAGE: OraclePackage,
            OracleDropRoutineObjectType.PACKAGE_BODY: OraclePackage,
        }[object_type]
        if type(routine) is not expected:
            raise TypeError(
                f"{object_type.value} names a {expected.__name__}, "
                f"got {type(routine).__name__}"
            )
        self.object_type = object_type
        self.routine = routine

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_drop_routine_statement"

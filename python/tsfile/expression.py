# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#


"""Schema-independent expressions for table queries."""

from math import isnan
from numbers import Integral, Real

import numpy as np

_MAX_EXPRESSION_DEPTH = 512


def _literal(value):
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, (bool, str)):
        return value
    if isinstance(value, Integral):
        if not -(2**63) <= value < 2**63:
            raise OverflowError("Expression integer must fit in a signed 64-bit value")
        return int(value)
    if isinstance(value, Real):
        real = float(value)
        if value == real or isnan(real):
            return real
        # An INT64 can preserve integer bits that a DOUBLE would round away.
        if -(2**63) <= value < 2**63:
            integer = int(value)
            if value == integer:
                return integer
        raise ValueError(
            "Expression literal cannot be represented exactly as INT64 or DOUBLE"
        )
    if value is None:
        raise ValueError("Use is_null() or is_not_null() to test for NULL")
    raise TypeError("Expected a bool, int, float or str literal")


class Expression:
    """A named condition bound to TAG or FIELD columns at query time."""

    def __bool__(self):
        raise TypeError(
            "Use &, | and ~ to combine expressions instead of and, or and not"
        )

    def __and__(self, other):
        return And(self, other)

    def __or__(self, other):
        return Or(self, other)

    def __invert__(self):
        return Not(self)


class Comparison(Expression):
    """A comparison, regular expression or null check."""

    # Operator constants matching ExpressionOp enum in C
    EQ = 0
    NEQ = 1
    LT = 2
    LTEQ = 3
    GT = 4
    GTEQ = 5
    REGEXP = 6
    NOT_REGEXP = 7
    IS_NULL = 8
    IS_NOT_NULL = 9

    # Operators that take no comparison value.
    _NO_VALUE_OPS = (IS_NULL, IS_NOT_NULL)

    def __init__(self, column_name: str, value, op: int):
        self.column_name = column_name
        self.value = "" if op in self._NO_VALUE_OPS else _literal(value)
        self.op = op

    def __repr__(self):
        op_names = {
            0: "==",
            1: "!=",
            2: "<",
            3: "<=",
            4: ">",
            5: ">=",
            6: "=~",
            7: "!~",
            8: "IS NULL",
            9: "IS NOT NULL",
        }
        if self.op in self._NO_VALUE_OPS:
            return f"Expression({self.column_name} {op_names.get(self.op, '?')})"
        return f"Expression({self.column_name} {op_names.get(self.op, '?')} {self.value!r})"


class Between(Expression):
    """An inclusive range or a named NOT BETWEEN condition."""

    def __init__(self, column_name: str, lower, upper, is_not: bool = False):
        self.column_name = column_name
        self.lower = _literal(lower)
        self.upper = _literal(upper)
        self.is_not = is_not

    def __repr__(self):
        op = "NOT BETWEEN" if self.is_not else "BETWEEN"
        return f"Expression({self.column_name} {op} {self.lower!r} AND {self.upper!r})"


class And(Expression):
    """Logical AND of two expressions."""

    def __init__(self, left: Expression, right: Expression):
        self.left = left
        self.right = right

    def __repr__(self):
        return f"({self.left} AND {self.right})"


class Or(Expression):
    """Logical OR of two expressions."""

    def __init__(self, left: Expression, right: Expression):
        self.left = left
        self.right = right

    def __repr__(self):
        return f"({self.left} OR {self.right})"


class Not(Expression):
    """Logical NOT of an expression."""

    def __init__(self, filter: Expression):
        self.filter = filter

    def __repr__(self):
        return f"NOT({self.filter})"


class _Column:
    def __init__(self, name: str):
        if not isinstance(name, str):
            raise TypeError("Column name must be a string")
        if not name or "\x00" in name:
            raise ValueError("Expected a nonempty column name without NUL")
        self.name = name

    def __bool__(self):
        raise TypeError(
            "Compare a column explicitly, then combine expressions with &, | and ~"
        )

    def __eq__(self, value):
        return Comparison(self.name, value, Comparison.EQ)

    def __ne__(self, value):
        return Comparison(self.name, value, Comparison.NEQ)

    def __lt__(self, value):
        return Comparison(self.name, value, Comparison.LT)

    def __le__(self, value):
        return Comparison(self.name, value, Comparison.LTEQ)

    def __gt__(self, value):
        return Comparison(self.name, value, Comparison.GT)

    def __ge__(self, value):
        return Comparison(self.name, value, Comparison.GTEQ)

    def between(self, lower, upper) -> Expression:
        return Between(self.name, lower, upper)

    def not_between(self, lower, upper) -> Expression:
        return Between(self.name, lower, upper, is_not=True)

    def is_null(self) -> Expression:
        return Comparison(self.name, None, Comparison.IS_NULL)

    def is_not_null(self) -> Expression:
        return Comparison(self.name, None, Comparison.IS_NOT_NULL)

    def regexp(self, pattern: str) -> Expression:
        return Comparison(self.name, pattern, Comparison.REGEXP)

    def not_regexp(self, pattern: str) -> Expression:
        return Comparison(self.name, pattern, Comparison.NOT_REGEXP)


def col(name: str) -> _Column:
    """Reference a table column, e.g. (col("x") > 0) & col("y").is_not_null()."""
    return _Column(name)

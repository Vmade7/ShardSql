"""A very small SQL parser for the ShardSQL subset.

Supported:
  SELECT <items> FROM <table> [alias]
  [ [INNER] JOIN <table> [alias] ON <col> = <col> ]
  [WHERE <predicate>]
  [GROUP BY <col>, ...]
  [ORDER BY <col|alias> [ASC|DESC], ...]
  [LIMIT <int>]

Unsupported: subqueries, HAVING, LEFT/RIGHT/FULL JOIN, DISTINCT, UNION,
window functions, INSERT/UPDATE/DELETE.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .expr import (
    Agg, And, Column, Compare, In, JoinRef, Literal, Or, Query,
    SelectItem, Star, TableRef,
)

KEYWORDS = {
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "ORDER", "LIMIT", "JOIN",
    "INNER", "ON", "AS", "AND", "OR", "IN", "ASC", "DESC", "NULL",
    "COUNT", "SUM", "MIN", "MAX", "AVG",
}
AGG_FUNCS = {"COUNT", "SUM", "MIN", "MAX", "AVG"}


class SQLParseError(ValueError):
    def __init__(self, message: str, pos: int = 0):
        super().__init__(f"{message} (at char {pos})")
        self.pos = pos


@dataclass
class Token:
    kind: str
    value: Any
    pos: int


def tokenize(sql: str) -> list[Token]:
    out: list[Token] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            out.append(Token("IDENT", sql[i:j], i))
            i = j
            continue
        if ch.isdigit() or (ch == "-" and i + 1 < n and sql[i + 1].isdigit()):
            j = i + 1
            seen_dot = False
            while j < n and (sql[j].isdigit() or (sql[j] == "." and not seen_dot)):
                if sql[j] == ".":
                    seen_dot = True
                j += 1
            text = sql[i:j]
            value = float(text) if "." in text else int(text)
            out.append(Token("NUMBER", value, i))
            i = j
            continue
        if ch == "'":
            j = i + 1
            buf: list[str] = []
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        buf.append("'")
                        j += 2
                        continue
                    break
                buf.append(sql[j])
                j += 1
            if j >= n:
                raise SQLParseError("unterminated string literal", i)
            out.append(Token("STRING", "".join(buf), i))
            i = j + 1
            continue
        two = sql[i:i + 2]
        if two in ("<=", ">=", "<>", "!="):
            out.append(Token("OP", "<>" if two == "!=" else two, i))
            i += 2
            continue
        if ch in "=<>":
            out.append(Token("OP", ch, i))
            i += 1
            continue
        if ch == ",":
            out.append(Token("COMMA", ch, i)); i += 1; continue
        if ch == "(":
            out.append(Token("LPAREN", ch, i)); i += 1; continue
        if ch == ")":
            out.append(Token("RPAREN", ch, i)); i += 1; continue
        if ch == "*":
            out.append(Token("STAR", ch, i)); i += 1; continue
        if ch == ".":
            out.append(Token("DOT", ch, i)); i += 1; continue
        if ch == ";":
            out.append(Token("SEMI", ch, i)); i += 1; continue
        raise SQLParseError(f"unexpected character {ch!r}", i)
    out.append(Token("EOF", None, n))
    return out


class Parser:
    def __init__(self, sql: str):
        self.sql = sql
        self.tokens = tokenize(sql)
        self.i = 0

    # -- helpers ---------------------------------------------------------
    @property
    def cur(self) -> Token:
        return self.tokens[self.i]

    def peek(self, k: int = 1) -> Token:
        j = min(self.i + k, len(self.tokens) - 1)
        return self.tokens[j]

    def advance(self) -> Token:
        tok = self.cur
        self.i += 1
        return tok

    def is_kw(self, word: str) -> bool:
        return self.cur.kind == "IDENT" and self.cur.value.upper() == word

    def match_kw(self, word: str) -> bool:
        if self.is_kw(word):
            self.advance()
            return True
        return False

    def expect_kw(self, word: str) -> None:
        if not self.match_kw(word):
            raise SQLParseError(f"expected {word}", self.cur.pos)

    def expect(self, kind: str) -> Token:
        if self.cur.kind != kind:
            raise SQLParseError(f"expected {kind}, got {self.cur.kind}", self.cur.pos)
        return self.advance()

    def at_alias(self) -> bool:
        return self.cur.kind == "IDENT" and self.cur.value.upper() not in KEYWORDS

    # -- grammar ---------------------------------------------------------
    def parse(self) -> Query:
        self.expect_kw("SELECT")
        select = self.parse_select_list()
        self.expect_kw("FROM")
        from_table = self.parse_table_ref()
        joins: list[JoinRef] = []
        while True:
            if self.is_kw("INNER"):
                self.advance()
                self.expect_kw("JOIN")
            elif self.is_kw("JOIN"):
                self.advance()
            else:
                break
            table = self.parse_table_ref()
            self.expect_kw("ON")
            left = self.parse_col()
            if self.cur.kind != "OP" or self.cur.value != "=":
                raise SQLParseError("JOIN ON only supports equality", self.cur.pos)
            self.advance()
            right = self.parse_col()
            joins.append(JoinRef(table, left, right))

        where = None
        if self.match_kw("WHERE"):
            where = self.parse_expr()

        group_by: list[Column] = []
        if self.match_kw("GROUP"):
            self.expect_kw("BY")
            group_by = self.parse_col_list()

        order_by: list[tuple[Column, bool]] = []
        if self.match_kw("ORDER"):
            self.expect_kw("BY")
            while True:
                col = self.parse_col_or_alias()
                desc = False
                if self.match_kw("DESC"):
                    desc = True
                else:
                    self.match_kw("ASC")
                order_by.append((col, desc))
                if not self.match_comma():
                    break

        limit = None
        if self.match_kw("LIMIT"):
            tok = self.expect("NUMBER")
            if not isinstance(tok.value, int) or tok.value < 0:
                raise SQLParseError("LIMIT must be a non-negative integer", tok.pos)
            limit = tok.value

        self.match_semi()
        if self.cur.kind != "EOF":
            raise SQLParseError("unexpected trailing tokens", self.cur.pos)
        return Query(select, from_table, joins, where, group_by, order_by, limit)

    def parse_select_list(self) -> list[SelectItem]:
        items = [self.parse_select_item()]
        while self.match_comma():
            items.append(self.parse_select_item())
        return items

    def parse_select_item(self) -> SelectItem:
        if self.cur.kind == "STAR":
            self.advance()
            return SelectItem(Star())
        if self.cur.kind == "IDENT" and self.cur.value.upper() in AGG_FUNCS \
                and self.peek().kind == "LPAREN":
            func = self.advance().value.upper()
            self.expect("LPAREN")
            if self.cur.kind == "STAR":
                self.advance()
                arg = None
                if func != "COUNT":
                    raise SQLParseError("only COUNT(*) is supported", self.cur.pos)
            else:
                arg = self.parse_col()
            self.expect("RPAREN")
            alias = None
            if self.match_kw("AS"):
                alias = self.expect("IDENT").value
            return SelectItem(Agg(func, arg, alias), alias)
        col = self.parse_col()
        alias = None
        if self.match_kw("AS"):
            alias = self.expect("IDENT").value
        return SelectItem(col, alias)

    def parse_table_ref(self) -> TableRef:
        name = self.expect("IDENT").value
        alias = None
        if self.at_alias():
            alias = self.advance().value
        return TableRef(name, alias)

    def parse_col(self) -> Column:
        first = self.expect("IDENT").value
        if self.cur.kind == "DOT":
            self.advance()
            second = self.expect("IDENT").value
            return Column(second, first)
        return Column(first)

    def parse_col_or_alias(self) -> Column:
        # ORDER BY may reference a select alias; both are parsed as a Column.
        return self.parse_col()

    def parse_col_list(self) -> list[Column]:
        cols = [self.parse_col()]
        while self.match_comma():
            cols.append(self.parse_col())
        return cols

    def parse_expr(self) -> Any:
        return self.parse_or()

    def parse_or(self) -> Any:
        left = self.parse_and()
        while self.match_kw("OR"):
            right = self.parse_and()
            left = Or(left, right)
        return left

    def parse_and(self) -> Any:
        left = self.parse_primary()
        while self.match_kw("AND"):
            right = self.parse_primary()
            left = And(left, right)
        return left

    def parse_primary(self) -> Any:
        if self.cur.kind == "LPAREN":
            self.advance()
            expr = self.parse_expr()
            self.expect("RPAREN")
            return expr
        return self.parse_predicate()

    def parse_predicate(self) -> Any:
        col = self.parse_col()
        if self.match_kw("IN"):
            self.expect("LPAREN")
            values = [self.parse_literal()]
            while self.match_comma():
                values.append(self.parse_literal())
            self.expect("RPAREN")
            return In(col, tuple(values))
        if self.cur.kind != "OP":
            raise SQLParseError("expected comparison operator", self.cur.pos)
        op = self.advance().value
        value = self.parse_literal()
        return Compare(col, op, value)

    def parse_literal(self) -> Literal:
        if self.match_kw("NULL"):
            return Literal(None)
        tok = self.cur
        if tok.kind in ("NUMBER", "STRING"):
            self.advance()
            return Literal(tok.value)
        raise SQLParseError("expected literal value", tok.pos)

    def match_comma(self) -> bool:
        if self.cur.kind == "COMMA":
            self.advance()
            return True
        return False

    def match_semi(self) -> bool:
        if self.cur.kind == "SEMI":
            self.advance()
            return True
        return False


def parse_sql(sql: str) -> Query:
    return Parser(sql).parse()

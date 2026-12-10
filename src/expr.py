"""Expression AST, predicate evaluation and JSON (de)serialization."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class ExprError(ValueError):
    pass


@dataclass(frozen=True)
class Column:
    name: str
    table: str | None = None

    def key(self, row: dict[str, Any]) -> str:
        """Return the actual row key for this column, or raise if ambiguous."""
        if self.table:
            key = f"{self.table}.{self.name}"
            if key not in row:
                raise ExprError(f"column not found: {key}")
            return key
        if self.name in row:
            return self.name
        matches = [k for k in row if k.endswith("." + self.name)]
        if len(matches) == 1:
            return matches[0]
        if not matches:
            raise ExprError(f"column not found: {self.name}")
        raise ExprError(f"ambiguous column: {self.name}")


@dataclass(frozen=True)
class Literal:
    value: Any


@dataclass(frozen=True)
class Compare:
    col: Column
    op: str
    value: Literal


@dataclass(frozen=True)
class In:
    col: Column
    values: tuple[Literal, ...]


@dataclass(frozen=True)
class And:
    left: Any
    right: Any


@dataclass(frozen=True)
class Or:
    left: Any
    right: Any


@dataclass(frozen=True)
class Agg:
    func: str          # COUNT / SUM / MIN / MAX / AVG
    arg: Column | None  # None means COUNT(*)
    alias: str | None = None


@dataclass(frozen=True)
class Star:
    pass


@dataclass(frozen=True)
class SelectItem:
    expr: Column | Agg | Star
    alias: str | None = None


@dataclass(frozen=True)
class TableRef:
    name: str
    alias: str | None = None

    @property
    def ref(self) -> str:
        return self.alias or self.name


@dataclass(frozen=True)
class JoinRef:
    table: TableRef
    left: Column       # left side of ON
    right: Column      # right side of ON


@dataclass
class Query:
    select: list[SelectItem]
    from_table: TableRef
    joins: list[JoinRef] = field(default_factory=list)
    where: Any | None = None
    group_by: list[Column] = field(default_factory=list)
    order_by: list[tuple[Column, bool]] = field(default_factory=list)  # (col, desc)
    limit: int | None = None


# ---------------------------------------------------------------------------
# predicate evaluation
# ---------------------------------------------------------------------------

def eval_predicate(pred: Any, row: dict[str, Any]) -> bool:
    if pred is None:
        return True
    if isinstance(pred, And):
        return eval_predicate(pred.left, row) and eval_predicate(pred.right, row)
    if isinstance(pred, Or):
        return eval_predicate(pred.left, row) or eval_predicate(pred.right, row)
    if isinstance(pred, In):
        key = pred.col.key(row)
        return row[key] in [lit.value for lit in pred.values]
    if isinstance(pred, Compare):
        key = pred.col.key(row)
        left = row[key]
        right = pred.value.value
        if left is None or right is None:
            return False
        if pred.op == "=":
            return left == right
        if pred.op == "<>":
            return left != right
        if pred.op == "<":
            return left < right
        if pred.op == "<=":
            return left <= right
        if pred.op == ">":
            return left > right
        if pred.op == ">=":
            return left >= right
        raise ExprError(f"unsupported operator: {pred.op}")
    raise ExprError(f"unsupported predicate: {type(pred).__name__}")


def split_conjuncts(pred: Any) -> list[Any]:
    if pred is None:
        return []
    if isinstance(pred, And):
        return split_conjuncts(pred.left) + split_conjuncts(pred.right)
    return [pred]


def pred_columns(pred: Any) -> set[Column]:
    if pred is None:
        return set()
    if isinstance(pred, (Compare, In)):
        return {pred.col}
    if isinstance(pred, (And, Or)):
        return pred_columns(pred.left) | pred_columns(pred.right)
    return set()


def combine_and(preds: list[Any]) -> Any | None:
    if not preds:
        return None
    out = preds[0]
    for p in preds[1:]:
        out = And(out, p)
    return out


# ---------------------------------------------------------------------------
# JSON serialization for RPC
# ---------------------------------------------------------------------------

def col_to_dict(c: Column) -> dict[str, Any]:
    return {"table": c.table, "name": c.name}


def col_from_dict(d: dict[str, Any]) -> Column:
    return Column(name=d["name"], table=d.get("table"))


def pred_to_dict(pred: Any) -> Any:
    if pred is None:
        return None
    if isinstance(pred, And):
        return {"type": "and", "left": pred_to_dict(pred.left), "right": pred_to_dict(pred.right)}
    if isinstance(pred, Or):
        return {"type": "or", "left": pred_to_dict(pred.left), "right": pred_to_dict(pred.right)}
    if isinstance(pred, Compare):
        return {"type": "cmp", "col": col_to_dict(pred.col), "op": pred.op, "value": pred.value.value}
    if isinstance(pred, In):
        return {"type": "in", "col": col_to_dict(pred.col),
                "values": [lit.value for lit in pred.values]}
    raise ExprError(f"cannot serialize predicate: {type(pred).__name__}")


def pred_from_dict(d: Any) -> Any:
    if d is None:
        return None
    t = d["type"]
    if t == "and":
        return And(pred_from_dict(d["left"]), pred_from_dict(d["right"]))
    if t == "or":
        return Or(pred_from_dict(d["left"]), pred_from_dict(d["right"]))
    if t == "cmp":
        return Compare(col_from_dict(d["col"]), d["op"], Literal(d["value"]))
    if t == "in":
        return In(col_from_dict(d["col"]), tuple(Literal(v) for v in d["values"]))
    raise ExprError(f"unknown predicate type: {t}")


def agg_to_dict(agg: Agg) -> dict[str, Any]:
    return {
        "func": agg.func,
        "arg": col_to_dict(agg.arg) if agg.arg else None,
        "alias": agg.alias,
    }


def agg_from_dict(d: dict[str, Any]) -> Agg:
    return Agg(d["func"], col_from_dict(d["arg"]) if d.get("arg") else None, d.get("alias"))

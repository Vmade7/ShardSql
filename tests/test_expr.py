import unittest
from src.expr import Column, Compare, In, Literal, And, eval_predicate, split_conjuncts


class TestExpr(unittest.TestCase):
    def test_compare_and_in(self):
        row = {"o.status": "paid", "o.amount": 120}
        p = Compare(Column("status", "o"), "=", Literal("paid"))
        self.assertTrue(eval_predicate(p, row))
        self.assertFalse(eval_predicate(Compare(Column("amount", "o"), "<", Literal(100)), row))
        q = In(Column("status", "o"), (Literal("paid"), Literal("pending")))
        self.assertTrue(eval_predicate(q, row))

    def test_and_or(self):
        row = {"o.amount": 120}
        p = And(Compare(Column("amount", "o"), ">", Literal(100)),
                Compare(Column("amount", "o"), "<", Literal(200)))
        self.assertTrue(eval_predicate(p, row))
        self.assertEqual(len(split_conjuncts(p)), 2)


if __name__ == "__main__":
    unittest.main()

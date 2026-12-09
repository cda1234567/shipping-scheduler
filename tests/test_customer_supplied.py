from __future__ import annotations

import unittest

from app.services import available_qty
from app.services.customer_supplied import is_customer_supplied


class CustomerSuppliedTests(unittest.TestCase):
    CASES = [
        ("OC-1-TAB", True),
        ("oc-1-tab", True),
        ("  OC-1-TAB  ", True),
        ("OC-10935B-TAB-C", False),
        ("OC-1", False),
        ("", False),
        (None, False),
    ]

    def test_is_customer_supplied_only_matches_tab_suffix(self):
        for part, expected in self.CASES:
            with self.subTest(part=part):
                self.assertIs(is_customer_supplied(part), expected)

    def test_available_qty_is_tab_uses_suffix_rule(self):
        for part, expected in self.CASES:
            with self.subTest(part=part):
                self.assertIs(available_qty.is_tab(part), expected)


if __name__ == "__main__":
    unittest.main()

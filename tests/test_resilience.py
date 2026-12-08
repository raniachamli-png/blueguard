"""Tests de l'injection de panne déterministe utilisée par la démo de reprise."""

import unittest

from src.resilience import should_inject_failure


class RecoveryPolicyTests(unittest.TestCase):
    def test_failure_is_injected_once_only_when_explicitly_enabled(self) -> None:
        self.assertTrue(should_inject_failure(True, 1))
        self.assertFalse(should_inject_failure(True, 2))
        self.assertFalse(should_inject_failure(False, 1))

    def test_attempt_number_must_be_positive(self) -> None:
        with self.assertRaisesRegex(ValueError, "supérieur ou égal"):
            should_inject_failure(True, 0)


if __name__ == "__main__":
    unittest.main()

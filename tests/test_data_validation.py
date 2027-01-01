"""tests/test_data_validation.py - Tests for data validation functions.

WHY: Professional Python projects include tests to verify that reusable
     functions work correctly and to catch problems early when changes
     are made.

OBS: You do not need to read or modify this file.
"""

# === DECLARE IMPORTS (BRING IN FREE CODE) ===

import pytest

from streaming.data_validation.data_validation import validate_quantity

# === TEST QUANTITY VALIDATION ===


def test_valid_quantity_has_no_errors() -> None:
    """Confirm a whole number of at least 1 is accepted."""
    assert validate_quantity("1") == []


@pytest.mark.parametrize("value", ["0", "-2", "1.5", "many", ""])
def test_invalid_quantity_is_reported(value: str) -> None:
    """Confirm each invalid quantity returns one error."""
    assert len(validate_quantity(value)) == 1

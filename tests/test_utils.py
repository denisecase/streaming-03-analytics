"""tests/test_utils.py - Tests for shared utility functions.

WHY: Professional Python projects include tests to verify that reusable
     functions work correctly and to catch problems early when changes
     are made.

OBS: You do not need to read or modify this file.
"""

# === DECLARE IMPORTS (BRING IN FREE CODE) ===

import logging
from pathlib import Path

import pytest

from streaming.core.utils import log_env_vars

# === CONFIGURE A LOGGER FOR TESTS ===

LOG: logging.Logger = logging.getLogger("test_utils")


# === TEST LOGGING THE .env SETTINGS ===


def test_log_env_vars_hides_sensitive_values(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Confirm ordinary settings are logged and sensitive values are hidden."""
    env_path = tmp_path / ".env"
    # REQ: Write UTF-8 with LF line endings so results match on every system.
    env_path.write_text(
        "KAFKA_TOPIC=example-topic\nMY_API_KEY=do-not-log-me\n",
        encoding="utf-8",
        newline="\n",
    )

    with caplog.at_level(logging.DEBUG, logger="test_utils"):
        log_env_vars(LOG, env_file=str(env_path))

    assert "example-topic" in caplog.text
    assert "MY_API_KEY" in caplog.text
    assert "do-not-log-me" not in caplog.text

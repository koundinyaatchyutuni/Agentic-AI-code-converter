"""Centralized logging configuration for the Hive-to-BigQuery converter.

Important logs, active step banners, and concise state snapshots are printed
to the terminal (INFO+), while full execution details including untruncated
state dumps and debug traces are written to a timestamped ``.txt`` file inside
the ``logs/`` directory (DEBUG+).
"""

from __future__ import annotations

import atexit
import logging
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOGS_DIR = PROJECT_ROOT / "logs"
ROOT_LOGGER_NAME = "agentic_converter"

_active_log_file: Path | None = None


class _ShortNameFormatter(logging.Formatter):
    """Strip the internal root logger prefix from displayed logger names."""

    _prefix = f"{ROOT_LOGGER_NAME}."

    def format(self, record: logging.LogRecord) -> str:
        original_name = record.name
        if original_name.startswith(self._prefix):
            record.name = original_name[len(self._prefix):]
        try:
            return super().format(record)
        finally:
            record.name = original_name


def _sanitize_run_name(run_name: str) -> str:
    """Make a run name safe for use in a log filename."""
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", run_name.strip()).strip("_")
    return cleaned or "pipeline"


def _clear_handlers(root_logger: logging.Logger) -> None:
    """Flush, close, and remove all handlers attached to the project logger."""
    for handler in list(root_logger.handlers):
        try:
            handler.flush()
            handler.close()
        except OSError:
            pass
        root_logger.removeHandler(handler)


def setup_logger(
    run_name: str = "pipeline",
    logs_dir: Path | None = None,
    console_level: int = logging.INFO,
    file_level: int = logging.DEBUG,
) -> Path:
    """Configure console and ``.txt`` file logging for a pipeline run.

    Args:
        run_name: Identifier included in the generated log filename.
        logs_dir: Directory where ``.txt`` log files are stored. Defaults to
            ``<project_root>/logs``.
        console_level: Minimum severity printed to the terminal.
        file_level: Minimum severity written to the ``.txt`` log file.

    Returns:
        Path to the created ``.txt`` log file.
    """
    global _active_log_file

    target_dir = Path(logs_dir) if logs_dir is not None else LOGS_DIR
    target_dir.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_name = _sanitize_run_name(run_name)
    log_path = target_dir / f"{safe_name}_{timestamp}.txt"

    project_logger = logging.getLogger(ROOT_LOGGER_NAME)
    _clear_handlers(project_logger)
    project_logger.setLevel(min(console_level, file_level))
    project_logger.propagate = False

    console_formatter = _ShortNameFormatter(
        fmt="%(asctime)s | %(levelname)-8s | %(threadName)s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    file_formatter = _ShortNameFormatter(
        fmt="%(asctime)s | %(levelname)-8s | %(threadName)s | %(name)s | %(funcName)s:%(lineno)d | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(console_level)
    console_handler.setFormatter(console_formatter)

    file_handler = logging.FileHandler(log_path, mode="w", encoding="utf-8")
    file_handler.setLevel(file_level)
    file_handler.setFormatter(file_formatter)

    project_logger.addHandler(console_handler)
    project_logger.addHandler(file_handler)

    _active_log_file = log_path
    project_logger.info("Logging initialized. Writing run log to %s", log_path)
    return log_path


def get_logger(name: str) -> logging.Logger:
    """Return a child logger under the shared project logger hierarchy."""
    project_logger = logging.getLogger(ROOT_LOGGER_NAME)
    if not project_logger.handlers:
        # Fallback console handler when modules are used without setup_logger().
        fallback = logging.StreamHandler(sys.stdout)
        fallback.setLevel(logging.INFO)
        fallback.setFormatter(
            _ShortNameFormatter(
                fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
                datefmt="%H:%M:%S",
            )
        )
        project_logger.setLevel(logging.INFO)
        project_logger.propagate = False
        project_logger.addHandler(fallback)

    if name == ROOT_LOGGER_NAME or name.startswith(f"{ROOT_LOGGER_NAME}."):
        return logging.getLogger(name)
    return logging.getLogger(f"{ROOT_LOGGER_NAME}.{name}")


def get_log_file_path() -> Path | None:
    """Return the active ``.txt`` log file path, if file logging is configured."""
    return _active_log_file


def _format_value(value: Any, max_len: int | None) -> str:
    """Format a single state field for concise or full logging."""
    if isinstance(value, str):
        if not value:
            return '""'
        if max_len is not None and (len(value) > max_len or "\n" in value):
            line_count = value.count("\n") + 1
            single_line = " ".join(value.split())
            preview = (
                single_line[:max_len] + "..."
                if len(single_line) > max_len
                else single_line
            )
            return f"<{line_count} lines, {len(value)} chars> {preview}"
        return value
    return repr(value)


def format_state(state: Mapping[str, Any], max_value_len: int | None = 120) -> str:
    """Render a state mapping as an aligned multi-line block."""
    if not state:
        return "  <empty state>"
    key_width = max(len(str(key)) for key in state)
    lines = []
    for key, value in state.items():
        formatted = _format_value(value, max_value_len)
        if "\n" in formatted:
            indented = "\n    ".join(formatted.splitlines())
            lines.append(f"  {str(key):<{key_width}} :\n    {indented}")
        else:
            lines.append(f"  {str(key):<{key_width}} : {formatted}")
    return "\n".join(lines)


def log_step(logger: logging.Logger, step_name: str, detail: str = "") -> None:
    """Log a clear banner indicating the step currently running."""
    suffix = f" - {detail}" if detail else ""
    logger.info(
        "========== STEP RUNNING: %s%s ==========",
        step_name,
        suffix,
        stacklevel=2,
    )


def log_state(
    logger: logging.Logger, stage: str, state: Mapping[str, Any]
) -> None:
    """Print concise state to terminal (INFO) and full state to log file (DEBUG)."""
    logger.info(
        "[STATE @ %s]\n%s",
        stage,
        format_state(state, max_value_len=120),
        stacklevel=2,
    )
    logger.debug(
        "[FULL STATE @ %s]\n%s",
        stage,
        format_state(state, max_value_len=None),
        stacklevel=2,
    )


def close_logger() -> Path | None:
    """Flush and close all handlers, returning the saved log file path."""
    global _active_log_file
    saved_path = _active_log_file
    project_logger = logging.getLogger(ROOT_LOGGER_NAME)
    if saved_path is not None and project_logger.handlers:
        project_logger.info("Log saved to %s", saved_path)
    _clear_handlers(project_logger)
    _active_log_file = None
    return saved_path


atexit.register(close_logger)

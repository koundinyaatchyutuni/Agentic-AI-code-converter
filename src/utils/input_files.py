"""Resolve which Hive SQL files a batch run should process.

Files can come from three sources, in priority order:

1. Explicit file names passed on the command line.
2. A list file (``.txt``) containing one file name per line. Blank lines and
   lines starting with ``#`` are ignored.
3. Every file in the input directory matching ``pattern`` (default ``*.hql``).

All names are resolved relative to the input directory. Duplicates are
removed (first occurrence wins) and missing files are logged and skipped so a
single typo does not abort the whole batch.
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterable

from utils.logger import get_logger

logger = get_logger(__name__)

DEFAULT_PATTERN = "*.hql"


def read_file_list(list_file: str | Path) -> list[str]:
    """Read file names from a text file (one per line, ``#`` for comments)."""
    list_path = Path(list_file)
    if not list_path.is_file():
        raise FileNotFoundError(f"File list not found: {list_path}")

    names: list[str] = []
    for raw_line in list_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if line:
            names.append(line)
    logger.info("Read %d file name(s) from %s", len(names), list_path)
    return names


def get_input_files(
    input_dir: str | Path,
    file_names: Iterable[str] | None = None,
    list_file: str | Path | None = None,
    pattern: str = DEFAULT_PATTERN,
) -> list[str]:
    """Return the file names (relative to ``input_dir``) that should be converted.

    Args:
        input_dir: Directory holding the source Hive SQL files.
        file_names: Explicit file names to process. Takes priority.
        list_file: Path to a text file listing file names, one per line.
            Used when ``file_names`` is empty.
        pattern: Glob used to discover files when neither of the above is given.

    Returns:
        De-duplicated list of existing file names, in the order requested
        (or sorted alphabetically when discovered via ``pattern``).
    """
    input_dir = Path(input_dir)
    requested = list(file_names or [])

    if requested:
        source = "command line"
    elif list_file is not None:
        requested = read_file_list(list_file)
        source = f"list file {list_file}"
    else:
        requested = sorted(p.name for p in input_dir.glob(pattern) if p.is_file())
        source = f"directory scan ({input_dir / pattern})"

    selected: list[str] = []
    seen: set[str] = set()
    for name in requested:
        # Accept either bare names or paths; keep only the part relative to input_dir.
        candidate = Path(name)
        if candidate.is_absolute():
            try:
                candidate = candidate.relative_to(input_dir)
            except ValueError:
                logger.warning("Skipping '%s': not inside %s", name, input_dir)
                continue
        key = candidate.as_posix()
        if key in seen:
            logger.warning("Skipping duplicate entry '%s'", key)
            continue
        seen.add(key)

        if not (input_dir / candidate).is_file():
            logger.warning("Skipping '%s': file not found in %s", key, input_dir)
            continue
        selected.append(key)

    logger.info("Selected %d file(s) from %s: %s", len(selected), source, selected)
    return selected

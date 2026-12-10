"""Hive SQL -> BigQuery SQL conversion agent.

Each public method is a LangGraph node: it receives the current state and
returns a dict containing only the fields it changed. LangGraph merges those
updates into the shared state, so nodes never mutate state directly.
"""

import re
import time
from pathlib import Path

from langchain_core.messages import SystemMessage
from langchain_core.prompts import ChatPromptTemplate

from modle.llm import GeminiModel
from graph.state import ConverterState
from utils.logger import get_logger, log_state, log_step
from utils.validator import validate_hive_to_bq

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SRC_DIR = Path(__file__).resolve().parent.parent          # .../src
PROMPTS_DIR = SRC_DIR / "prompts"
INPUT_DIR = SRC_DIR / "original_code"  # where the Hive SQL files are stored
OUTPUT_DIR = SRC_DIR / "converted_code"
PROMPT_FILE = "hive_to_bq.md"
OUTPUT_SUFFIX = "_converted_bq.sql"
MAX_RETRIES = 3

CODE_FENCE_PATTERN = re.compile(r"```(?:sql)?\s*(.*?)```", re.DOTALL | re.IGNORECASE)


def load_prompt(prompt_name: str) -> str:
    """Read a prompt file from src/prompts."""
    prompt_path = PROMPTS_DIR / prompt_name
    logger.debug("Loading prompt from %s", prompt_path)
    if not prompt_path.exists():
        logger.error("Prompt file not found: %s", prompt_path)
        raise FileNotFoundError(f"Prompt file not found: {prompt_path}")
    content = prompt_path.read_text(encoding="utf-8")
    logger.info("Loaded prompt %s (%d chars)", prompt_name, len(content))
    return content


def strip_code_fences(llm_output: str) -> str:
    """Remove ```sql ... ``` wrappers if the model adds them."""
    match = CODE_FENCE_PATTERN.search(llm_output)
    return match.group(1).strip() if match else llm_output.strip()


def build_initial_state(file_name: str) -> ConverterState:
    """Create the starting state for one conversion run."""
    return ConverterState(
        file_name=file_name,
        original_sql="",
        converted_sql="",
        conversion_error=None,
        validation_error=None,
        retry_count=0,
        is_valid=False,
        status="initialized",
    )


def _finalize_step(step_name: str, state: ConverterState, updates: dict) -> dict:
    """Log the merged state after a node finishes and return its updates."""
    log_state(logger, step_name, {**state, **updates})
    return updates


class ConverterAgent:
    """Agent responsible for converting Hive SQL to BigQuery SQL.

    The LLM (with converter tools bound) and prompt are built once here and
    reused by every node. State is owned by the graph, not by this class.
    """

    def __init__(self) -> None:
        logger.info("Initializing ConverterAgent (prompt=%s, max_retries=%d)", PROMPT_FILE, MAX_RETRIES)
        # The model can call the tools in modle/llm_tools.py (table schemas, type and
        # function mappings, feature checks, validation) before giving its answer.
        self.gemini = GeminiModel()
        system_rules = load_prompt(PROMPT_FILE)
        # Rules go in as a SystemMessage so braces in the .md are NOT parsed
        # as template variables. Only the human message has a placeholder.
        self.prompt = ChatPromptTemplate.from_messages([
            SystemMessage(content=system_rules),
            (
                "human",
                "Convert the following Hive SQL to BigQuery:{retry_context}\n\n{hive_sql}",
            ),
        ])
        logger.info("ConverterAgent initialized successfully")

    # ------------------------------------------------------------------
    # Nodes
    # ------------------------------------------------------------------
    def read_file(self, state: ConverterState) -> dict:
        """Read the Hive SQL file named in the state."""
        log_step(logger, "read_code", f"reading {state['file_name']}")
        input_path = INPUT_DIR / state["file_name"]
        if not input_path.exists():
            logger.error("Input file not found: %s", input_path)
            return _finalize_step(
                "read_code",
                state,
                {"status": "file_not_found", "validation_error": f"File not found: {input_path}"},
            )

        original_sql = input_path.read_text(encoding="utf-8")
        logger.info("Read %d characters from %s", len(original_sql), input_path)
        return _finalize_step(
            "read_code",
            state,
            {"original_sql": original_sql, "status": "file_read"},
        )

    def convert(self, state: ConverterState) -> dict:
        """Convert the Hive SQL in the state to BigQuery SQL."""
        log_step(
            logger,
            "convert_code",
            f"file={state['file_name']}, retry_count={state['retry_count']}",
        )
        start = time.perf_counter()
        try:
            retry_context = ""
            if state.get("retry_count", 0) > 0 and state.get("validation_error"):
                retry_context = (
                    "\n\nPrevious conversion attempt failed validation with these errors:\n"
                    f"{state['validation_error']}\n\n"
                    "Fix every error above and return the complete corrected BigQuery SQL."
                )

            logger.info(
                "Invoking LLM with tools (%d input chars)",
                len(state["original_sql"]),
            )
            messages = self.prompt.invoke(
                {"hive_sql": state["original_sql"], "retry_context": retry_context}
            )
            llm_output = self.gemini.generate_with_tools(messages)
            converted_sql = strip_code_fences(llm_output)
            if not converted_sql:
                raise ValueError("LLM returned no SQL (empty final response)")
            elapsed = time.perf_counter() - start
            logger.info(
                "Conversion succeeded in %.2fs (%d output chars)",
                elapsed,
                len(converted_sql),
            )
            logger.debug("Raw LLM output length: %d chars", len(llm_output))
            updates = {
                "converted_sql": converted_sql,
                "status": "conversion_successful",
            }
        except Exception as exc:  # LLM/network errors should not crash the graph
            elapsed = time.perf_counter() - start
            logger.exception("Conversion failed after %.2fs", elapsed)
            updates = {"status": "conversion_failed", "validation_error": str(exc)}

        return _finalize_step("convert_code", state, updates)

    def validate(self, state: ConverterState) -> dict:
        """Validate the converted BigQuery SQL against Hive leakage and dialect rules."""
        log_step(logger, "validate_code", f"file={state['file_name']}")
        result = validate_hive_to_bq(state["original_sql"], state["converted_sql"])
        for warning in result.warnings:
            logger.warning("Validation warning: %s", warning)

        if not result.is_valid:
            error_msg = result.summary()
            logger.warning(
                "Validation failed with %d error(s): %s",
                len(result.errors),
                error_msg,
            )
            return _finalize_step(
                "validate_code",
                state,
                {
                    "is_valid": False,
                    "status": "validation_failed",
                    "validation_error": error_msg,
                },
            )

        logger.info(
            "Validation passed (%d chars, %d warning(s))",
            len(state["converted_sql"]),
            len(result.warnings),
        )
        return _finalize_step(
            "validate_code",
            state,
            {"is_valid": True, "status": "validated", "validation_error": None},
        )

    def retry(self, state: ConverterState) -> dict:
        """Prepare for another conversion attempt."""
        retry_count = state["retry_count"] + 1
        log_step(logger, "retry", f"attempt {retry_count} of {MAX_RETRIES}")
        logger.warning("Retrying conversion (attempt %d of %d)", retry_count, MAX_RETRIES)
        return _finalize_step(
            "retry",
            state,
            {"retry_count": retry_count, "status": "retrying"},
        )

    def write_file(self, state: ConverterState) -> dict:
        """Write the converted SQL to src/converted_code/."""
        log_step(logger, "write_code", f"writing output for {state['file_name']}")
        # Keep the input's sub-folder (e.g. github/<owner>__<repo>/...) so files
        # with the same name from different folders do not overwrite each other.
        source = Path(state["file_name"])
        output_path = OUTPUT_DIR / source.parent / (source.stem + OUTPUT_SUFFIX)
        try:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text(state["converted_sql"], encoding="utf-8")
            logger.info(
                "Wrote converted SQL to %s (%d chars)",
                output_path,
                len(state["converted_sql"]),
            )
            updates = {"status": "completed"}
        except OSError as exc:
            logger.exception("Failed to write output file")
            updates = {"status": "write_failed", "validation_error": str(exc)}

        return _finalize_step("write_code", state, updates)

    # ------------------------------------------------------------------
    # Routing (use with graph.add_conditional_edges)
    # ------------------------------------------------------------------
    @staticmethod
    def route_after_validation(state: ConverterState) -> str:
        """Decide the next node after validation."""
        if state["is_valid"]:
            route = "write_file"
        elif state["retry_count"] < MAX_RETRIES:
            route = "retry"
        else:
            route = "failed"

        logger.info(
            "Routing after validation -> %s (is_valid=%s, retry_count=%d/%d)",
            route,
            state["is_valid"],
            state["retry_count"],
            MAX_RETRIES,
        )
        return route
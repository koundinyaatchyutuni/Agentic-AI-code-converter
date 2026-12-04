"""Hive SQL -> BigQuery SQL conversion agent.

Each public method is a LangGraph node: it receives the current state and
returns a dict containing only the fields it changed. LangGraph merges those
updates into the shared state, so nodes never mutate state directly.
"""

import logging
import re
from pathlib import Path

from langchain_core.messages import SystemMessage
from langchain_core.output_parsers import StrOutputParser
from langchain_core.prompts import ChatPromptTemplate

from ..modle.llm import GeminiModel
from .state import ConverterState

logger = logging.getLogger(__name__)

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
    if not prompt_path.exists():
        raise FileNotFoundError(f"Prompt file not found: {prompt_path}")
    return prompt_path.read_text(encoding="utf-8")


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
        validation_error=None,
        retry_count=0,
        is_valid=False,
        status="initialized",
    )


class ConverterAgent:
    """Agent responsible for converting Hive SQL to BigQuery SQL.

    The LLM, prompt and chain are built once here and reused by every node.
    State is owned by the graph, not by this class.
    """

    def __init__(self) -> None:
        self.llm = GeminiModel()  # must be a LangChain chat model
        system_rules = load_prompt(PROMPT_FILE)
        # Rules go in as a SystemMessage so braces in the .md are NOT parsed
        # as template variables. Only the human message has a placeholder.
        self.prompt = ChatPromptTemplate.from_messages([
            SystemMessage(content=system_rules),
            ("human", "Convert the following Hive SQL to BigQuery:\n\n{hive_sql}"),
        ])
        self.conversion_chain = self.prompt | self.llm | StrOutputParser()
    # ------------------------------------------------------------------
    # Nodes
    # ------------------------------------------------------------------
    def read_file(self, state: ConverterState) -> dict:
        """Read the Hive SQL file named in the state."""
        input_path = INPUT_DIR / state["file_name"]
        if not input_path.exists():
            logger.error("Input file not found: %s", input_path)
            return {"status": "file_not_found",
                    "validation_error": f"File not found: {input_path}"}

        original_sql = input_path.read_text(encoding="utf-8")
        logger.info("Read %d characters from %s", len(original_sql), input_path)
        return {"original_sql": original_sql, "status": "file_read"}

    def convert(self, state: ConverterState) -> dict:
        """Convert the Hive SQL in the state to BigQuery SQL."""
        try:
            llm_output = self.conversion_chain.invoke(
                {"hive_sql": state["original_sql"]}
            )
            return {
                "converted_sql": strip_code_fences(llm_output),
                "status": "conversion_successful",
            }
        except Exception as exc:  # LLM/network errors should not crash the graph
            logger.exception("Conversion failed")
            return {"status": "conversion_failed", "validation_error": str(exc)}

    def validate(self, state: ConverterState) -> dict:
        """Validate the converted SQL.

        TODO: replace with real checks, e.g. a BigQuery dry run or sqlglot parse.
        """
        converted_sql = state["converted_sql"]
        if not converted_sql.strip():
            return {"is_valid": False, "status": "validation_failed",
                    "validation_error": "Converted SQL is empty"}

        return {"is_valid": True, "status": "validated", "validation_error": None}

    def retry(self, state: ConverterState) -> dict:
        """Prepare for another conversion attempt."""
        retry_count = state["retry_count"] + 1
        logger.warning("Retrying conversion (attempt %d of %d)", retry_count, MAX_RETRIES)
        return {"retry_count": retry_count, "status": "retrying"}

    def write_file(self, state: ConverterState) -> dict:
        """Write the converted SQL to src/converted_code/."""
        output_name = Path(state["file_name"]).stem + OUTPUT_SUFFIX
        output_path = OUTPUT_DIR / output_name
        try:
            OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
            output_path.write_text(state["converted_sql"], encoding="utf-8")
            logger.info("Wrote converted SQL to %s", output_path)
            return {"status": "completed"}
        except OSError as exc:
            logger.exception("Failed to write output file")
            return {"status": "write_failed", "validation_error": str(exc)}

    # ------------------------------------------------------------------
    # Routing (use with graph.add_conditional_edges)
    # ------------------------------------------------------------------
    @staticmethod
    def route_after_validation(state: ConverterState) -> str:
        """Decide the next node after validation."""
        if state["is_valid"]:
            return "write_file"
        if state["retry_count"] < MAX_RETRIES:
            return "retry"
        return "end"
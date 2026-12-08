import argparse
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from langgraph.graph import END, START, StateGraph

from graph.graph import INPUT_DIR, ConverterAgent, build_initial_state
from graph.state import ConverterState
from utils.input_files import get_input_files
from utils.logger import close_logger, get_logger, log_state, setup_logger

DEFAULT_WORKERS = 4


def build_graph(agent: ConverterAgent):
    """Build and compile the LangGraph conversion workflow."""
    builder = StateGraph(ConverterState)
    builder.add_node("convert_code", agent.convert)
    builder.add_node("validate_code", agent.validate)
    builder.add_node("read_code", agent.read_file)
    builder.add_node("write_code", agent.write_file)
    builder.add_node("retry", agent.retry)
    builder.add_edge(START, "read_code")
    builder.add_edge("read_code", "convert_code")
    builder.add_edge("convert_code", "validate_code")
    builder.add_edge("retry", "convert_code")
    builder.add_edge("write_code", END)
    builder.add_conditional_edges(
        "validate_code",
        agent.route_after_validation,
        {
            "write_file": "write_code",
            "retry": "retry",
            "failed": END,
        },
    )
    return builder.compile()


def convert_file(graph, file_name: str) -> ConverterState:
    """Run the compiled graph for a single file and return its final state."""
    logger = get_logger("main")
    # Tag every log line emitted from this worker thread with the file being processed.
    threading.current_thread().name = Path(file_name).stem

    logger.info("Starting conversion pipeline for '%s'", file_name)
    state = build_initial_state(file_name)
    log_state(logger, "initial", state)

    final_state = graph.invoke(state)
    log_state(logger, "final", final_state)
    logger.info("Finished '%s' (status=%s)", file_name, final_state.get("status"))
    return final_state


def run_batch(file_names: list[str], workers: int = DEFAULT_WORKERS) -> dict[str, dict]:
    """Convert many files concurrently, sharing one agent and compiled graph.

    Returns a mapping of file name -> final state (or an error dict for files
    that raised an unhandled exception). One failing file never stops the rest.
    """
    logger = get_logger("main")
    agent = ConverterAgent()
    graph = build_graph(agent)
    logger.info(
        "Graph compiled; converting %d file(s) with %d worker(s)",
        len(file_names),
        workers,
    )

    results: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(convert_file, graph, name): name for name in file_names}
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = future.result()
            except Exception as exc:  # keep the batch going
                logger.exception("Unhandled exception while converting '%s'", name)
                results[name] = {"status": "crashed", "validation_error": str(exc)}
    return results


def log_batch_summary(results: dict[str, dict], elapsed: float) -> None:
    """Print a per-file status table and overall counts."""
    logger = get_logger("main")
    succeeded = [n for n, s in results.items() if s.get("status") == "completed"]
    failed = [n for n in results if n not in succeeded]

    width = max((len(n) for n in results), default=10)
    lines = [f"  {name:<{width}} : {results[name].get('status')}" for name in sorted(results)]
    logger.info("[BATCH SUMMARY]\n%s", "\n".join(lines))
    logger.info(
        "Batch finished in %.2fs: %d succeeded, %d failed",
        elapsed,
        len(succeeded),
        len(failed),
    )
    for name in failed:
        logger.warning("FAILED %s -> %s", name, results[name].get("validation_error"))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert Hive SQL files in src/original_code/ to BigQuery SQL.",
    )
    parser.add_argument(
        "files",
        nargs="*",
        help="File names inside src/original_code/ to convert. "
        "If omitted, --list is used, otherwise every *.hql file is converted.",
    )
    parser.add_argument(
        "-l",
        "--list",
        dest="list_file",
        help="Text file with one input file name per line ('#' starts a comment).",
    )
    parser.add_argument(
        "-p",
        "--pattern",
        default="*.hql",
        help="Glob used when scanning src/original_code/ (default: *.hql).",
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help=f"Number of files converted in parallel (default: {DEFAULT_WORKERS}).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> dict[str, dict]:
    """CLI entrypoint: resolve input files and run the batch conversion."""
    args = parse_args(argv)
    log_path = setup_logger(run_name="batch")
    logger = get_logger("main")

    try:
        file_names = get_input_files(
            INPUT_DIR,
            file_names=args.files,
            list_file=args.list_file,
            pattern=args.pattern,
        )
        if not file_names:
            logger.error("No input files to process; nothing to do")
            return {}

        workers = max(1, min(args.workers, len(file_names)))
        start = time.perf_counter()
        results = run_batch(file_names, workers=workers)
        log_batch_summary(results, time.perf_counter() - start)
        logger.info("Run log: %s", log_path)
        return results
    except Exception:
        logger.exception("Pipeline failed with an unhandled exception")
        raise
    finally:
        close_logger()


if __name__ == "__main__":
    main()

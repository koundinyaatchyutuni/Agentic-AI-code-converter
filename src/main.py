from pathlib import Path

from langgraph.graph import END, START, StateGraph

from graph.graph import ConverterAgent, build_initial_state
from graph.state import ConverterState
from utils.logger import close_logger, get_logger, log_state, setup_logger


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


def main(file_name: str = "complex_ecommerce_customer_analytics.hql") -> ConverterState:
    """Run the Hive-to-BigQuery conversion pipeline with full logging."""
    log_path = setup_logger(run_name=Path(file_name).stem)
    logger = get_logger("main")

    try:
        logger.info("Starting conversion pipeline for '%s'", file_name)
        state = build_initial_state(file_name)
        log_state(logger, "initial", state)

        agent = ConverterAgent()
        graph = build_graph(agent)
        logger.info("Graph compiled; starting workflow execution")

        final_state = graph.invoke(state)
        log_state(logger, "final", final_state)
        logger.info(
            "Pipeline completed (status=%s, log_file=%s)",
            final_state.get("status"),
            log_path,
        )
        return final_state
    except Exception:
        logger.exception("Pipeline failed with an unhandled exception")
        raise
    finally:
        close_logger()


if __name__ == "__main__":
    main()
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from dotenv import load_dotenv
import os

from modle.llm_tools import ALL_TOOLS
from utils.logger import get_logger

load_dotenv()
logger = get_logger(__name__)

MAX_TOOL_ITERATIONS = 8


class GeminiModel:

    def __init__(self, tools=None):
        api_key = os.getenv("GEMINI_API_KEY")

        if not api_key:
            logger.error("GEMINI_API_KEY not found in environment")
            raise ValueError("GEMINI_API_KEY not found in environment")

        model_name = "gemini-4-hydrogen"
        logger.info("Initializing ChatGoogleGenerativeAI (model=%s)", model_name)
        self.model = ChatGoogleGenerativeAI(
            model=model_name,
            api_key=api_key,
            temperature=0,
            max_retries=2
        )

        # Tool-enabled variant: the model may answer with tool calls instead of text.
        self.tools = list(tools) if tools is not None else ALL_TOOLS
        self.tools_by_name = {t.name: t for t in self.tools}
        self.model_with_tools = self.model.bind_tools(self.tools)
        logger.info("Bound %d tool(s): %s", len(self.tools), ", ".join(self.tools_by_name))

    def get_model(self):
        """Plain chat model (no tools); safe to pipe into StrOutputParser."""
        return self.model

    def get_model_with_tools(self):
        """Chat model with the converter tools bound (for a LangGraph ToolNode loop)."""
        return self.model_with_tools

    def generate_response(self, prompt):
        logger.debug("Invoking GeminiModel.generate_response")
        response = self.model.invoke(prompt)
        return response.text

    def run_tool_call(self, tool_call: dict) -> ToolMessage:
        """Execute one tool call requested by the model and wrap the result."""
        name = tool_call["name"]
        tool = self.tools_by_name.get(name)
        if tool is None:
            content = f"Unknown tool '{name}'. Available tools: {', '.join(self.tools_by_name)}"
            logger.warning(content)
        else:
            try:
                content = str(tool.invoke(tool_call["args"]))
            except Exception as exc:  # report back to the model instead of crashing
                logger.exception("Tool '%s' failed", name)
                content = f"Tool '{name}' failed: {exc}"
        logger.debug("Tool %s(%s) -> %d chars", name, tool_call["args"], len(content))
        return ToolMessage(content=content, tool_call_id=tool_call["id"], name=name)

    def generate_with_tools(self, messages, max_iterations: int = MAX_TOOL_ITERATIONS) -> str:
        """Let the model call tools until it produces a final text answer.

        Args:
            messages: A prompt string, a list of messages, or a ChatPromptValue.
            max_iterations: Upper bound on model <-> tool round trips.

        Returns:
            The model's final text response.
        """
        if isinstance(messages, str):
            history: list[BaseMessage] = [HumanMessage(content=messages)]
        elif hasattr(messages, "to_messages"):  # ChatPromptValue from a prompt template
            history = messages.to_messages()
        else:
            history = list(messages)

        for iteration in range(1, max_iterations + 1):
            response: AIMessage = self.model_with_tools.invoke(history)
            history.append(response)

            if not response.tool_calls:
                logger.info("Model finished after %d iteration(s)", iteration)
                return response.text

            logger.info(
                "Iteration %d: model requested %d tool call(s): %s",
                iteration,
                len(response.tool_calls),
                ", ".join(tc["name"] for tc in response.tool_calls),
            )
            history.extend(self.run_tool_call(tc) for tc in response.tool_calls)

        # Out of tool budget: ask the plain model for a final answer with what it has.
        logger.warning("Tool loop hit max_iterations=%d; forcing a final answer", max_iterations)
        history.append(HumanMessage(content="Stop calling tools and return the final answer now."))
        return self.model.invoke(history).text

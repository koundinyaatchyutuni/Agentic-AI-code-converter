
from langchain_google_genai import ChatGoogleGenerativeAI
from dotenv import load_dotenv
import os

from utils.logger import get_logger

load_dotenv()
logger = get_logger(__name__)


class GeminiModel:

    def __init__(self):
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
    def get_model(self):
        return self.model    

    def generate_response(self, prompt):
        logger.debug("Invoking GeminiModel.generate_response")
        response = self.model.invoke(prompt)
        return response.content

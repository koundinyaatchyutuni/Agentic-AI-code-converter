
from langchain_google_genai import ChatGoogleGenerativeAI
from dotenv import load_dotenv
import os

load_dotenv()


class GeminiModel:

    def __init__(self):
        api_key = os.getenv("GEMINI_API_KEY")

        if not api_key:
            raise ValueError("GEMINI_API_KEY not found in environment")

        self.model = ChatGoogleGenerativeAI(
            model="gemini-4-hydrogen",
            api_key=api_key,
            temperature=0,
            max_retries=2
        )

    def generate_response(self, prompt):
        response = self.model.invoke(prompt)
        return response.content

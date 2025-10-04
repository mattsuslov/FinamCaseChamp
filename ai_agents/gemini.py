from google import genai
from ai_agents.ai_base import AIBaseClient
from pydantic import BaseModel

class AIGeminiClient(AIBaseClient):
    def __init__(self, api_key):
        self.client = genai.Client(api_key=api_key)
        super().__init__(api_key)

    def generate(self, prompt: str, expected_answer: type[BaseModel] | None = None) -> BaseModel | None:
        response = self.client.models.generate_content(
            model="gemini-flash-latest",
            contents=prompt,
            config={
                "response_mime_type": "application/json",
                "response_schema": expected_answer,
            },
        )
        return response.parsed



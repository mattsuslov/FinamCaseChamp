from pydantic import BaseModel

class AIBaseClient:
    def __init__(self, api_key):
        self.api_key = api_key

    def generate(self, prompt: str, expected_answer: type[BaseModel] | None = None) -> BaseModel | None:
        raise NotImplementedError("This method should be overridden by subclasses")
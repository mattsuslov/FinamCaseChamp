
from ai_agents.ai_base import AIBaseClient
from ai_agents.promts import (
    HOTNESS_ANALYSIS_PROMPT, HOTNESS_ANALYSIS_ANSWER,
    ENTITY_EXTRACTION_PROMPT, ENTITY_EXTRACTION_ANSWER,
    WHY_NOW_GENERATION_PROMPT, WHY_NOW_GENERATION_ANSWER,
    DRAFT_CREATION_PROMPT, DRAFT_CREATION_ANSWER,
    TIMELINE_CREATION_PROMPT, TIMELINE_CREATION_ANSWER,
    DEDUPLICATION_PROMPT, DEDUPLICATION_ANSWER
)

class AINewsProcessor:
    def __init__(self, ai_client: AIBaseClient):
        self.ai_client = ai_client

    def multi_hotness_analysis(self, articles: list[dict], **kwargs) -> list[HOTNESS_ANALYSIS_ANSWER]:
        prompts = []
        for article in articles:
            prompt = HOTNESS_ANALYSIS_PROMPT.format(
                headline=article["headline"],
                content=article["content"],
                source=article["source"],
                pub_time=article["pub_time"],
                companies=article.get("companies", []),
                tickers=article.get("tickers", [])
            )
            prompts.append(prompt)
        
        MULTI_PROMPT = f"""
        Ты получишь сразу несоклько промптов. Рассмотри их отдельно и верни в ответ список сущностей, о которых тебя просят. 

        ДАЛЬШЕ ИДУТ ПРОМПТЫ 

        {'\n-----------\n'.join(prompts)}

        """
        response = self.ai_client.generate(MULTI_PROMPT, expected_answer=list[HOTNESS_ANALYSIS_ANSWER])
        return response
        
    def analyze_hotness(self, headline, content, source, pub_time, companies, tickers, **kwargs) -> HOTNESS_ANALYSIS_ANSWER:
        prompt = HOTNESS_ANALYSIS_PROMPT.format(
            headline=headline,
            content=content,
            source=source,
            pub_time=pub_time,
            companies=companies,
            tickers=tickers
        )
        
        response = self.ai_client.generate(prompt, expected_answer=HOTNESS_ANALYSIS_ANSWER)
        return response

    def extract_entities(self, full_text, headline, url) -> ENTITY_EXTRACTION_ANSWER:
        prompt = ENTITY_EXTRACTION_PROMPT.format(
            full_text=full_text,
            headline=headline,
            url=url
        )

        response = self.ai_client.generate(prompt, expected_answer=ENTITY_EXTRACTION_ANSWER)
        return response

    def generate_why_now(self, headline, content, hotness_score, entities, pub_time, source, **kwargs) -> WHY_NOW_GENERATION_ANSWER:
        prompt = WHY_NOW_GENERATION_PROMPT.format(
            headline=headline,
            content=content,
            hotness_score=hotness_score,
            entities=entities,
            pub_time=pub_time,
            source=source
        )
        
        response = self.ai_client.generate(prompt, expected_answer=WHY_NOW_GENERATION_ANSWER)
        return response

    def create_draft(self, headline, summary, hotness_score, why_now, entities, sources, **kwargs) -> DRAFT_CREATION_ANSWER:
        prompt = DRAFT_CREATION_PROMPT.format(
            headline=headline,
            summary=summary,
            hotness_score=hotness_score,
            why_now=why_now,
            entities=entities,
            sources=sources
        )
        
        response = self.ai_client.generate(prompt, expected_answer=DRAFT_CREATION_ANSWER)
        return response
    
    def create_timeline(self, content, pub_time, collection_time, sources, entities, **kwargs) -> TIMELINE_CREATION_ANSWER:
        prompt = TIMELINE_CREATION_PROMPT.format(
            content=content,
            pub_time=pub_time,
            collection_time=collection_time,
            sources=sources,
            entities=entities
        )
        
        response = self.ai_client.generate(prompt, expected_answer=TIMELINE_CREATION_ANSWER)
        return response
    
    def check_duplication(self, headline_1, content_1, source_1, time_1, 
                         headline_2, content_2, source_2, time_2, **kwargs) -> DEDUPLICATION_ANSWER:
        prompt = DEDUPLICATION_PROMPT.format(
            headline_1=headline_1, content_1=content_1, source_1=source_1, time_1=time_1,
            headline_2=headline_2, content_2=content_2, source_2=source_2, time_2=time_2
        )

        response = self.ai_client.generate(prompt, expected_answer=DEDUPLICATION_ANSWER)
        return response

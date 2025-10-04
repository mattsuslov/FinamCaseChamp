from pydantic import BaseModel, Field
from typing import List, Dict, Optional, Any
from datetime import datetime, timedelta

class ProcessedNews(BaseModel):
    headline: str
    hotness: float = Field(ge=0.0, le=1.0, description="Оценка горячести от 0 до 1")
    why_now: str = Field(description="1-2 фразы почему важно сейчас")
    entities: Dict[str, List[str]] = Field(description="Компании, тикеры, сектора, страны")
    sources: List[str] = Field(description="3-5 проверяемых ссылок")
    timeline: List[str] = Field(description="Ключевые метки времени")
    draft: str = Field(description="Черновик для поста/статьи")
    dedup_group: str = Field(description="ID кластера дубликатов")
    
    # Технические поля
    original_id: str
    processed_at: str
    processing_duration: float
    confidence_score: float
    content_quality: str


class RawNews(BaseModel):
    id: Optional[str] = Field(default=None)
    title: str = Field(default='')
    summary: Optional[str] = Field(default='')
    content: Optional[str] = Field(default='')
    link: Optional[str] = Field(default=None)
    published: Optional[datetime] = Field(default=None)
    author: Optional[str] = Field(default=None)
    source: Optional[str] = Field(default=None)
    collection_method: Optional[str] = Field(default=None)
    collection_timestamp: Optional[datetime] = Field(default=None)


class EnhancedArticle(BaseModel):
    headline: str = Field(default='')
    summary: Optional[str] = Field(default='')
    content: Optional[str] = Field(default='')
    url: Optional[str] = Field(default=None)
    published: Optional[datetime] = Field(default=None)
    author: Optional[str] = Field(default=None)
    source: Optional[str] = Field(default=None)
    full_text: str = Field(default='')
    body: Optional[str] = Field(default=None)
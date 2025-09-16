import threading # runs background job (fetches articles in every certain period)
from typing import List, Optional
from datetime import datetime # timestamp for when article is fetched
import os # reads environment variables (ADMIN_TOKEN, DB_PATH)

import feedparser # parses RSS feeds
from fastapi import FastAPI, HTTPException, Query, Header, status # main framework to build REST APIs
from pydantic import BaseModel # defines schemas for input/output JSON
from sqlalchemy import (
    Column, Integer, String, Text, DateTime,
    create_engine, UniqueConstraint
) # Object Relational Mapper (ORM) for SQLite database
from sqlalchemy.orm import declarative_base, sessionmaker 




# -----------------------------
# Settings
# -----------------------------
DB_URL = "sqlite:///./news.db"  # SQLite DB file
FETCH_INTERVAL_SECONDS = 10 * 60  # fetch every 10 minutes
FETCH_LIMIT_PER_SOURCE = 20

SOURCES = {
    "uzbekistan": "https://www.gazeta.uz/rss/",
    "kazakhstan": "https://tengrinews.kz/rss",
    "russia": "https://ria.ru/export/rss2/archive/index.xml"
}

# -----------------------------
# Database Models
# -----------------------------
Base = declarative_base()

class ArticleORM(Base):
    __tablename__ = "articles"
    id = Column(Integer, primary_key=True, index=True)
    source = Column(String(100), index=True)
    title = Column(String(1000))
    link = Column(String(2000), unique=True, index=True)
    published = Column(String(200), nullable=True)
    summary = Column(Text, nullable=True)
    fetched_at = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint('link', name='uix_link'),
    )

# Pydantic model for API responses
class Article(BaseModel):
    id: int
    source: str
    title: str
    link: str
    published: Optional[str] = None
    summary: Optional[str] = None
    fetched_at: datetime

    class Config:
        orm_mode = True

# -----------------------------
# Database Setup
# -----------------------------
engine = create_engine(DB_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base.metadata.create_all(bind=engine)

# -----------------------------
# Fetch and Save Functions
# -----------------------------
def fetch_feed_once(name: str, url: str, limit=FETCH_LIMIT_PER_SOURCE):
    """Fetch RSS feed and return list of dicts"""
    feed = feedparser.parse(url)
    entries = []
    for entry in feed.entries[:limit]:
        title = getattr(entry, "title", "")
        link = getattr(entry, "link", "")
        published = getattr(entry, "published", None)
        summary = getattr(entry, "summary", "")
        entries.append({
            "source": name,
            "title": title,
            "link": link,
            "published": published,
            "summary": summary
        })
    return entries

def upsert_articles(session, article_dicts: List[dict]):
    """Insert new articles, skip duplicates"""
    inserted = 0
    for a in article_dicts:
        exists = session.query(ArticleORM).filter(ArticleORM.link == a["link"]).first()
        if exists:
            continue
        obj = ArticleORM(**a)
        session.add(obj)
        try:
            session.commit()
            inserted += 1
        except:
            session.rollback()
    return inserted

def fetch_and_store_all():
    """Fetch all sources and store in DB"""
    session = SessionLocal()
    total_inserted = 0
    for name, url in SOURCES.items():
        items = fetch_feed_once(name, url)
        inserted = upsert_articles(session, items)
        total_inserted += inserted
    session.close()
    print(f"Inserted {total_inserted} new articles")

# -----------------------------
# Background Worker
# -----------------------------
def background_worker(stop_event: threading.Event):
    fetch_and_store_all()  # fetch immediately on startup
    while not stop_event.wait(FETCH_INTERVAL_SECONDS):
        fetch_and_store_all()

# -----------------------------
# FastAPI App
# -----------------------------
app = FastAPI(title="CIS News API")
bg_stop_event = threading.Event()
bg_thread = None

@app.on_event("startup")
def startup_event():
    global bg_thread
    bg_thread = threading.Thread(target=background_worker, args=(bg_stop_event,), daemon=True)
    bg_thread.start()

@app.on_event("shutdown")
def shutdown_event():
    bg_stop_event.set()
    if bg_thread:
        bg_thread.join()

@app.get("/")
def root():
    return {"message": "CIS News API. Use /articles, /fetch-now, /docs"}

@app.get("/fetch-now")
def fetch_now():
    fetch_and_store_all()
    return {"status": "ok"}

@app.get("/articles", response_model=List[Article])
def get_articles(source: Optional[str] = None, q: Optional[str] = None,
                 limit: int = 20, offset: int = 0):
    session = SessionLocal()
    query = session.query(ArticleORM)
    if source:
        query = query.filter(ArticleORM.source == source)
    if q:
        query = query.filter(ArticleORM.title.ilike(f"%{q}%"))
    results = query.order_by(ArticleORM.fetched_at.desc()).offset(offset).limit(limit).all()
    session.close()
    return results

@app.get("/articles/{source}", response_model=List[Article])
def get_articles_by_source(source: str, limit: int = 20, offset: int = 0):
    if source not in SOURCES:
        raise HTTPException(status_code=404, detail="source not configured")
    session = SessionLocal()
    results = session.query(ArticleORM).filter(ArticleORM.source == source).order_by(
        ArticleORM.fetched_at.desc()).offset(offset).limit(limit).all()
    session.close()
    return results

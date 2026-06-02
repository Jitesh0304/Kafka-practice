from dotenv import load_dotenv
from pathlib import Path
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
import os
from typing import AsyncGenerator


load_dotenv(os.path.join(Path(__file__).parent.parent.parent, 'credentials', '.env'))

DATABASE_URL_ASYNC = 'postgresql+asyncpg://{user}:{password}@{host}:{port}/{dbname}'.format(
    user = os.getenv("DB_USER"),
    password = os.getenv("DB_PASSWORD"),
    host = os.getenv("DB_HOST"),
    port = os.getenv("DB_PORT"),
    dbname = os.getenv("DB_NAME")
)

DATABASE_URL_SYNC = "postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}".format(
    user = os.getenv("DB_USER"),
    password = os.getenv("DB_PASSWORD"),
    host = os.getenv("DB_HOST"),
    port = os.getenv("DB_PORT"),
    dbname = os.getenv("DB_NAME")
)

async_engine = create_async_engine(
    DATABASE_URL_ASYNC, 
    echo=False,
    pool_size=50,
    max_overflow=100,
    pool_pre_ping=True
)

AsyncSessionLocal = async_sessionmaker(
    bind= async_engine,
    class_= AsyncSession,
    expire_on_commit= False
)

Base = declarative_base()


async def get_async_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        try:
            yield session
        finally:
            await session.close()



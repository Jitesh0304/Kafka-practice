# app/models/user.py

from sqlalchemy import Column, Integer, String, Text, DateTime, func
from src.database.config import Base


class User(Base):
    __tablename__ = "accounts"

    userid = Column(Integer, autoincrement=True, primary_key=True)
    email = Column(String(200), unique=True, nullable=False)
    username = Column(String(50), unique=True, nullable=False)
    age = Column(Integer, nullable=False)
    password = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())



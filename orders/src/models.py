# app/models/user.py

from sqlalchemy import Column, Integer, String, Text, DateTime, func
from src.database.config import Base


class Orders(Base):
    __tablename__ = "orders"

    orderid = Column(Integer, autoincrement=True, primary_key=True)
    product_id = Column(Integer, nullable=False)
    product_name = Column(String(100), nullable=False)
    user_id = Column(Integer, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())



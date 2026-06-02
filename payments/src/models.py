# app/models/user.py

from sqlalchemy import Column, Integer, String, Text, DateTime, func
from src.database.config import Base


class Payment(Base):
    __tablename__ = "payments"

    paymentid = Column(Integer, autoincrement=True, primary_key=True)
    order_id = Column(Integer, nullable=False)
    user_id = Column(Integer, nullable=False)
    payment_method = Column(String(30), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())



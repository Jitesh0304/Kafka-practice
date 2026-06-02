from pydantic import BaseModel, model_validator
from datetime import datetime


class UserJWTschema(BaseModel):
    userid: int
    email: str


class OrderBase(BaseModel):
    product_id: int
    product_name: str

    class Config:
        from_attributes = True
        protected_namespaces = ()


class OrderCreate(OrderBase):
    user_id: int

    class Config:
        from_attributes = True
        protected_namespaces = ()


class OrderRetrieve(OrderCreate):
    orderid: int
    created_at: datetime

    class Config:
        from_attributes = True
        protected_namespaces = ()




from pydantic import BaseModel, model_validator
from datetime import datetime


class UserJWTschema(BaseModel):
    userid: int
    email: str


class PaymentBase(BaseModel):
    order_id: int
    user_id: int
    payment_method: str

    class Config:
        from_attributes = True
        protected_namespaces = ()


class PaymentCreate(PaymentBase):
    pass

    class Config:
        from_attributes = True
        protected_namespaces = ()


class PaymentRetrieve(PaymentBase):
    paymentid: int
    created_at: datetime

    class Config:
        from_attributes = True
        protected_namespaces = ()




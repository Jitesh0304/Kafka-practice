from pydantic import BaseModel, model_validator
from datetime import datetime


class UserBase(BaseModel):
    username: str
    age: int
    email: str

    class Config:
        from_attributes = True
        protected_namespaces = ()


class UserCreate(UserBase):
    password: str
    password2: str

    @model_validator(mode='after')
    def check_passwords_match(self):
        if self.password != self.password2:
            raise ValueError('Passwords do not match')
        return self



class NewUserSaveDB(UserBase):
    password: str

    class Config:
        from_attributes = True
        protected_namespaces = ()



class UserRetrieve(UserBase):
    userid: int
    created_at: datetime
    
    class Config:
        from_attributes = True
        protected_namespaces = ()


class AccessAndRefreshToken(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str





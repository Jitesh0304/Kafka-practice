from typing import Annotated
from fastapi import Depends, HTTPException, status, Query, APIRouter
from src.schemas import UserCreate, UserRetrieve, NewUserSaveDB
from sqlalchemy.ext.asyncio import AsyncSession
from src.database.config import get_async_db
from src.utils import get_password_hash
from src.database.sql_queries import insert_data
from src.jwtTokens import get_current_user_schema



router = APIRouter(
    prefix= "/account",
)



@router.post("/create-user", tags=['user'], status_code=201)
async def create_new_user(req: UserCreate, db: AsyncSession = Depends(get_async_db)):

    hash_pswd = get_password_hash(req.password)

    requested_data = req.model_dump(exclude={"password2"})
    requested_data.update({"password": hash_pswd})

    resp = await insert_data(
        """
        INSERT INTO accounts (username, age, email, password) 
        VALUES (:username, :age, :email, :password)
        """,
        requested_data
    )

    if resp != 'success':
        raise HTTPException(detail= f"User create failed {resp}", status_code=400)
    return {'message': 'user created'}
    
    



@router.get("/profile", tags=['user'], response_model=UserRetrieve,
               status_code=200)
async def user_profile(current_user: Annotated[UserRetrieve, Depends(get_current_user_schema)]):
    return current_user




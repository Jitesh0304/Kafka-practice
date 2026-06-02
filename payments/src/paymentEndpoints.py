from typing import Annotated, List
from fastapi import Depends, HTTPException, APIRouter, Request
from sqlalchemy.ext.asyncio import AsyncSession
from src.database.config import get_async_db
from src.database.sql_queries import insert_data, select_data
from src.jwtTokens import get_current_user_schema
from src.schemas import UserJWTschema, PaymentRetrieve


router = APIRouter(
    prefix= "/payment",
)



@router.get("/get-payments", tags=['payment'], response_model=List[PaymentRetrieve], status_code=201)
async def create_new_user(current_user: Annotated[UserJWTschema, Depends(get_current_user_schema)]):
    payments = await select_data("""
            SELECT * FROM payments WHERE user_id = :id
        """, {'id': current_user.userid})
    if isinstance(payments, dict):
        payments = [payments]
    return payments
    





# from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from src.database.config import get_async_db
from typing import Union, List, Dict


async def select_data(query: str, data: dict = None):
    if data is None:
        data = {}
        
    try:
        # Correctly iterate the async generator
        async for db in get_async_db():
            # Use await for the async session execution
            response = await db.execute(text(query), data)
            columns = response.keys()
            rows = response.fetchall() # Use fetchall() instead of list()
            
            if not rows:
                return []
            if len(rows) == 1:
                return dict(zip(columns, rows[0]))
                
            return [dict(zip(columns, row)) for row in rows]
    except Exception as e:
        print(e)
        return []



async def insert_data(query: str, data: dict):
    # Fix 1: Properly initialize db as None for the except block scoping
    db = None

    try:
        async for session in get_async_db():
            db = session # Capture session reference for rollback scope
            
            result = await db.execute(text(query), data)

            await db.commit()

            inserted_row = result.fetchone()

            if inserted_row:
                return dict(inserted_row._mapping)

            return None
        
    except Exception as e:
        # Fix 4: Safely rollback only if session was successfully opened
        if db is not None:
            await db.rollback()
        print(f"Error -: {str(e)}")
        return None





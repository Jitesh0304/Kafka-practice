import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(os.path.join(Path(__file__).parent, 'credentials', '.env'))

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager


# @asynccontextmanager
# async def lifespan(app: FastAPI):
#     db_client = None
#     try:
#         db_client = check_db_connection()
#     except HTTPException as e:
#         raise e

#     yield

#     if db_client:
#         db_client.close()


app = FastAPI(
    title= "Kafka Account API",
    summary= "Kafka series",
    version= "0.0.1",
    # lifespan= lifespan
)

allow_origins = ["*"]

app.add_middleware(
    CORSMiddleware,
    allow_origins = allow_origins,
    allow_methods = ["*"],
    allow_headers = ["*"],
    # allow_credentials = True      # if allow_origins is for only specific endpoints
)


from src.userEndpoints import router as user_router
from src.authEndpoints import router as auth_router

app.include_router(auth_router)
app.include_router(user_router)




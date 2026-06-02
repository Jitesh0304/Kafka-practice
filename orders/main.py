import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(os.path.join(Path(__file__).parent, 'credentials', '.env'))

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from src.producer import producer, create_topic


@asynccontextmanager
async def lifespan(app: FastAPI):

    create_topic()
    
    app.state.producer = producer

    yield

    app.state.producer.flush()



app = FastAPI(
    title= "Kafka Order API",
    summary= "Kafka series",
    version= "0.0.1",
    lifespan= lifespan
)

allow_origins = ["*"]

app.add_middleware(
    CORSMiddleware,
    allow_origins = allow_origins,
    allow_methods = ["*"],
    allow_headers = ["*"],
    # allow_credentials = True      # if allow_origins is for only specific endpoints
)


from src.orderEndpoints import router

app.include_router(router)




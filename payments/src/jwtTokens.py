from datetime import datetime, timezone
import jwt
from fastapi.security import OAuth2PasswordBearer
from typing import Annotated
from fastapi import HTTPException, Depends, status
from src.database.sql_queries import select_data
from src.utils import check_jwt_payload_fields
from src.schemas import UserJWTschema




oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")



def jwt_decode(token) -> dict:
    try:
        public_key = open(r"C:\Users\jites\Desktop\Personal_projects\Inventory_Kafka_API\payments\credentials\public.pem").read()
        payload = jwt.decode(token, public_key, algorithms=["RS256"], leeway=10)
        return payload
    except Exception as e:
        return {}



async def get_current_user_schema(token: Annotated[str, Depends(oauth2_scheme)]):
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt_decode(token)

        if not check_jwt_payload_fields(payload):
            raise credentials_exception

        if payload and payload.get('type') != "access":
            raise credentials_exception

        exp_time = datetime.fromtimestamp(payload['exp'], tz= timezone.utc)
        if exp_time < datetime.now(timezone.utc):
            raise credentials_exception
        
    except Exception:
        raise credentials_exception
    
    payload["userid"] = int(payload["sub"])
    
    return UserJWTschema(**payload)



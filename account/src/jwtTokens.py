from datetime import datetime, timezone
import jwt
from fastapi.security import OAuth2PasswordBearer
from typing import Annotated
from fastapi import HTTPException, Depends, status
from src.utils import verify_password, jwt_payload, check_jwt_payload_fields
from src.database.sql_queries import select_data
from src.schemas import UserRetrieve



oauth2_scheme = OAuth2PasswordBearer(tokenUrl="auth/login")



def jwt_decode(token) -> dict:
    try:
        public_key = open(r"C:\Users\jites\Desktop\Personal_projects\Inventory_Kafka_API\account\credentials\public.pem").read()
        payload = jwt.decode(token, public_key, algorithms=["RS256"], leeway=10)
        return payload
    except Exception as e:
        print(e)
        return {}



async def authenticate_user_username(username: str, password: str):
    user = await select_data("SELECT * FROM accounts WHERE username = :name", {'name': username})
    if not user:
        return False
    if not verify_password(password, user['password']):
        return False
    print(user)
    return UserRetrieve(**user)



def create_access_token(user_id: int, email: str):
    payload = jwt_payload(user_id, email, "access")
    private_key = open(r"C:\Users\jites\Desktop\Personal_projects\Inventory_Kafka_API\account\credentials\private.pem").read()
    token = jwt.encode(payload, private_key, algorithm="RS256")
    return token


def create_refresh_token(user_id: int, email: str):
    payload = jwt_payload(user_id, email, "refresh")
    private_key = open(r"C:\Users\jites\Desktop\Personal_projects\Inventory_Kafka_API\account\credentials\private.pem").read()
    token = jwt.encode(payload, private_key, algorithm="RS256")
    return token


async def get_current_user_schema(token: Annotated[str, Depends(oauth2_scheme)]) -> UserRetrieve:
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt_decode(token)
        if not check_jwt_payload_fields(payload):
            raise credentials_exception
        
        if payload['type'] != "access":
            raise credentials_exception

        exp_time = datetime.fromtimestamp(payload['exp'], tz= timezone.utc)
        if exp_time < datetime.now(timezone.utc):
            raise credentials_exception
        
    except Exception:
        raise credentials_exception
    
    user = await select_data("SELECT * FROM accounts WHERE userid = :id", {"id": int(payload["sub"])})
    if not user:
        raise credentials_exception
    return UserRetrieve(**user)



from passlib.context import CryptContext
from datetime import datetime, timezone, timedelta
from typing import Literal
import uuid


pwd_context = CryptContext(schemes=["argon2"], 
                           deprecated="auto",
                           argon2__memory_cost = 65536,   # 64MB
                           argon2__time_cost = 2,
                           argon2__parallelism = 2
                           )


def verify_password(plain_password, hashed_password):
    return pwd_context.verify(plain_password, hashed_password)


def get_password_hash(password):
    return pwd_context.hash(password)


def check_jwt_payload_fields(data: dict):
    required_fields = {'sub', 'iat', 'jti', 'type', 'exp', 'email'}

    if required_fields.issubset(data.keys()):
        return True
    return False


def jwt_payload(userid: int, email: str, token_type: Literal['access', 'refresh']):
    """
    Payload contain:-
    - sub: userid
    - exp: Expiration time
    - email: user email
    - iat: Issued at
    - jti: Unique token ID (for revocation)
    - type: access / refresh
    """
    payload = {
    "sub": str(userid),
    "email": email,
    "iat": datetime.now(timezone.utc),
    "jti": str(uuid.uuid4()),
    "type": token_type
    }
    if token_type == 'access':
        payload.update({
            "exp": datetime.now(timezone.utc) + timedelta(minutes=60)
            }
        )
    else:
        payload.update({
            "exp": datetime.now(timezone.utc) + timedelta(hours=3)
            }
        )
    return payload



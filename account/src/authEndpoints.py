from typing import Annotated
from fastapi import HTTPException, status, Depends, APIRouter
from fastapi.security import OAuth2PasswordRequestForm
from src.schemas import AccessAndRefreshToken
from src.jwtTokens import authenticate_user_username, create_access_token, create_refresh_token


router = APIRouter(
    prefix= "/auth",
)


@router.post("/login", tags=['auth'], response_model=AccessAndRefreshToken,
                status_code= 200)
async def user_login_form(form_data: Annotated[OAuth2PasswordRequestForm, Depends()]
                     ) -> AccessAndRefreshToken:
    user = await authenticate_user_username(form_data.username, form_data.password)

    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect email or password or not an active user.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    access_token = create_access_token(
        user.userid, user.email
    )
    refresh_token = create_refresh_token(
        user.userid, user.email
    )
    return AccessAndRefreshToken(access_token=access_token, refresh_token=refresh_token, 
                                 token_type="bearer")



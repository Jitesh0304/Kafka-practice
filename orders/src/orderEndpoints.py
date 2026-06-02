from typing import Annotated, List
from fastapi import Depends, HTTPException, APIRouter, Request
from sqlalchemy.ext.asyncio import AsyncSession
from src.database.config import get_async_db
from src.database.sql_queries import insert_data, select_data
from src.jwtTokens import get_current_user_schema
from src.schemas import UserJWTschema, OrderBase, OrderRetrieve, OrderCreate
from confluent_kafka import Producer
import json

router = APIRouter(
    prefix= "/order",
)


def get_producer(request: Request) -> Producer:
    return request.app.state.producer


def order_report(err, msg):
    if err:
        print("Order failed:", err)
    else:
        print(
            f"Order to {msg.topic()}"
        )
    

def publish_order_event(producer: Producer, topic: str, data: dict, key: str):

    event_data = data.copy()

    if "created_at" in event_data:
        del event_data["created_at"]
    try:

        producer.produce(
            topic=topic,
            key=key,
            value=json.dumps(event_data).encode("utf-8"),
            callback=order_report
        )

        producer.poll(0)

    except Exception as e:
        print("Kafka Error:", e)


@router.post("/new-order", tags=['order'], response_model=OrderRetrieve, status_code=201)
async def create_new_user(current_user: Annotated[UserJWTschema, Depends(get_current_user_schema)],
                          req: OrderBase,
                          producer: Producer = Depends(get_producer)):
    requested_data = {
        "pr_id": req.product_id,
        "pr_name": req.product_name,
        "usr_id": current_user.userid
    }
    resp = await insert_data(
        """
        INSERT INTO orders (product_id, product_name, user_id) 
        VALUES (:pr_id, :pr_name, :usr_id)
        RETURNING *
        """,
        requested_data
    )

    if not resp:
        raise HTTPException(detail= f"Order create failed", status_code=400)

    publish_order_event(producer, "order.created", resp, str(resp['orderid']))

    return OrderRetrieve(**resp)



@router.get("/get-order", tags=['order'], response_model=List[OrderRetrieve], status_code=201)
async def create_new_user(current_user: Annotated[UserJWTschema, Depends(get_current_user_schema)]):
    orders = await select_data("""
            SELECT * FROM orders WHERE user_id = :id
        """, {'id': current_user.userid})
    if isinstance(orders, dict):
        orders = [orders]
    return orders
    





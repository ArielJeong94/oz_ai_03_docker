import uuid

import json

from fastapi import FastAPI, Body, HTTPException
from fastapi.responses import StreamingResponse
from redis import asyncio as aredis
from sqlalchemy import select

from connection_async import AsyncSessionFactory
from models import Conversation, Message


redis_client = aredis.from_url("redis://redis:6379", decode_responses=True)

app = FastAPI()

@app.post(
        "/conversations",
        summary="대화 시작 API",
        )
async def create_conversation_handler():
    async with AsyncSessionFactory() as session:
        conversation = Conversation()
        session.add(conversation)
        await session.commit()
        await session.refresh(conversation)
    return conversation

@app.get(
        "/conversations/{conversation_id}/messages",
        summary="전체 메세지 조회 API"
)
async def get_messages_handler(
    conversation_id: str
):
    async with AsyncSessionFactory() as session:
        stmt = (
            select(Message)
            .where(Message.conversation_id == conversation_id)
            .order_by(Message.id.asc())
        )
        result = await session.execute(stmt)
        messages = result.scalars().all()
    return messages

@app.post(
        "/conversation/{conversation_id}/messages",
        summary="메세지 생성 API",
        )
async def create_message_handler(
    conversation_id: str,
    user_input: str = Body(..., embed=True),
):
    async with AsyncSessionFactory() as session:
        # 1) 대화방 확인
        conversation = await session.get(Conversation, conversation_id)
        if not conversation:
            raise HTTPException(
                status_code=404,
                detail="Conversation Not Found"
            )
        
        # 2) 사용자 message 생성
        user_msg = Message(
            conversation_id=conversation.id,
            role="user",
            content=user_input,
        )
        session.add(user_msg)

        # 3) 이전 메시지 조회
        stmt = (
            select(Message)
            .where(Message.conversation_id == conversation.id)
            .order_by(Message.id.asc())    # id 기준 오름차순
        )
        result = await session.execute(stmt)
        messages = result.scalars().all()
        history = [
            {"role": m.role, "content": m.content} for m in messages
        ]

        # 4) 작업 내용을 Enqueue
        channel = conversation.id
        pubsub = redis_client.pubsub()
        await pubsub.subscribe(channel)

        task = {"channel": channel, "messages": history}
        await redis_client.lpush("queue", json.dumps(task))

        await session.commit()

    # 5) 채널 메시지 읽고, 토큰 반환
    async def event_listener():
        assistant_text = ""

        async for message in pubsub.listen():
            if message["type"] != "message":
                continue
            token = message["data"]
            if token == "[DONE]":
                break
            assistant_text += token
            yield token

        # LLM 응답 메시지 저장
        async with AsyncSessionFactory() as session:
            assistant_msg = Message(
                conversation_id=conversation_id,
                role="assistant",
                content=assistant_text
            )
            session.add(assistant_msg)
            await session.commit()
            
        await pubsub.unsubscribe(channel)
        await pubsub.close()
        
    # 6) 결과 수신
    return StreamingResponse(
        event_listener(),
        media_type="text/event-stream",
    )



# ===== 방법 2 =====

# @app.post("/chats")
# async def generate_chat_handler(
#     user_input: str = Body(..., embed=True),
#     conversation_id: str | None = Body(None, embed=True),
# ):
#     # A) conversatio_id is None -> 새로운 대화를 시작할 때
#     async with AsyncSessionFactory() as session:
#         # 새로운 대화를 시작
#         if conversation_id is None:
#             conversation = Conversation()
#             session.add(conversation)
#             await session.flush()    # conversation.id 확보

#         # 기존의 대화를 이어서 진행
#         else:
#             # conversation_id로 message 조회
#             conversation = await session.get(Conversation, conversation_id)
#             if not conversation:
#                 raise HTTPException(
#                     status_code=404,
#                     detail="Conversation Not Found"
#                 )
            
#         # 사용자 message 생성
#         user_msg = Message(
#             conversation_id=conversation.id,
#             role="user",
#             content=user_input,
#         )
#         session.add(user_msg)

#         # 이전 메시지 조회
#         stmt = (
#             select(Message.role, Message.content)
#             .where(Message.conversation_id == conversation.id)
#             .order_by(Message.id.asc())    # id 기준 오름차순
#         )
#         result = await session.execute(stmt)
#         messages: list[dict] = result.mappings().all()

#         # 작업 내용을 Enqueue
#         channel = conversation.id
#         pubsub = redis_client.pubsub()
#         await pubsub.subscribe(channel)

#         # 3) Queue를 통해 Worker에게 Task 전달(enqueue)
#         task = {"channel": channel, "messages": messages}
#         await redis_client.lpush("queue", json.dumps(task))

#     # 4) 채널 메시지 읽고, 토큰 반환
#     async def event_generator():

#         async for message in pubsub.listen():
#             if message["type"] != "message":
#                 continue
#             token = message["data"]
#             if token == "[DONE]":
#                 break
#             yield token
#         await pubsub.unsubscribe(channel)
#         await pubsub.close()
        
#     # 5) 결과 수신
#     return StreamingResponse(
#         event_generator(),
#         media_type="text/event-stream",
#     )
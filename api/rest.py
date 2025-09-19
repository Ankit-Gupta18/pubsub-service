"""REST API endpoints for the Pub/Sub service."""

import logging
from typing import Dict, Any
from fastapi import APIRouter, HTTPException, Header, Depends
from pydantic import BaseModel

from pubsub import PubSubHub
from utils import Config
from utils.logger import get_logger

logger = get_logger(__name__)

# Create router
router = APIRouter()

# Dependency to get the hub instance
def get_hub() -> PubSubHub:
    """Get the global PubSubHub instance."""
    from main import hub
    return hub

# Dependency to verify API key
async def verify_api_key(x_api_key: str = Header(..., alias="X-API-Key")):
    """Verify API key from header."""
    if x_api_key != Config.X_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")
    return x_api_key


# Request/Response models
class CreateTopicRequest(BaseModel):
    name: str


class CreateTopicResponse(BaseModel):
    status: str
    topic: str


class DeleteTopicResponse(BaseModel):
    status: str
    topic: str


class TopicInfo(BaseModel):
    name: str
    subscribers: int


class TopicsListResponse(BaseModel):
    topics: list[TopicInfo]


class HealthResponse(BaseModel):
    uptime_sec: int
    topics: int
    subscribers: int


class TopicStats(BaseModel):
    messages: int
    subscribers: int


class StatsResponse(BaseModel):
    topics: Dict[str, TopicStats]


# REST Endpoints

@router.post("/topics", response_model=CreateTopicResponse, status_code=201)
async def create_topic(
    request: CreateTopicRequest,
    _: str = Depends(verify_api_key),
    hub: PubSubHub = Depends(get_hub)
):
    """Create a new topic."""
    try:
        await hub.create_topic(request.name)
        logger.info(f"Created topic: {request.name}")
        return CreateTopicResponse(status="created", topic=request.name)
    except ValueError as e:
        logger.warning(f"Failed to create topic {request.name}: {e}")
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.error(f"Unexpected error creating topic {request.name}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")


@router.delete("/topics/{topic_name}", response_model=DeleteTopicResponse)
async def delete_topic(
    topic_name: str,
    _: str = Depends(verify_api_key),
    hub: PubSubHub = Depends(get_hub)
):
    """Delete a topic."""
    try:
        success = await hub.delete_topic(topic_name)
        if not success:
            raise HTTPException(status_code=404, detail="Topic not found")
        
        logger.info(f"Deleted topic: {topic_name}")
        return DeleteTopicResponse(status="deleted", topic=topic_name)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Unexpected error deleting topic {topic_name}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/topics", response_model=TopicsListResponse)
async def list_topics(
    _: str = Depends(verify_api_key),
    hub: PubSubHub = Depends(get_hub)
):
    """List all topics with subscriber counts."""
    try:
        topics_data = await hub.list_topics()
        topics = [TopicInfo(name=t["name"], subscribers=t["subscribers"]) for t in topics_data]
        return TopicsListResponse(topics=topics)
    except Exception as e:
        logger.error(f"Unexpected error listing topics: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/health", response_model=HealthResponse)
async def health_check(
    _: str = Depends(verify_api_key),
    hub: PubSubHub = Depends(get_hub)
):
    """Health check endpoint."""
    try:
        health_data = await hub.get_health()
        return HealthResponse(**health_data)
    except Exception as e:
        logger.error(f"Unexpected error in health check: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/stats", response_model=StatsResponse)
async def get_stats(
    _: str = Depends(verify_api_key),
    hub: PubSubHub = Depends(get_hub)
):
    """Get detailed statistics."""
    try:
        stats_data = await hub.get_stats()
        topics_stats = {
            name: TopicStats(messages=data["messages"], subscribers=data["subscribers"])
            for name, data in stats_data["topics"].items()
        }
        return StatsResponse(topics=topics_stats)
    except Exception as e:
        logger.error(f"Unexpected error getting stats: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

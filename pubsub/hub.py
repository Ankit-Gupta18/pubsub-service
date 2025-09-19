"""Central hub for managing topics and coordinating Pub/Sub operations."""

import asyncio
import logging
from typing import Dict, Optional, List, Any, TYPE_CHECKING
from .topic import Topic, TopicManager, Message
from .subscriber import SubscriberManager
from .errors import TopicNotFoundError, get_current_timestamp

if TYPE_CHECKING:
    from .subscriber import Subscriber

logger = logging.getLogger(__name__)


class PubSubHub:
    """Central hub for Pub/Sub operations."""
    
    def __init__(
        self,
        ring_buffer_size: int = 100,
        subscriber_queue_maxsize: int = 100,
        enqueue_timeout: float = 2.0
    ):
        self.subscriber_manager = SubscriberManager(
            queue_maxsize=subscriber_queue_maxsize,
            enqueue_timeout=enqueue_timeout
        )
        self.topic_manager = TopicManager(
            ring_buffer_size=ring_buffer_size,
            subscriber_manager=self.subscriber_manager
        )
        self._start_time = asyncio.get_event_loop().time()
        self._lock = asyncio.Lock()
    
    async def create_topic(self, name: str) -> Topic:
        """Create a new topic."""
        try:
            return await self.topic_manager.create_topic(name)
        except ValueError as e:
            raise e
    
    async def delete_topic(self, name: str) -> bool:
        """Delete a topic and notify all subscribers."""
        return await self.topic_manager.delete_topic(name)
    
    async def get_topic(self, name: str) -> Optional[Topic]:
        """Get topic by name."""
        return await self.topic_manager.get_topic(name)
    
    async def list_topics(self) -> List[Dict[str, any]]:
        """List all topics with subscriber counts."""
        return await self.topic_manager.list_topics()
    
    async def get_stats(self) -> Dict[str, any]:
        """Get comprehensive statistics."""
        topic_stats = await self.topic_manager.get_topic_stats()
        total_subscribers = sum(stats["subscribers"] for stats in topic_stats.values())
        
        return {
            "topics": topic_stats,
            "total_topics": len(topic_stats),
            "total_subscribers": total_subscribers,
            "uptime_sec": int(asyncio.get_event_loop().time() - self._start_time)
        }
    
    async def get_health(self) -> Dict[str, any]:
        """Get health status."""
        stats = await self.get_stats()
        return {
            "uptime_sec": stats["uptime_sec"],
            "topics": stats["total_topics"],
            "subscribers": stats["total_subscribers"]
        }
    
    async def create_subscriber(self, client_id: str, websocket) -> 'Subscriber':
        """Create a new subscriber."""
        return await self.subscriber_manager.create_subscriber(client_id, websocket)
    
    async def subscribe(self, topic_name: str, subscriber: 'Subscriber', last_n: int = 0) -> bool:
        """Subscribe to a topic with optional replay."""
        return await self.topic_manager.subscribe(topic_name, subscriber, last_n)
    
    async def unsubscribe(self, topic_name: str, subscriber: 'Subscriber') -> bool:
        """Unsubscribe from a topic."""
        return await self.topic_manager.unsubscribe(topic_name, subscriber)
    
    async def publish(self, topic_name: str, message_id: str, payload: Dict[str, Any]) -> bool:
        """Publish a message to a topic."""
        message = Message(
            id=message_id,
            payload=payload,
            ts=get_current_timestamp(),
            topic=topic_name
        )
        return await self.topic_manager.publish(topic_name, message)
    
    async def close_subscriber(self, subscriber: 'Subscriber'):
        """Close a subscriber and cleanup resources."""
        await self.subscriber_manager.close_subscriber(subscriber)
    
    async def shutdown(self):
        """Graceful shutdown - close all subscribers and cleanup."""
        logger.info("Starting graceful shutdown...")
        
        # Get all topics and their subscribers
        topics = await self.topic_manager.list_topics()
        
        # Close all subscribers
        for topic_info in topics:
            topic = await self.topic_manager.get_topic(topic_info["name"])
            if topic:
                for subscriber in list(topic.subscribers):
                    await self.subscriber_manager.send_info_message(
                        subscriber, "server_shutdown"
                    )
                    await self.close_subscriber(subscriber)
        
        logger.info("Graceful shutdown completed")

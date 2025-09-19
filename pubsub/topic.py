"""Topic data structure and management."""

import asyncio
import logging
from typing import Set, List, Dict, Any, Optional
from collections import deque
from dataclasses import dataclass, field
from .subscriber import Subscriber, SubscriberManager
from .errors import get_current_timestamp

logger = logging.getLogger(__name__)


@dataclass
class Message:
    """Represents a published message with metadata."""
    id: str
    payload: Dict[str, Any]
    ts: str
    topic: str


@dataclass
class Topic:
    """Represents a topic with ring buffer and subscribers."""
    name: str
    ring_buffer: deque = field(default_factory=lambda: deque(maxlen=100))
    subscribers: Set[Subscriber] = field(default_factory=set)
    messages_published: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    
    def __post_init__(self):
        """Initialize the topic after dataclass creation."""
        self._lock = asyncio.Lock()


class TopicManager:
    """Manages topics and message publishing/fan-out."""
    
    def __init__(self, ring_buffer_size: int = 100, subscriber_manager: SubscriberManager = None):
        self.ring_buffer_size = ring_buffer_size
        self.subscriber_manager = subscriber_manager or SubscriberManager()
        self._topics: Dict[str, Topic] = {}
        self._lock = asyncio.Lock()
    
    async def create_topic(self, name: str) -> Topic:
        """Create a new topic with ring buffer."""
        async with self._lock:
            if name in self._topics:
                raise ValueError(f"Topic '{name}' already exists")
            
            topic = Topic(
                name=name,
                ring_buffer=deque(maxlen=self.ring_buffer_size)
            )
            self._topics[name] = topic
            logger.info(f"Created topic '{name}'")
            return topic
    
    async def delete_topic(self, name: str) -> bool:
        """Delete a topic and notify all subscribers."""
        async with self._lock:
            if name not in self._topics:
                return False
            
            topic = self._topics[name]
            
            # Notify all subscribers about topic deletion
            for subscriber in list(topic.subscribers):
                await self.subscriber_manager.send_info_message(
                    subscriber, "topic_deleted", topic.name
                )
                await self.subscriber_manager.close_subscriber(subscriber)
            
            # Remove topic
            del self._topics[name]
            logger.info(f"Deleted topic '{name}' with {len(topic.subscribers)} subscribers")
            return True
    
    async def get_topic(self, name: str) -> Optional[Topic]:
        """Get topic by name."""
        async with self._lock:
            return self._topics.get(name)
    
    async def list_topics(self) -> List[Dict[str, Any]]:
        """List all topics with subscriber counts."""
        async with self._lock:
            return [
                {
                    "name": topic.name,
                    "subscribers": len(topic.subscribers)
                }
                for topic in self._topics.values()
            ]
    
    async def get_topic_stats(self) -> Dict[str, Dict[str, Any]]:
        """Get statistics for all topics."""
        async with self._lock:
            return {
                topic.name: {
                    "messages": topic.messages_published,
                    "subscribers": len(topic.subscribers)
                }
                for topic in self._topics.values()
            }
    
    async def subscribe(self, topic_name: str, subscriber: Subscriber, last_n: int = 0) -> bool:
        """Subscribe to a topic with optional replay."""
        topic = await self.get_topic(topic_name)
        if not topic:
            return False
        
        async with topic._lock:
            topic.subscribers.add(subscriber)
            logger.info(f"Subscriber {subscriber.client_id} subscribed to topic '{topic_name}'")
            
            # Handle replay if requested
            if last_n > 0:
                await self._replay_messages(topic, subscriber, last_n)
        
        return True
    
    async def unsubscribe(self, topic_name: str, subscriber: Subscriber) -> bool:
        """Unsubscribe from a topic."""
        topic = await self.get_topic(topic_name)
        if not topic:
            return False
        
        async with topic._lock:
            if subscriber in topic.subscribers:
                topic.subscribers.remove(subscriber)
                logger.info(f"Subscriber {subscriber.client_id} unsubscribed from topic '{topic_name}'")
                return True
        
        return False
    
    async def publish(self, topic_name: str, message: Message) -> bool:
        """Publish a message to a topic and fan-out to subscribers."""
        topic = await self.get_topic(topic_name)
        if not topic:
            return False
        
        # Add message to ring buffer
        message_dict = {
            "id": message.id,
            "payload": message.payload,
            "ts": message.ts,
            "topic": message.topic
        }
        
        async with topic._lock:
            topic.ring_buffer.append(message_dict)
            topic.messages_published += 1
            
            # Fan-out to all subscribers
            failed_subscribers = []
            for subscriber in topic.subscribers:
                success = await self.subscriber_manager.enqueue_message(subscriber, {
                    "type": "event",
                    "topic": topic_name,
                    "message": message_dict,
                    "ts": get_current_timestamp()
                })
                
                if not success:
                    failed_subscribers.append(subscriber)
            
            # Remove failed subscribers
            for subscriber in failed_subscribers:
                topic.subscribers.discard(subscriber)
                await self.subscriber_manager.send_error_and_disconnect(
                    subscriber, "SLOW_CONSUMER", "Consumer too slow, disconnecting"
                )
        
        logger.info(f"Published message to topic '{topic_name}', delivered to {len(topic.subscribers)} subscribers")
        return True
    
    async def _replay_messages(self, topic: Topic, subscriber: Subscriber, last_n: int):
        """Replay last N messages to subscriber (non-blocking)."""
        try:
            # Get last N messages from ring buffer
            messages = list(topic.ring_buffer)[-last_n:] if last_n > 0 else []
            
            logger.info(f"Replaying {len(messages)} messages to subscriber {subscriber.client_id}")
            
            # Enqueue replay messages with backpressure policy
            for message in messages:
                success = await self.subscriber_manager.enqueue_message(subscriber, {
                    "type": "event",
                    "topic": topic.name,
                    "message": message,
                    "ts": get_current_timestamp()
                })
                
                if not success:
                    # If we can't even replay, subscriber is too slow
                    await self.subscriber_manager.send_error_and_disconnect(
                        subscriber, "SLOW_CONSUMER", "Consumer too slow during replay, disconnecting"
                    )
                    break
                    
        except Exception as e:
            logger.error(f"Error during replay for subscriber {subscriber.client_id}: {e}")
            await self.subscriber_manager.send_error_and_disconnect(
                subscriber, "INTERNAL", "Error during message replay"
            )
    
    async def get_recent_messages(self, topic_name: str, count: int) -> List[Dict[str, Any]]:
        """Get recent messages from topic's ring buffer."""
        topic = await self.get_topic(topic_name)
        if not topic:
            return []
        
        async with topic._lock:
            return list(topic.ring_buffer)[-count:] if count > 0 else []

"""Subscriber data structure and management."""

import asyncio
import logging
from typing import Optional, Dict, Any
from dataclasses import dataclass
from .errors import SlowConsumerError, get_current_timestamp

logger = logging.getLogger(__name__)


@dataclass
class Subscriber:
    """Represents a WebSocket subscriber."""
    client_id: str
    websocket: Any  # WebSocket connection
    outbound_queue: asyncio.Queue
    task: Optional[asyncio.Task] = None
    
    def __post_init__(self):
        """Initialize the subscriber after dataclass creation."""
        self.task = None
    
    def __hash__(self):
        """Make subscriber hashable based on client_id."""
        return hash(self.client_id)
    
    def __eq__(self, other):
        """Compare subscribers based on client_id."""
        if not isinstance(other, Subscriber):
            return False
        return self.client_id == other.client_id


class SubscriberManager:
    """Manages subscriber lifecycle and message delivery."""
    
    def __init__(self, queue_maxsize: int = 100, enqueue_timeout: float = 2.0):
        self.queue_maxsize = queue_maxsize
        self.enqueue_timeout = enqueue_timeout
    
    async def create_subscriber(self, client_id: str, websocket: Any) -> Subscriber:
        """Create a new subscriber with outbound queue."""
        outbound_queue = asyncio.Queue(maxsize=self.queue_maxsize)
        subscriber = Subscriber(
            client_id=client_id,
            websocket=websocket,
            outbound_queue=outbound_queue
        )
        
        # Start the outbound task
        subscriber.task = asyncio.create_task(
            self._outbound_worker(subscriber)
        )
        
        logger.info(f"Created subscriber {client_id}")
        return subscriber
    
    async def _outbound_worker(self, subscriber: Subscriber):
        """Worker task that reads from queue and sends to WebSocket."""
        try:
            while True:
                message = await subscriber.outbound_queue.get()
                if message is None:  # Shutdown signal
                    break
                
                try:
                    await subscriber.websocket.send_json(message)
                    logger.debug(f"Sent message to subscriber {subscriber.client_id}")
                except Exception as e:
                    logger.error(f"Failed to send message to {subscriber.client_id}: {e}")
                    break
                    
        except asyncio.CancelledError:
            logger.info(f"Outbound worker for {subscriber.client_id} cancelled")
        except Exception as e:
            logger.error(f"Outbound worker error for {subscriber.client_id}: {e}")
        finally:
            logger.info(f"Outbound worker for {subscriber.client_id} stopped")
    
    async def enqueue_message(self, subscriber: Subscriber, message: Dict[str, Any]) -> bool:
        """
        Enqueue a message to subscriber's queue with backpressure policy.
        
        Returns True if successful, False if subscriber should be disconnected.
        """
        try:
            # Try to enqueue with timeout
            await asyncio.wait_for(
                subscriber.outbound_queue.put(message),
                timeout=self.enqueue_timeout
            )
            return True
            
        except asyncio.TimeoutError:
            # Backpressure: try to drop oldest message and enqueue new one
            try:
                # Try to remove oldest message
                try:
                    subscriber.outbound_queue.get_nowait()
                except asyncio.QueueEmpty:
                    # Queue is empty, can't drop anything
                    pass
                
                # Try to enqueue new message
                try:
                    subscriber.outbound_queue.put_nowait(message)
                    logger.warning(f"Dropped oldest message for slow consumer {subscriber.client_id}")
                    return True
                except asyncio.QueueFull:
                    # Still full after dropping, consumer is extremely slow
                    logger.error(f"Subscriber {subscriber.client_id} is extremely slow, disconnecting")
                    return False
                    
            except Exception as e:
                logger.error(f"Error in backpressure handling for {subscriber.client_id}: {e}")
                return False
                
        except Exception as e:
            logger.error(f"Error enqueueing message to {subscriber.client_id}: {e}")
            return False
    
    async def send_error_and_disconnect(self, subscriber: Subscriber, error_code: str, message: str):
        """Send error message and disconnect subscriber."""
        try:
            error_response = {
                "type": "error",
                "error": {
                    "code": error_code,
                    "message": message
                },
                "ts": get_current_timestamp()
            }
            await subscriber.websocket.send_json(error_response)
        except Exception as e:
            logger.error(f"Failed to send error to {subscriber.client_id}: {e}")
        finally:
            await self.close_subscriber(subscriber)
    
    async def close_subscriber(self, subscriber: Subscriber):
        """Close subscriber and cleanup resources."""
        try:
            # Cancel outbound task
            if subscriber.task and not subscriber.task.done():
                subscriber.task.cancel()
                try:
                    await subscriber.task
                except asyncio.CancelledError:
                    pass
            
            # Close WebSocket
            await subscriber.websocket.close()
            
            logger.info(f"Closed subscriber {subscriber.client_id}")
            
        except Exception as e:
            logger.error(f"Error closing subscriber {subscriber.client_id}: {e}")
    
    async def send_info_message(self, subscriber: Subscriber, msg: str, topic: str = None):
        """Send info message to subscriber."""
        try:
            info_message = {
                "type": "info",
                "msg": msg,
                "ts": get_current_timestamp()
            }
            if topic:
                info_message["topic"] = topic
                
            await subscriber.websocket.send_json(info_message)
        except Exception as e:
            logger.error(f"Failed to send info message to {subscriber.client_id}: {e}")

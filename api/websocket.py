"""WebSocket API handler for the Pub/Sub service."""

import json
import uuid
import asyncio
import logging
from typing import Dict, Any, Optional
from fastapi import WebSocket, WebSocketDisconnect, HTTPException
from pydantic import BaseModel, ValidationError

from pubsub import PubSubHub, create_error_response, ErrorCode, get_current_timestamp
from utils import Config
from utils.logger import get_logger

logger = get_logger(__name__)


# WebSocket message models
class ClientMessage(BaseModel):
    type: str
    topic: Optional[str] = None
    message: Optional[Dict[str, Any]] = None
    client_id: Optional[str] = None
    last_n: int = 0
    request_id: Optional[str] = None


class WebSocketManager:
    """Manages WebSocket connections and message handling."""
    
    def __init__(self, hub: PubSubHub):
        self.hub = hub
        self.active_connections: Dict[str, WebSocket] = {}
        self.subscriber_map: Dict[str, Any] = {}  # Maps client_id to subscriber
        self.heartbeat_tasks: Dict[str, asyncio.Task] = {}  # Maps client_id to heartbeat task
    
    async def connect(self, websocket: WebSocket, client_id: str):
        """Setup WebSocket connection and create subscriber."""
        self.active_connections[client_id] = websocket
        
        # Create subscriber
        subscriber = await self.hub.create_subscriber(client_id, websocket)
        self.subscriber_map[client_id] = subscriber
        
        # Start heartbeat task
        self.heartbeat_tasks[client_id] = asyncio.create_task(
            self._heartbeat_worker(client_id)
        )
        
        logger.info(f"WebSocket connected: {client_id}")
    
    async def disconnect(self, client_id: str):
        """Handle WebSocket disconnection."""
        if client_id in self.active_connections:
            del self.active_connections[client_id]
        
        if client_id in self.subscriber_map:
            subscriber = self.subscriber_map[client_id]
            await self.hub.close_subscriber(subscriber)
            del self.subscriber_map[client_id]
        
        # Cancel heartbeat task
        if client_id in self.heartbeat_tasks:
            self.heartbeat_tasks[client_id].cancel()
            del self.heartbeat_tasks[client_id]
        
        logger.info(f"WebSocket disconnected: {client_id}")
    
    async def handle_message(self, websocket: WebSocket, client_id: str, message: str):
        """Handle incoming WebSocket message."""
        try:
            logger.info(f"Received message from {client_id}: {message}")
            data = json.loads(message)
            client_msg = ClientMessage(**data)
            
            logger.info(f"Parsed message type: {client_msg.type}")
            
            # Route message based on type
            if client_msg.type == "subscribe":
                await self._handle_subscribe(client_id, client_msg)
            elif client_msg.type == "unsubscribe":
                await self._handle_unsubscribe(client_id, client_msg)
            elif client_msg.type == "publish":
                await self._handle_publish(client_id, client_msg)
            elif client_msg.type == "ping":
                await self._handle_ping(client_id, client_msg)
            else:
                await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                     f"Unknown message type: {client_msg.type}", 
                                     client_msg.request_id)
                
        except json.JSONDecodeError:
            await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                 "Invalid JSON message", None)
        except ValidationError as e:
            await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                 f"Invalid message format: {e}", None)
        except Exception as e:
            logger.error(f"Error handling message from {client_id}: {e}")
            await self._send_error(client_id, ErrorCode.INTERNAL, 
                                 "Internal server error", None)
    
    async def _handle_subscribe(self, client_id: str, msg: ClientMessage):
        """Handle subscribe message."""
        if not msg.topic:
            await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                 "Missing required field: topic", msg.request_id)
            return
        
        # Use the client_id from the message (should match the connection client_id)
        if msg.client_id and msg.client_id != client_id:
            await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                 "client_id mismatch", msg.request_id)
            return
        
        try:
            subscriber = self.subscriber_map.get(client_id)
            if not subscriber:
                await self._send_error(client_id, ErrorCode.INTERNAL, 
                                     "Subscriber not found", msg.request_id)
                return
            
            # Validate last_n
            last_n = max(0, min(msg.last_n or 0, Config.RING_BUFFER_N))
            
            success = await self.hub.subscribe(msg.topic, subscriber, last_n)
            if not success:
                await self._send_error(client_id, ErrorCode.TOPIC_NOT_FOUND, 
                                     f"Topic '{msg.topic}' not found", msg.request_id)
                return
            
            # Send ack
            await self._send_ack(client_id, msg.request_id, msg.topic, "ok")
            
        except Exception as e:
            logger.error(f"Error subscribing {client_id} to {msg.topic}: {e}")
            await self._send_error(client_id, ErrorCode.INTERNAL, 
                                 "Internal server error", msg.request_id)
    
    async def _handle_unsubscribe(self, client_id: str, msg: ClientMessage):
        """Handle unsubscribe message."""
        if not msg.topic:
            await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                 "Missing required field: topic", msg.request_id)
            return
        
        # Use the client_id from the message (should match the connection client_id)
        if msg.client_id and msg.client_id != client_id:
            await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                 "client_id mismatch", msg.request_id)
            return
        
        try:
            subscriber = self.subscriber_map.get(client_id)
            if not subscriber:
                await self._send_error(client_id, ErrorCode.INTERNAL, 
                                     "Subscriber not found", msg.request_id)
                return
            
            success = await self.hub.unsubscribe(msg.topic, subscriber)
            if not success:
                await self._send_error(client_id, ErrorCode.TOPIC_NOT_FOUND, 
                                     f"Topic '{msg.topic}' not found", msg.request_id)
                return
            
            # Send ack
            await self._send_ack(client_id, msg.request_id, msg.topic, "ok")
            
        except Exception as e:
            logger.error(f"Error unsubscribing {client_id} from {msg.topic}: {e}")
            await self._send_error(client_id, ErrorCode.INTERNAL, 
                                 "Internal server error", msg.request_id)
    
    async def _handle_publish(self, client_id: str, msg: ClientMessage):
        """Handle publish message."""
        if not msg.topic or not msg.message:
            await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                 "Missing required fields: topic, message", msg.request_id)
            return
        
        try:
            # Validate message structure
            if "id" not in msg.message or "payload" not in msg.message:
                await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                     "Message must contain 'id' and 'payload' fields", msg.request_id)
                return
            
            # Validate message ID is UUID string
            message_id = msg.message["id"]
            if not isinstance(message_id, str):
                await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                     "Message ID must be a UUID string", msg.request_id)
                return
            
            try:
                uuid.UUID(message_id)
            except (ValueError, TypeError):
                await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                     "Message ID must be a valid UUID string", msg.request_id)
                return
            
            # Validate payload size
            payload_json = json.dumps(msg.message["payload"], ensure_ascii=False)
            payload_bytes = payload_json.encode('utf-8')
            
            if len(payload_bytes) > Config.MAX_PAYLOAD_BYTES:
                await self._send_error(client_id, ErrorCode.BAD_REQUEST, 
                                     f"Payload too large: {len(payload_bytes)} bytes (max: {Config.MAX_PAYLOAD_BYTES})", 
                                     msg.request_id)
                return
            
            # Publish message
            success = await self.hub.publish(msg.topic, msg.message["id"], msg.message["payload"])
            if not success:
                await self._send_error(client_id, ErrorCode.TOPIC_NOT_FOUND, 
                                     f"Topic '{msg.topic}' not found", msg.request_id)
                return
            
            # Send ack
            await self._send_ack(client_id, msg.request_id, msg.topic, "ok")
            
        except Exception as e:
            logger.error(f"Error publishing message from {client_id}: {e}")
            await self._send_error(client_id, ErrorCode.INTERNAL, 
                                 "Internal server error", msg.request_id)
    
    async def _handle_ping(self, client_id: str, msg: ClientMessage):
        """Handle ping message."""
        logger.info(f"Handling ping from {client_id}")
        pong_response = {
            "type": "pong",
            "ts": get_current_timestamp()
        }
        if msg.request_id:
            pong_response["request_id"] = msg.request_id
        
        try:
            websocket = self.active_connections.get(client_id)
            if websocket:
                await websocket.send_json(pong_response)
                logger.info(f"Sent pong to {client_id}: {pong_response}")
            else:
                logger.error(f"No websocket found for client {client_id}")
        except Exception as e:
            logger.error(f"Error sending pong to {client_id}: {e}")
    
    async def _send_ack(self, client_id: str, request_id: Optional[str], topic: str, status: str):
        """Send acknowledgment message."""
        ack_response = {
            "type": "ack",
            "topic": topic,
            "status": status,
            "ts": get_current_timestamp()
        }
        if request_id:
            ack_response["request_id"] = request_id
        
        try:
            websocket = self.active_connections.get(client_id)
            if websocket:
                await websocket.send_json(ack_response)
        except Exception as e:
            logger.error(f"Error sending ack to {client_id}: {e}")
    
    async def _send_error(self, client_id: str, error_code: ErrorCode, message: str, request_id: Optional[str]):
        """Send error message."""
        error_response = create_error_response(error_code, message, request_id)
        
        try:
            websocket = self.active_connections.get(client_id)
            if websocket:
                await websocket.send_json(error_response)
        except Exception as e:
            logger.error(f"Error sending error to {client_id}: {e}")
    
    async def _heartbeat_worker(self, client_id: str):
        """Send periodic heartbeat messages to client."""
        logger.info(f"Starting heartbeat worker for {client_id}, interval: {Config.WS_PING_INTERVAL_SEC}s")
        try:
            while True:
                await asyncio.sleep(Config.WS_PING_INTERVAL_SEC)
                
                if client_id not in self.active_connections:
                    logger.info(f"Client {client_id} no longer active, stopping heartbeat")
                    break
                
                try:
                    heartbeat_message = {
                        "type": "info",
                        "msg": "ping",
                        "ts": get_current_timestamp()
                    }
                    
                    websocket = self.active_connections.get(client_id)
                    if websocket:
                        await websocket.send_json(heartbeat_message)
                        logger.info(f"Sent heartbeat to {client_id}: {heartbeat_message}")
                    else:
                        logger.warning(f"No websocket found for {client_id}, stopping heartbeat")
                        break
                        
                except Exception as e:
                    logger.error(f"Error sending heartbeat to {client_id}: {e}")
                    break
                    
        except asyncio.CancelledError:
            logger.info(f"Heartbeat worker for {client_id} cancelled")
        except Exception as e:
            logger.error(f"Heartbeat worker error for {client_id}: {e}")


# WebSocket endpoint
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint handler."""
    # Accept the connection first to get headers
    await websocket.accept()
    
    # Get API key from headers
    api_key = websocket.headers.get("x-api-key") or websocket.headers.get("X-API-Key")
    
    # Verify API key
    if not api_key or api_key != Config.X_API_KEY:
        await websocket.close(code=1008, reason="Unauthorized")
        return
    
    # Get hub instance
    from main import hub
    ws_manager = WebSocketManager(hub)
    
    # Wait for first message to get client_id
    client_id = None
    subscriber = None
    
    try:
        # Wait for first message to get client_id
        first_message = await websocket.receive_text()
        logger.info(f"Received first message: {first_message}")
        
        try:
            data = json.loads(first_message)
            client_msg = ClientMessage(**data)
            
            # Extract client_id from first message
            if client_msg.client_id:
                client_id = client_msg.client_id
            else:
                # Generate one if not provided
                client_id = str(uuid.uuid4())
                logger.info(f"Generated client_id: {client_id}")
            
            # Create subscriber with the client_id and start heartbeat
            await ws_manager.connect(websocket, client_id)
            
            # Handle the first message
            await ws_manager.handle_message(websocket, client_id, first_message)
            
        except (json.JSONDecodeError, ValidationError) as e:
            logger.error(f"Invalid first message: {e}")
            await websocket.close(code=1008, reason="Invalid first message")
            return
        
        while True:
            try:
                message = await websocket.receive_text()
                await ws_manager.handle_message(websocket, client_id, message)
            except WebSocketDisconnect:
                break
            except Exception as e:
                logger.error(f"WebSocket error for {client_id}: {e}")
                break
                
    except Exception as e:
        logger.error(f"WebSocket connection error for {client_id}: {e}")
    finally:
        await ws_manager.disconnect(client_id)

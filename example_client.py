#!/usr/bin/env python3
"""Example client for the Pub/Sub service."""

import asyncio
import json
import uuid
import websockets
import requests
from typing import Dict, Any


class PubSubClient:
    """Simple client for the Pub/Sub service."""
    
    def __init__(self, base_url: str = "http://localhost:8000", ws_url: str = "ws://localhost:8000", api_key: str = "test-api-key"):
        self.base_url = base_url
        self.ws_url = ws_url
        self.api_key = api_key
        self.headers = {"X-API-Key": api_key}
        self.ws_headers = [("X-API-Key", api_key)]
    
    def create_topic(self, name: str) -> bool:
        """Create a topic via REST API."""
        try:
            response = requests.post(
                f"{self.base_url}/api/v1/topics",
                json={"name": name},
                headers=self.headers
            )
            return response.status_code == 201
        except Exception as e:
            print(f"Error creating topic {name}: {e}")
            return False
    
    def delete_topic(self, name: str) -> bool:
        """Delete a topic via REST API."""
        try:
            response = requests.delete(
                f"{self.base_url}/api/v1/topics/{name}",
                headers=self.headers
            )
            return response.status_code == 200
        except Exception as e:
            print(f"Error deleting topic {name}: {e}")
            return False
    
    def list_topics(self) -> Dict[str, Any]:
        """List all topics via REST API."""
        try:
            response = requests.get(
                f"{self.base_url}/api/v1/topics",
                headers=self.headers
            )
            return response.json() if response.status_code == 200 else {}
        except Exception as e:
            print(f"Error listing topics: {e}")
            return {}
    
    def get_health(self) -> Dict[str, Any]:
        """Get health status via REST API."""
        try:
            response = requests.get(
                f"{self.base_url}/api/v1/health",
                headers=self.headers
            )
            return response.json() if response.status_code == 200 else {}
        except Exception as e:
            print(f"Error getting health: {e}")
            return {}
    
    async def websocket_client(self, topic: str, client_id: str = None):
        """WebSocket client for real-time messaging."""
        if not client_id:
            client_id = f"client-{uuid.uuid4().hex[:8]}"
        
        uri = f"{self.ws_url}/ws"
        
        try:
            async with websockets.connect(uri, extra_headers=self.ws_headers) as websocket:
                print(f"Connected as {client_id}")
                
                # Subscribe to topic with replay
                subscribe_msg = {
                    "type": "subscribe",
                    "topic": topic,
                    "client_id": client_id,
                    "last_n": 5,
                    "request_id": str(uuid.uuid4())
                }
                await websocket.send(json.dumps(subscribe_msg))
                print(f"Subscribed to topic '{topic}' with replay")
                
                # Listen for messages
                async for message in websocket:
                    data = json.loads(message)
                    print(f"[{client_id}] Received: {data}")
                    
                    if data["type"] == "event":
                        print(f"[{client_id}] New message: {data['message']['payload']}")
                    elif data["type"] == "info":
                        print(f"[{client_id}] Info: {data['msg']}")
                    elif data["type"] == "error":
                        print(f"[{client_id}] Error: {data['error']}")
                        
        except websockets.exceptions.ConnectionClosed:
            print(f"WebSocket connection closed for {client_id}")
        except Exception as e:
            print(f"WebSocket error for {client_id}: {e}")
    
    async def publisher(self, topic: str, num_messages: int = 10):
        """Publish messages to a topic."""
        uri = f"{self.ws_url}/ws"
        
        try:
            async with websockets.connect(uri, extra_headers=self.ws_headers) as websocket:
                print(f"Publisher connected to topic '{topic}'")
                
                for i in range(num_messages):
                    message = {
                        "type": "publish",
                        "topic": topic,
                        "message": {
                            "id": str(uuid.uuid4()),
                            "payload": {
                                "message_id": i + 1,
                                "content": f"Test message {i + 1}",
                                "timestamp": asyncio.get_event_loop().time()
                            }
                        },
                        "request_id": str(uuid.uuid4())
                    }
                    
                    await websocket.send(json.dumps(message))
                    print(f"Published message {i + 1}")
                    
                    # Wait for ack
                    response = await websocket.recv()
                    ack_data = json.loads(response)
                    if ack_data["type"] == "ack" and ack_data["status"] == "ok":
                        print(f"Message {i + 1} acknowledged")
                    else:
                        print(f"Message {i + 1} failed: {ack_data}")
                    
                    await asyncio.sleep(1)  # Rate limiting
                    
        except Exception as e:
            print(f"Publisher error: {e}")


async def demo():
    """Demonstrate the Pub/Sub service."""
    client = PubSubClient(api_key="test-api-key")
    
    print("=== Pub/Sub Service Demo ===\n")
    
    # 1. Create topic
    topic_name = "demo-topic"
    print(f"1. Creating topic '{topic_name}'...")
    if client.create_topic(topic_name):
        print("✓ Topic created successfully")
    else:
        print("✗ Failed to create topic")
        return
    
    # 2. List topics
    print(f"\n2. Listing topics...")
    topics = client.list_topics()
    print(f"Topics: {topics}")
    
    # 3. Health check
    print(f"\n3. Health check...")
    health = client.get_health()
    print(f"Health: {health}")
    
    # 4. Start subscriber
    print(f"\n4. Starting subscriber...")
    subscriber_task = asyncio.create_task(
        client.websocket_client(topic_name, "demo-subscriber")
    )
    
    # Wait a bit for subscriber to connect
    await asyncio.sleep(2)
    
    # 5. Publish messages
    print(f"\n5. Publishing messages...")
    publisher_task = asyncio.create_task(
        client.publisher(topic_name, 5)
    )
    
    # Wait for publisher to finish
    await publisher_task
    
    # Wait a bit more for messages to be delivered
    await asyncio.sleep(3)
    
    # 6. Cancel subscriber
    subscriber_task.cancel()
    try:
        await subscriber_task
    except asyncio.CancelledError:
        pass
    
    # 7. Cleanup
    print(f"\n6. Cleaning up...")
    if client.delete_topic(topic_name):
        print("✓ Topic deleted successfully")
    else:
        print("✗ Failed to delete topic")
    
    print("\n=== Demo Complete ===")


if __name__ == "__main__":
    # Install required packages if not available
    try:
        import websockets
        import requests
    except ImportError:
        print("Installing required packages...")
        import subprocess
        subprocess.run(["pip", "install", "websockets", "requests"])
        import websockets
        import requests
    
    asyncio.run(demo())

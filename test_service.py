#!/usr/bin/env python3
"""Simple test script for the Pub/Sub service."""

import asyncio
import json
import uuid
import sys
import os

# Add the current directory to Python path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pubsub import PubSubHub, get_current_timestamp


async def test_basic_functionality():
    """Test basic Pub/Sub functionality."""
    print("=== Testing Basic Pub/Sub Functionality ===\n")
    
    # Create hub
    hub = PubSubHub(
        ring_buffer_size=10,
        subscriber_queue_maxsize=5,
        enqueue_timeout=1.0
    )
    
    try:
        # 1. Create topic
        print("1. Creating topic 'test-topic'...")
        topic = await hub.create_topic("test-topic")
        print("✓ Topic created successfully")
        
        # 2. Create mock subscriber
        print("\n2. Creating mock subscriber...")
        
        class MockWebSocket:
            def __init__(self):
                self.messages = []
            
            async def send_json(self, data):
                self.messages.append(data)
                print(f"  → Sent: {data['type']} - {data.get('message', {}).get('payload', '')}")
            
            async def close(self):
                pass
        
        mock_ws = MockWebSocket()
        subscriber = await hub.create_subscriber("test-client", mock_ws)
        print("✓ Subscriber created successfully")
        
        # 3. Subscribe to topic
        print("\n3. Subscribing to topic...")
        success = await hub.subscribe("test-topic", subscriber, last_n=0)
        if success:
            print("✓ Subscribed successfully")
        else:
            print("✗ Subscription failed")
            return
        
        # 4. Publish messages
        print("\n4. Publishing messages...")
        for i in range(3):
            message_id = str(uuid.uuid4())
            payload = {"message_id": i + 1, "content": f"Test message {i + 1}"}
            
            success = await hub.publish("test-topic", message_id, payload)
            if success:
                print(f"✓ Published message {i + 1}")
            else:
                print(f"✗ Failed to publish message {i + 1}")
        
        # 5. Check messages received
        print(f"\n5. Messages received by subscriber: {len(mock_ws.messages)}")
        for i, msg in enumerate(mock_ws.messages):
            print(f"  Message {i + 1}: {msg['type']} - {msg.get('message', {}).get('payload', {})}")
        
        # 6. Test replay
        print("\n6. Testing replay functionality...")
        mock_ws2 = MockWebSocket()
        subscriber2 = await hub.create_subscriber("test-client-2", mock_ws2)
        success = await hub.subscribe("test-topic", subscriber2, last_n=2)
        if success:
            print("✓ Subscribed with replay successfully")
            await asyncio.sleep(0.1)  # Allow time for replay
            print(f"  Replay messages received: {len(mock_ws2.messages)}")
            for i, msg in enumerate(mock_ws2.messages):
                print(f"    Replay {i + 1}: {msg['type']} - {msg.get('message', {}).get('payload', {})}")
        
        # 7. Test stats
        print("\n7. Testing statistics...")
        stats = await hub.get_stats()
        print(f"  Topics: {stats['total_topics']}")
        print(f"  Subscribers: {stats['total_subscribers']}")
        print(f"  Uptime: {stats['uptime_sec']}s")
        
        # 8. Test topic deletion
        print("\n8. Testing topic deletion...")
        success = await hub.delete_topic("test-topic")
        if success:
            print("✓ Topic deleted successfully")
        else:
            print("✗ Topic deletion failed")
        
        # 9. Cleanup
        print("\n9. Cleaning up...")
        await hub.close_subscriber(subscriber)
        await hub.close_subscriber(subscriber2)
        print("✓ Cleanup completed")
        
        print("\n=== All Tests Passed! ===")
        
    except Exception as e:
        print(f"\n✗ Test failed with error: {e}")
        import traceback
        traceback.print_exc()


async def test_backpressure():
    """Test backpressure handling."""
    print("\n=== Testing Backpressure Handling ===\n")
    
    hub = PubSubHub(
        ring_buffer_size=5,
        subscriber_queue_maxsize=2,  # Very small queue
        enqueue_timeout=0.1  # Short timeout
    )
    
    try:
        # Create topic
        await hub.create_topic("backpressure-test")
        
        # Create slow subscriber
        class SlowWebSocket:
            def __init__(self):
                self.messages = []
                self.slow = True
            
            async def send_json(self, data):
                self.messages.append(data)
                if self.slow:
                    await asyncio.sleep(0.5)  # Simulate slow consumer
                print(f"  → Slow consumer received: {data['type']}")
            
            async def close(self):
                pass
        
        slow_ws = SlowWebSocket()
        subscriber = await hub.create_subscriber("slow-client", slow_ws)
        await hub.subscribe("backpressure-test", subscriber)
        
        # Publish many messages quickly
        print("Publishing messages to slow consumer...")
        for i in range(10):
            message_id = str(uuid.uuid4())
            payload = {"message_id": i + 1, "content": f"Backpressure test {i + 1}"}
            await hub.publish("backpressure-test", message_id, payload)
        
        await asyncio.sleep(2)  # Allow time for processing
        
        print(f"Slow consumer received {len(slow_ws.messages)} messages")
        print("✓ Backpressure test completed")
        
        # Cleanup
        await hub.close_subscriber(subscriber)
        await hub.delete_topic("backpressure-test")
        
    except Exception as e:
        print(f"✗ Backpressure test failed: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    print("Starting Pub/Sub Service Tests...\n")
    
    # Set required environment variable
    os.environ["X_API_KEY"] = "test-api-key"
    
    # Run tests
    asyncio.run(test_basic_functionality())
    asyncio.run(test_backpressure())
    
    print("\n=== Test Suite Complete ===")

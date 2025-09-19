# Pub/Sub Service

A production-ready, in-memory Pub/Sub service built with FastAPI and WebSocket support. This service provides real-time message publishing and subscription capabilities with configurable backpressure handling and message replay.

## Features

- **REST API**: Create/delete topics, list topics, health checks, and statistics
- **WebSocket API**: Real-time publish/subscribe with message replay
- **Thread-safe**: Concurrent operations with proper synchronization
- **Backpressure Policy**: BlockWithTimeout + DropOld fallback for slow consumers
- **Message Replay**: Configurable ring buffer for message history
- **API Key Authentication**: Secure access via X-API-Key header
- **Graceful Shutdown**: Clean disconnection of all clients
- **Docker Support**: Ready-to-deploy containerized application

## Architecture

The service follows a clean architecture pattern with clear separation of concerns:

- **`pubsub/`**: Core domain logic (framework-agnostic)
  - `hub.py`: Central coordination and topic management
  - `topic.py`: Topic implementation with ring buffer
  - `subscriber.py`: Subscriber management and message delivery
  - `errors.py`: Custom exceptions and error handling

- **`api/`**: HTTP and WebSocket adapters
  - `rest.py`: REST API endpoints
  - `websocket.py`: WebSocket message handling

- **`utils/`**: Configuration and utilities
  - `config.py`: Environment variable management
  - `logger.py`: Logging configuration

## Configuration

The service is configured via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `X_API_KEY` | test-api-key-123 | API key for authentication |
| `MAX_PAYLOAD_BYTES` | 65536 | Maximum message payload size (64KB) |
| `RING_BUFFER_N` | 100 | Ring buffer size per topic |
| `SUBSCRIBER_QUEUE_MAXSIZE` | 100 | Subscriber outbound queue size |
| `ENQUEUE_BLOCK_TIMEOUT_SEC` | 2.0 | Backpressure timeout in seconds |
| `WS_PING_INTERVAL_SEC` | 30 | WebSocket ping interval |
| `HOST` | 0.0.0.0 | Server host |
| `PORT` | 8000 | Server port |

## Backpressure Policy

The service implements a sophisticated backpressure policy to handle slow consumers:

1. **BlockWithTimeout**: When enqueueing to a subscriber's queue, block for up to `ENQUEUE_BLOCK_TIMEOUT_SEC` (default 2 seconds)
2. **DropOld Fallback**: If the queue is still full after timeout, drop the oldest message and enqueue the new one
3. **Slow Consumer Detection**: If dropping is not possible or subscriber is extremely slow, send `SLOW_CONSUMER` error and disconnect

This policy balances reliability with server protection, ensuring that slow consumers don't impact the overall system performance.

## API Reference

### REST Endpoints

All REST endpoints require the `X-API-Key` header.

#### Create Topic
```http
POST /api/v1/topics
Content-Type: application/json
X-API-Key: your-api-key

{
  "name": "orders"
}
```

#### Delete Topic
```http
DELETE /api/v1/topics/{name}
X-API-Key: your-api-key
```

#### List Topics
```http
GET /api/v1/topics
X-API-Key: your-api-key
```

#### Health Check
```http
GET /api/v1/health
X-API-Key: your-api-key
```

#### Statistics
```http
GET /api/v1/stats
X-API-Key: your-api-key
```

### WebSocket API

Connect to `/ws` with the `X-API-Key` - test-api-key-123 header.

#### Client ID Considerations

- **First message determines the client_id** for the entire connection
- **All messages must use the same client_id** or omit it
- **If you don't provide client_id** in the first message, server generates one
- **Server validates** that subsequent messages use the same client_id

#### Client Messages

**Subscribe**
```json
{
  "type": "subscribe",
  "topic": "orders",
  "client_id": "s1",
  "last_n": 10,
  "request_id": "req-123"
}
```

**Unsubscribe**
```json
{
  "type": "unsubscribe",
  "topic": "orders",
  "client_id": "s1",
  "request_id": "req-124"
}
```

**Publish**
```json
{
  "type": "publish",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {"order_id": "ORD-123", "amount": 99.5}
  },
  "request_id": "req-125"
}
```

**Ping**
```json
{
  "type": "ping",
  "request_id": "ping-abc"
}
```

#### Server Messages

**Acknowledgment**
```json
{
  "type": "ack",
  "request_id": "req-123",
  "topic": "orders",
  "status": "ok",
  "ts": "2025-01-27T10:00:00Z"
}
```

**Event Delivery**
```json
{
  "type": "event",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {"order_id": "ORD-123", "amount": 99.5}
  },
  "ts": "2025-01-27T10:01:00Z"
}
```

**Error**
```json
{
  "type": "error",
  "request_id": "req-123",
  "error": {
    "code": "BAD_REQUEST",
    "message": "Invalid message format"
  },
  "ts": "2025-01-27T10:02:00Z"
}
```

**Info**
```json
{
  "type": "info",
  "msg": "topic_deleted",
  "topic": "orders",
  "ts": "2025-01-27T10:03:00Z"
}
```

## Running the Service

### Local Development

1. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

2. **Set up environment variables**:
   ```bash
   # Option 1: Copy the template and modify
   cp env.template .env
   # Edit .env with your values
   
   # Option 2: Set environment variables directly
   export X_API_KEY="test-api-key-123"
   export MAX_PAYLOAD_BYTES=65536
   export RING_BUFFER_N=100
   ```

3. **Run the service**:
   ```bash
   python main.py
   # or
   python run.py
   ```

### Docker

1. **Build the image**:
   ```bash
   docker build -t pubsub-service .
   ```

2. **Run the container**:
   ```bash
   docker run -p 8000:8000 \
     -e X_API_KEY="test-api-key-123" \
     -e MAX_PAYLOAD_BYTES=65536 \
     -e RING_BUFFER_N=100 \
     pubsub-service
   ```

### Docker Compose

```yaml
version: '3.8'
services:
  pubsub:
    build: .
    ports:
      - "8000:8000"
    environment:
      - X_API_KEY=your-secret-api-key
      - MAX_PAYLOAD_BYTES=65536
      - RING_BUFFER_N=100
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8000/api/v1/health"]
      interval: 30s
      timeout: 10s
      retries: 3
```

## Design Choices and Assumptions

### Backpressure Policy
- **BlockWithTimeout (2s) + DropOld**: Balances reliability with server protection
- **Reasoning**: Prevents slow consumers from blocking the entire system while maintaining message delivery for most cases

### Ring Buffer Size
- **Default 100 messages per topic**: Provides reasonable replay capability without excessive memory usage
- **Configurable**: Can be adjusted based on use case requirements

### No Persistence
- **In-memory only**: Fast performance and simple deployment
- **Trade-off**: Messages are lost on restart, suitable for real-time scenarios

### Authorization
- **X-API-Key header**: Simple but effective authentication
- **Required for all operations**: Both REST and WebSocket endpoints

### Topic Deletion Behavior
- **Notify subscribers**: Send `topic_deleted` info message before disconnecting
- **Clean removal**: All subscribers are unsubscribed and connections closed

### Graceful Shutdown
- **Best-effort flush**: Try to deliver queued messages before closing
- **Info notification**: Send `server_shutdown` message to all connected clients
- **Signal handling**: Responds to SIGINT and SIGTERM

## Limitations

- **Single process**: Not horizontally scalable
- **Memory limited**: All data stored in RAM
- **No persistence**: Messages lost on restart
- **No clustering**: Single point of failure

## Example Client

Here's a simple Python client example:

```python
import asyncio
import websockets
import json
import uuid

async def pubsub_client():
    uri = "ws://localhost:8000/ws"
    headers = {"X-API-Key": "your-secret-api-key"}
    
    async with websockets.connect(uri, extra_headers=headers) as websocket:
        # Subscribe to topic with replay
        subscribe_msg = {
            "type": "subscribe",
            "topic": "orders",
            "client_id": "client-1",
            "last_n": 5,
            "request_id": str(uuid.uuid4())
        }
        await websocket.send(json.dumps(subscribe_msg))
        
        # Listen for messages
        async for message in websocket:
            data = json.loads(message)
            print(f"Received: {data}")
            
            if data["type"] == "event":
                print(f"New order: {data['message']['payload']}")

if __name__ == "__main__":
    asyncio.run(pubsub_client())
```

## Testing

The service includes comprehensive error handling and validation:

- **Message validation**: UUID format, payload size limits
- **Topic validation**: Existence checks for publish/subscribe operations
- **Authentication**: API key validation for all endpoints
- **Backpressure testing**: Slow consumer scenarios
- **Graceful shutdown**: Signal handling and cleanup

## Monitoring

Use the provided endpoints for monitoring:

- **`/api/v1/health`**: Service health and basic metrics
- **`/api/v1/stats`**: Detailed statistics per topic
- **`/api/v1/topics`**: Current topics and subscriber counts

## License

This project is provided as-is for demonstration purposes.

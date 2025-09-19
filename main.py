"""Main entry point for the Pub/Sub service."""

import asyncio
import signal
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware

from pubsub import PubSubHub
from api import rest_router, websocket_endpoint
from utils import Config, setup_logging

# Global hub instance
hub: PubSubHub = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager for startup and shutdown."""
    global hub
    
    # Startup
    setup_logging()
    logger = logging.getLogger(__name__)
    logger.info("Starting Pub/Sub service...")
    
    # Initialize hub
    hub = PubSubHub(
        ring_buffer_size=Config.RING_BUFFER_N,
        subscriber_queue_maxsize=Config.SUBSCRIBER_QUEUE_MAXSIZE,
        enqueue_timeout=Config.ENQUEUE_BLOCK_TIMEOUT_SEC
    )
    
    logger.info("Pub/Sub service started successfully")
    
    # Setup graceful shutdown
    def signal_handler(signum, frame):
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        asyncio.create_task(hub.shutdown())
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        yield
    finally:
        # Shutdown
        logger.info("Shutting down Pub/Sub service...")
        if hub:
            await hub.shutdown()
        logger.info("Pub/Sub service shutdown complete")


# Create FastAPI app
app = FastAPI(
    title="Pub/Sub Service",
    description="In-memory Pub/Sub service with WebSocket support",
    version="1.0.0",
    lifespan=lifespan
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include REST API routes
app.include_router(rest_router, prefix="/api/v1")

# Add WebSocket endpoint
@app.websocket("/ws")
async def websocket_route(websocket: WebSocket):
    """WebSocket endpoint with API key validation."""
    await websocket_endpoint(websocket)


# Root endpoint
@app.get("/")
async def root():
    """Root endpoint with service information."""
    return {
        "service": "Pub/Sub Service",
        "version": "1.0.0",
        "status": "running",
        "endpoints": {
            "rest": "/api/v1",
            "websocket": "/ws",
            "health": "/api/v1/health",
            "stats": "/api/v1/stats"
        }
    }


if __name__ == "__main__":
    import uvicorn
    
    uvicorn.run(
        "main:app",
        host=Config.HOST,
        port=Config.PORT,
        reload=False,
        log_level="info"
    )

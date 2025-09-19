"""Configuration management for the Pub/Sub service."""

import os
from typing import Optional
from dotenv import load_dotenv

# Load .env file if it exists
load_dotenv()


class Config:
    """Configuration class for environment variables and defaults."""
    
    # API Configuration
    X_API_KEY: str = os.getenv("X_API_KEY", "")
    if not X_API_KEY:
        raise ValueError("X_API_KEY environment variable is required")
    
    # Message Configuration
    MAX_PAYLOAD_BYTES: int = int(os.getenv("MAX_PAYLOAD_BYTES", "65536"))  # 64KB default
    
    # Ring Buffer Configuration
    RING_BUFFER_N: int = int(os.getenv("RING_BUFFER_N", "100"))
    
    # Subscriber Queue Configuration
    SUBSCRIBER_QUEUE_MAXSIZE: int = int(os.getenv("SUBSCRIBER_QUEUE_MAXSIZE", "100"))
    
    # Backpressure Configuration
    ENQUEUE_BLOCK_TIMEOUT_SEC: float = float(os.getenv("ENQUEUE_BLOCK_TIMEOUT_SEC", "2.0"))
    
    # WebSocket Configuration
    WS_PING_INTERVAL_SEC: int = int(os.getenv("WS_PING_INTERVAL_SEC", "30"))
    
    # Server Configuration
    HOST: str = os.getenv("HOST", "0.0.0.0")
    PORT: int = int(os.getenv("PORT", "8000"))
    
    @classmethod
    def validate(cls) -> None:
        """Validate configuration values."""
        if cls.MAX_PAYLOAD_BYTES <= 0:
            raise ValueError("MAX_PAYLOAD_BYTES must be positive")
        
        if cls.RING_BUFFER_N <= 0:
            raise ValueError("RING_BUFFER_N must be positive")
        
        if cls.SUBSCRIBER_QUEUE_MAXSIZE <= 0:
            raise ValueError("SUBSCRIBER_QUEUE_MAXSIZE must be positive")
        
        if cls.ENQUEUE_BLOCK_TIMEOUT_SEC <= 0:
            raise ValueError("ENQUEUE_BLOCK_TIMEOUT_SEC must be positive")
        
        if cls.WS_PING_INTERVAL_SEC <= 0:
            raise ValueError("WS_PING_INTERVAL_SEC must be positive")


# Validate configuration on import
Config.validate()

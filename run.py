#!/usr/bin/env python3
"""Startup script for the Pub/Sub service."""

import os
import sys
import uvicorn
from utils import Config, setup_logging

def main():
    """Main entry point."""
    # Set default environment variables if not set
    if "X_API_KEY" not in os.environ:
        os.environ["X_API_KEY"] = "default-api-key-change-me"
        print("Warning: X_API_KEY not set, using default value. Change this in production!")
    
    # Setup logging
    setup_logging()
    
    # Print configuration
    print("=== Pub/Sub Service Configuration ===")
    print(f"Host: {Config.HOST}")
    print(f"Port: {Config.PORT}")
    print(f"Max Payload: {Config.MAX_PAYLOAD_BYTES} bytes")
    print(f"Ring Buffer Size: {Config.RING_BUFFER_N}")
    print(f"Subscriber Queue Size: {Config.SUBSCRIBER_QUEUE_MAXSIZE}")
    print(f"Enqueue Timeout: {Config.ENQUEUE_BLOCK_TIMEOUT_SEC}s")
    print("=====================================\n")
    
    # Start the server
    uvicorn.run(
        "main:app",
        host=Config.HOST,
        port=Config.PORT,
        reload=False,
        log_level="info"
    )

if __name__ == "__main__":
    main()

"""Custom exceptions and error codes for the Pub/Sub service."""

from enum import Enum
from typing import Dict, Any


class ErrorCode(Enum):
    """Error codes for client responses."""
    BAD_REQUEST = "BAD_REQUEST"
    TOPIC_NOT_FOUND = "TOPIC_NOT_FOUND"
    SLOW_CONSUMER = "SLOW_CONSUMER"
    UNAUTHORIZED = "UNAUTHORIZED"
    INTERNAL = "INTERNAL"


class PubSubError(Exception):
    """Base exception for Pub/Sub service errors."""
    pass


class TopicNotFoundError(PubSubError):
    """Raised when a topic doesn't exist."""
    pass


class PayloadTooLargeError(PubSubError):
    """Raised when message payload exceeds size limit."""
    pass


class InvalidMessageError(PubSubError):
    """Raised when message format is invalid."""
    pass


class UnauthorizedError(PubSubError):
    """Raised when API key is invalid."""
    pass


class SlowConsumerError(PubSubError):
    """Raised when consumer is too slow."""
    pass


def create_error_response(error_code: ErrorCode, message: str, request_id: str = None) -> Dict[str, Any]:
    """Create a standardized error response."""
    response = {
        "type": "error",
        "error": {
            "code": error_code.value,
            "message": message
        },
        "ts": get_current_timestamp()
    }
    if request_id:
        response["request_id"] = request_id
    return response


def get_current_timestamp() -> str:
    """Get current timestamp in ISO8601 UTC format."""
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')

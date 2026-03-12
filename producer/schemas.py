from pydantic import BaseModel, Field, validator
from typing import Optional, Dict, Any
from datetime import datetime, timedelta
from enum import Enum

class EventType(str, Enum):
    USER_ACTION = "user_action"
    SYSTEM_EVENT = "system_event"
    TRANSACTION = "transaction"
    SENSOR_DATA = "sensor_data"

class Event(BaseModel):
    """
    Event schema with validation
    This ensures data quality at ingestion
    """
    event_id: str = Field(..., min_length=1, max_length=100)
    event_type: EventType
    timestamp: datetime
    user_id: Optional[str] = None
    value: float = Field(..., ge=0)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    
    @validator('timestamp')
    def timestamp_reasonable(cls, v):
        # Allow small clock skew (1 second in future)
        if v > datetime.now() + timedelta(seconds=1):
            raise ValueError('Timestamp cannot be in the future')
        return v
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class ProcessedEvent(BaseModel):
    """
    Processed event with computed features
    """
    event_id: str
    event_type: str
    timestamp: datetime
    user_id: Optional[str]
    value: float
    
    # Computed features
    hour_of_day: int
    day_of_week: int
    is_anomaly: bool = False
    anomaly_score: float = 0.0
    processing_latency_ms: float
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

"""Domain event schemas for Streamline.

Three order / supply-chain event types, each carrying its own idempotency key
(`event_id`). The producer assigns the key; the consumer treats it as the
dedupe key, so a redelivered event (at-least-once delivery) is a no-op the
second time it is applied.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator

EVENT_TYPES = ("order.created", "inventory.reserved", "shipment.updated")


class EventType(str, Enum):
    ORDER_CREATED = "order.created"
    INVENTORY_RESERVED = "inventory.reserved"
    SHIPMENT_UPDATED = "shipment.updated"


class OrderItem(BaseModel):
    sku: str = Field(min_length=1)
    qty: int = Field(gt=0)
    price: str  # decimal as string, exact money, no float rounding


class OrderCreatedPayload(BaseModel):
    order_id: str = Field(min_length=1)
    customer_id: str = Field(min_length=1)
    items: list[OrderItem] = Field(min_length=1)
    total: str
    currency: str = "USD"

    @field_validator("total")
    @classmethod
    def total_is_decimal(cls, v: str) -> str:
        from decimal import Decimal, InvalidOperation

        try:
            d = Decimal(v)
        except InvalidOperation as exc:
            raise ValueError("total must be a decimal string") from exc
        if d <= 0:
            raise ValueError("total must be positive")
        return v


class InventoryReservedPayload(BaseModel):
    order_id: str = Field(min_length=1)
    sku: str = Field(min_length=1)
    qty: int = Field(gt=0)
    warehouse: str = Field(min_length=1)


class ShipmentUpdatedPayload(BaseModel):
    order_id: str = Field(min_length=1)
    shipment_id: str = Field(min_length=1)
    status: str = Field(min_length=1)
    carrier: str | None = None
    tracking_no: str | None = None


PAYLOAD_MODELS = {
    EventType.ORDER_CREATED: OrderCreatedPayload,
    EventType.INVENTORY_RESERVED: InventoryReservedPayload,
    EventType.SHIPMENT_UPDATED: ShipmentUpdatedPayload,
}


class DomainEvent(BaseModel):
    """An event as it travels on the wire (Kafka record value, JSON)."""

    event_id: UUID = Field(default_factory=uuid4)
    event_type: EventType
    occurred_at: datetime = Field(default_factory=lambda: datetime.now().astimezone())
    payload: dict

    @property
    def order_id(self) -> str:
        return str(self.payload.get("order_id", ""))

    def validate_payload(self) -> BaseModel:
        """Parse the payload against the schema for this event type.

        Raises pydantic.ValidationError for malformed events — the consumer
        treats those as poison messages and routes them to the DLQ.
        """
        model = PAYLOAD_MODELS[self.event_type]
        return model.model_validate(self.payload)


def new_event(
    event_type: EventType | Literal["order.created", "inventory.reserved", "shipment.updated"],
    payload: dict,
    event_id: UUID | None = None,
) -> DomainEvent:
    event = DomainEvent(
        event_id=event_id or uuid4(),
        event_type=EventType(event_type),
        payload=payload,
    )
    event.validate_payload()
    return event

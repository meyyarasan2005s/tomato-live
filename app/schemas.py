"""Request bodies. These also generate the OpenAPI schemas."""
from typing import Literal

from pydantic import AliasChoices, BaseModel, Field


class Point(BaseModel):
    lat: float = Field(ge=-85, le=85)
    lng: float = Field(ge=-180, le=180)


class Register(BaseModel):
    email: str = Field(min_length=3, max_length=200, pattern=r"^[^@\s]+@[^@\s]+$")
    password: str = Field(min_length=8, max_length=200)
    role: Literal["customer", "restaurant", "rider"]
    name: str = Field(default="", max_length=100)
    location: Point | None = None
    capacity: int = Field(default=2, ge=1, le=10)


class Login(BaseModel):
    email: str
    password: str


class Item(BaseModel):
    name: str = Field(default="item", max_length=100)
    qty: int = Field(default=1, ge=1, le=50, validation_alias=AliasChoices("qty", "quantity"))
    price: float = Field(default=100, gt=0, le=100000)


class CreateOrder(BaseModel):
    restaurant_id: str = Field(validation_alias=AliasChoices("restaurant_id", "restaurantId"))
    items: list[Item] = Field(default_factory=lambda: [Item()], min_length=1, max_length=50)
    drop: Point | None = Field(
        default=None, validation_alias=AliasChoices("drop", "delivery_location", "dropoff", "location")
    )


class StatusChange(BaseModel):
    status: Literal["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


class Ask(BaseModel):
    question: str = Field(min_length=1, max_length=500)
    order_id: str | None = Field(default=None, max_length=64)


class Actors(BaseModel):
    riders: int = Field(default=1, ge=0, le=2000)
    restaurants: int = Field(default=1, ge=0, le=500)
    customers: int = Field(default=1, ge=0, le=2000)
    near: Point
    rider_capacity: int = Field(default=2, ge=1, le=10)


class WebhookData(BaseModel):
    order_id: str
    amount: float = Field(allow_inf_nan=False)


class Webhook(BaseModel):
    id: str = Field(min_length=1, max_length=200)
    type: str
    data: WebhookData

from dataclasses import dataclass

DAY = 86_400
FEATURE_VERSION = "1"


@dataclass(frozen=True, slots=True)
class Order:
    order_id: str
    customer_id: str
    event_time: int
    available_at: int
    amount_pence: int

    def __post_init__(self) -> None:
        if self.available_at < self.event_time:
            raise ValueError("An order cannot arrive before it occurred")
        if self.amount_pence < 0:
            raise ValueError(f"negative purchase amount for order {self.order_id}")
        if self.amount_pence > 2**63 - 1:
            raise ValueError(
                f"purchase amount exceeds signed 64-bit pence for order {self.order_id}"
            )

    @property
    def delay_seconds(self) -> int:
        return self.available_at - self.event_time


@dataclass(frozen=True, slots=True)
class Features:
    orders_7d: int = 0
    spend_30d_pence: int = 0
    seconds_since_last_order: int | None = None


@dataclass(frozen=True, slots=True)
class Snapshot:
    customer_id: str
    as_of: int
    features: Features

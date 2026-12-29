from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator

Agorot = Annotated[int, Field(strict=True, ge=0)]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Balance(Contract):
    currency: Literal["ILS"] = "ILS"
    posted_agorot: Agorot
    reserved_agorot: Agorot
    available_agorot: Agorot

    @model_validator(mode="after")
    def check_totals(self) -> "Balance":
        if self.available_agorot + self.reserved_agorot != self.posted_agorot:
            raise ValueError("Available and reserved amounts must sum to posted balance")
        return self


class ToolError(Contract):
    code: Literal["SERVICE_UNAVAILABLE", "UNAUTHENTICATED", "NOT_AUTHORIZED"] = "SERVICE_UNAVAILABLE"
    message_he: str = "לא ניתן לקבל את היתרה כרגע. אפשר לנסות שוב."
    retryable: bool = True


class BalanceResult(Contract):
    operation_id: UUID = Field(default_factory=uuid4)
    operation_type: Literal["GET_BALANCE"] = "GET_BALANCE"
    correlation_id: UUID = Field(default_factory=uuid4)
    row_version: int | None = None
    expires_at: None = None
    source: Literal["MOCK", "WALLET"] = "MOCK"
    status: Literal["SUCCESS", "ERROR"]
    next_action: Literal["NONE", "RETRY", "SIGN_IN", "STOP"]
    data: Balance | None = None
    error: ToolError | None = None

    @model_validator(mode="after")
    def check_outcome(self) -> "BalanceResult":
        if self.status == "SUCCESS":
            if self.data is None or self.error is not None or self.next_action != "NONE":
                raise ValueError("Inconsistent balance result")
        elif self.data is not None or self.error is None or self.next_action == "NONE":
            raise ValueError("Inconsistent balance result")
        return self


class Product(Contract):
    product_id: str
    name_he: str


class Catalog(Contract):
    source: Literal["MOCK"] = "MOCK"
    products: tuple[Product, ...]

from __future__ import annotations

from pydantic import BaseModel
from enum import Enum


class Signal(BaseModel):
    symbol: str
    method: str
    type: str
    strength: float
    timestamp: str

"""气瓶封签领域模型。"""
from __future__ import annotations

from dataclasses import dataclass, asdict
from decimal import Decimal, ROUND_HALF_UP


def round_weight(value) -> Decimal:
    """净重统一保留两位小数，半值向上。"""
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class Seal:
    seal_no: int
    steel_no: str
    net_weight: Decimal
    voided: bool
    version: int

    def to_dict(self) -> dict:
        d = asdict(self)
        d["net_weight"] = str(round_weight(self.net_weight))
        d["voided"] = bool(self.voided)
        return d

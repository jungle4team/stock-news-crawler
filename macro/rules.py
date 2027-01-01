"""Validate calendar keys independently of publication instants."""
from datetime import date, datetime
from decimal import Decimal
from typing import NamedTuple
from zoneinfo import ZoneInfo


class Indicator(NamedTuple):
    frequency: str
    unit: str
    timezone: str


INDICATORS = {
    "KR_BASE_RATE": Indicator("D", "%", "Asia/Seoul"),
    "US_POLICY_RATE": Indicator("D", "%", "America/New_York"),
    "USD_KRW": Indicator("D", "KRW/USD", "America/New_York"),
    "WTI_SPOT": Indicator("D", "USD/barrel", "America/Chicago"),
    "US_TREASURY_10Y": Indicator("D", "%", "America/New_York"),
    "US_CPI": Indicator("M", "1982-84=100", "America/New_York"),
    "US_UNEMPLOYMENT": Indicator("M", "%", "America/New_York"),
    "KR_CHIP_EXPORTS": Indicator("M", "USD million", "Asia/Seoul"),
}
POLICY = {"KR_BASE_RATE", "US_POLICY_RATE"}
BLS_CODES = {"US_CPI", "US_UNEMPLOYMENT"}


def validate_point(p):
    spec = INDICATORS.get(p.code)
    if not spec or (p.frequency, p.unit) != (spec.frequency, spec.unit):
        raise ValueError(f"{p.code}: unexpected frequency/unit {p.frequency} {p.unit}")
    # datetime subclasses date. Accepting it here lets the DB timezone move the key.
    if type(p.day) is not date or (p.frequency == "M" and p.day.day != 1):
        raise ValueError(f"{p.code}: invalid reference date")
    if p.report is not None and type(p.report) is not date:
        raise ValueError(f"{p.code}: invalid report date")
    if (p.code in POLICY) != (p.effective is not None) or (
            p.effective is not None and (type(p.effective) is not date or p.effective > p.day)):
        raise ValueError(f"{p.code}: invalid effective date")
    if p.value is None and p.code not in BLS_CODES:
        raise ValueError(f"{p.code}: unexpected missing value")
    for value in (p.value, p.upper):
        if value is not None and (not isinstance(value, Decimal) or not value.is_finite()):
            raise ValueError(f"{p.code}: expected a finite decimal")
    if (p.code == "US_POLICY_RATE") != (p.upper is not None) or (
            p.upper is not None and p.upper < p.value):
        raise ValueError(f"{p.code}: invalid upper bound")


def validate_release(code, key, stamp, *, local_offset=False):
    """CSV evidence must use local offsets. DB reads may use another zone."""
    if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
        raise ValueError(f"{code}: missing release timezone")
    local = stamp.astimezone(ZoneInfo(INDICATORS[code].timezone))
    if local_offset and local.utcoffset() != stamp.utcoffset():
        raise ValueError(f"Invalid local UTC offset for {code} {key}")
    if code in POLICY:
        if not 0 <= (key - local.date()).days <= 1:
            raise ValueError(f"Check effective date for {code} {key}")
    elif INDICATORS[code].frequency != "M" or key.day != 1 or local.date().replace(day=1) <= key:
        raise ValueError(f"Check reference month for {code} {key}")

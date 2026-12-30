"""Publication evidence must come from the source, before datetime normalization."""

import re


def precision(raw):
    """Distinguish a reported :00 second from a missing seconds field."""
    clock = re.search(r"(?<![+\d-])\d{1,2}:\d{2}(:\d{2})?", raw)
    if clock:
        return "SECOND" if clock[1] else "MINUTE"
    if re.fullmatch(r"\d{4}[-.]\d{2}[-.]\d{2}", raw.strip()):
        return "DAY"
    return None


def listing(title, stamp, url, times, source, resolution):
    """Keep the shared (title, stamp, url) interface for non-queue callers."""
    if times is not None:
        times[url, stamp] = (source, resolution)
    return title, stamp, url

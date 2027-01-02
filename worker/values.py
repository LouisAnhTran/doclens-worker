"""Checks that each extracted value has the type its field asks for."""

import math
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Field:
    name: str
    type: str
    description: str = ""


def check_value(value, field_type: str):
    """Returns the cleaned value, or None when the document does not contain it."""
    if value is None:
        return None
    match field_type:
        case "text" if isinstance(value, str):
            return value.strip() or None
        case "number" if isinstance(value, int | float) and not isinstance(value, bool):
            if math.isfinite(value):
                return value
        case "boolean" if isinstance(value, bool):
            return value
        case "date" if isinstance(value, str):
            return date.fromisoformat(value.strip()).isoformat()
    raise ValueError(f"expected {field_type}, got {type(value).__name__}")

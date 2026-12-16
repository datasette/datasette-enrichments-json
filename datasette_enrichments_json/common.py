import json
import math
import re

from datasette.utils import escape_sqlite as quote

__all__ = (
    "MISSING",
    "parse_json",
    "parse_pointer",
    "preview_config",
    "quote",
    "resolve",
)

MISSING = object()


def _finite_number(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("Number outside the supported range")
    return value


def parse_json(value):
    """Handle JSON text and values already decoded by Datasette."""
    if (
        isinstance(value, dict)
        and value.get("$base64") is True
        and set(value) == {"$base64", "encoded"}
    ):
        raise ValueError("Expected JSON text, found a binary value")
    if isinstance(value, (dict, list, int, float, bool)):
        return value
    if value is None or isinstance(value, (bytes, bytearray)):
        raise ValueError("Expected JSON text")
    try:
        return json.loads(
            value, parse_constant=_finite_number, parse_float=_finite_number
        )
    except RecursionError as ex:
        raise ValueError("JSON nested too deeply") from ex


def parse_pointer(pointer):
    """Parse an RFC 6901 JSON Pointer. An empty pointer selects the entire document."""
    if pointer == "":
        return ()
    if not pointer.startswith("/") or re.search(r"~(?![01])", pointer):
        raise ValueError(
            "Use a JSON Pointer like /items or /products/0/tags. Escape ~ as ~0 and / as ~1."
        )
    return tuple(
        part.replace("~1", "/").replace("~0", "~") for part in pointer[1:].split("/")
    )


def resolve(value, pointer):
    """Distinguish missing members from explicit JSON null."""
    for part in parse_pointer(pointer):
        if isinstance(value, dict):
            value = value.get(part, MISSING)
        elif (
            isinstance(value, list)
            and re.fullmatch("0|[1-9][0-9]*", part)
            and len(part) <= len(str(len(value)))
        ):
            index = int(part)
            value = value[index] if index < len(value) else MISSING
        else:
            return MISSING
    return value


async def preview_config(enrichment, db, table, config):
    """Apply the same field, key and destination checks as job submission."""
    form_class = await enrichment.get_config_form(db, table)
    form = form_class(data=config)
    if not form.validate():
        field = next(field for field in form if field.errors)
        raise ValueError(f"{field.label.text}: {field.errors[0]}")
    return form.data

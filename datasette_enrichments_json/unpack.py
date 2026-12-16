"""Discover object members from the current selection and extract them into columns."""

import json

from datasette.utils import decode_write_json_cell, table_column_details
from datasette_enrichments import Enrichment
from datasette_enrichments.utils import pks_for_rows
from wtforms import BooleanField, Form, SelectField, TextAreaField
from wtforms.validators import ValidationError

from .common import (
    MISSING,
    parse_json,
    parse_pointer,
    preview_config,
    quote,
    resolve,
)

TYPES = ("TEXT", "INTEGER", "REAL")
MAX_PATHS = 100


def _members(obj, path="", depth=0):
    for key, value in obj.items():
        pointer = path + "/" + key.replace("~", "~0").replace("/", "~1")
        yield pointer, value
        if isinstance(value, dict) and depth < 7:
            yield from _members(value, pointer, depth + 1)


def _type(value):
    if value is None:
        return None
    if isinstance(value, int) and -(2**63) <= value < 2**63:
        return "INTEGER"
    if isinstance(value, float):
        return "REAL"
    return "TEXT"


def _value(value, kind):
    if value is MISSING or value is None:
        return None
    if kind == "TEXT":
        if isinstance(value, str):
            value.encode("utf-8")
            return value
        encoded = json.dumps(
            value, separators=(",", ":"), allow_nan=False, ensure_ascii=False
        )
        encoded.encode("utf-8")
        return encoded
    if kind == "INTEGER" and _type(value) == "INTEGER":
        return int(value)
    if kind == "REAL" and isinstance(value, (float, int)):
        number = float(value)
        if number == value:
            return number
    raise ValueError(f"Expected a value that fits in {kind}")


def _unpack(row, pks, source, paths):
    keys = [decode_write_json_cell(row[pk]) for pk in pks]
    if None in keys:
        raise ValueError("A primary key cannot be null.")
    raw = row[source]
    data = parse_json(raw) if raw is not None else None
    if data is not None and not isinstance(data, dict):
        raise ValueError("Expected a JSON object.")
    values = []
    for path, (name, kind) in paths.items():
        try:
            values.append(_value(resolve(data, path), kind))
        except (ValueError, OverflowError, RecursionError) as ex:
            raise ValueError(f"{path} → {name}: {ex}") from ex
    return keys, values


def discover(rows, column):
    """Only send bounded summaries to the form, never entire rows."""
    fields = {}
    objects = invalid = 0
    limited = False
    for row in rows:
        raw = row.get(column)
        if raw is None:
            continue
        try:
            obj = parse_json(raw)
        except ValueError:
            invalid += 1
            continue
        if not isinstance(obj, dict):
            if obj is not None:
                invalid += 1
            continue
        objects += 1
        for index, (path, value) in enumerate(_members(obj)):
            if index >= MAX_PATHS:
                limited = True
                break
            if path not in fields and len(fields) == MAX_PATHS:
                limited = True
                continue
            if len(path) > 512 or "\0" in path or not path.isprintable():
                limited = True
                continue
            field = fields.setdefault(
                path, {"count": 0, "types": set(), "example": None}
            )
            field["count"] += 1
            if value is not None:
                field["types"].add(_type(value))
                if field["example"] is None:
                    try:
                        example = _value(value, "TEXT")
                    except (ValueError, RecursionError):
                        continue
                    field["example"] = (
                        example if len(example) <= 56 else example[:55] + "…"
                    )
    options = []
    for path, field in fields.items():
        types = field.pop("types")
        if not types or "TEXT" in types:
            kind = "TEXT"
        else:
            kind = "REAL" if "REAL" in types else "INTEGER"
        name = "_".join(parse_pointer(path)) or "value"
        options.append(dict(path=path, name=name, type=kind, **field))
    return {
        "options": options,
        "objects": objects,
        "invalid": invalid,
        "limited": limited,
    }


def _selected(text):
    # Accept older mappings that marked unchecked paths with null.
    mapping = json.loads(text)
    if not isinstance(mapping, dict):
        raise TypeError("Enter a JSON object.")
    return {path: spec for path, spec in mapping.items() if spec is not None}


def _validate(paths, columns, protected, overwrite):
    if not isinstance(paths, dict) or not 1 <= len(paths) <= MAX_PATHS:
        raise ValueError(f"Select between 1 and {MAX_PATHS} paths.")
    protected = {name.lower() for name in protected} | {"rowid", "oid", "_rowid_"}
    existing = {name.lower() for name in columns}
    seen = set()
    for pointer, spec in paths.items():
        parse_pointer(pointer)
        if not isinstance(spec, list) or len(spec) != 2 or spec[1] not in TYPES:
            raise ValueError(
                'Each path needs a column name and type, e.g. ["price", "REAL"].'
            )
        name = spec[0]
        if not isinstance(name, str) or not name.strip() or "\0" in name:
            raise ValueError("Provide a column name for every selected path.")
        name.encode("utf-8")
        key = name.lower()
        if key in protected:
            raise ValueError(
                f"Cannot replace the source, key or generated column {name!r}."
            )
        if key in seen:
            raise ValueError(f"Choose distinct output names. {name!r} appears twice.")
        if key in existing and not overwrite:
            raise ValueError(
                f"Column {name!r} already exists. Rename it or enable overwriting."
            )
        seen.add(key)


def _protected(details, pks):
    return [
        *pks,
        *(
            col.name
            for col in details
            if getattr(col, "generated", None) or getattr(col, "hidden", False)
        ),
    ]


class UnpackJSON(Enrichment):
    slug = "json-unpack"
    name = "Unpack JSON"
    description = "Choose fields from a JSON object to turn into columns on this table."

    agent_docs = (
        'Pass source_column and paths, e.g. {"/shipping/city":["city","TEXT"],'
        '"/items/0/qty":["qty","INTEGER"]}. Each JSON Pointer maps to an output '
        "column and TEXT, INTEGER or REAL. Objects and arrays can be kept as JSON text. "
        "Missing values become NULL. Choose new columns unless asked to overwrite."
    )

    @staticmethod
    def suggestions(rows, columns):
        rows = rows[:100]
        return {
            "sample": len(rows),
            "columns": {col: discover(rows, col) for col in columns},
        }

    async def get_config_form(self, db, table):
        details = await db.table_column_details(table)
        columns = [col.name for col in details]
        pks = await db.primary_keys(table)
        protected = _protected(details, pks)

        class ConfigForm(Form):
            source_column = SelectField("JSON column", choices=columns)
            paths = TextAreaField(
                "Fields to extract",
                description='Map JSON Pointers to column names and types, e.g. {"/user/name":["user_name","TEXT"]}.',
            )
            overwrite = BooleanField(
                "Overwrite existing columns",
                description="Missing paths and JSON nulls set the selected columns to NULL.",
            )

            def validate_source_column(form, field):
                if not pks and any(col.lower() == "rowid" for col in columns):
                    raise ValidationError(
                        "This table hides its rowid. Add a primary key first."
                    )

            def validate_paths(form, field):
                if not field.data:
                    raise ValidationError("Select at least one path.")
                try:
                    mapping = _selected(field.data)
                    _validate(
                        mapping,
                        columns,
                        [*protected, form.source_column.data or ""],
                        form.overwrite.data,
                    )
                except (ValueError, TypeError, RecursionError) as ex:
                    raise ValidationError(str(ex)) from ex

        return ConfigForm

    async def preview_batch(self, db, table, rows, pks, config):
        from datasette_enrichments import Preview

        if not config.get("source_column") or (config.get("paths") or "").strip() in (
            "",
            "{}",
        ):
            return None
        config = await preview_config(self, db, table, config)
        paths = _selected(config["paths"])
        output, errors = [], {}
        for index, row in enumerate(rows, 1):
            try:
                keys, values = _unpack(row, pks, config["source_column"], paths)
                output.append(keys + values)
            except ValueError as ex:
                errors[index] = str(ex)
        return Preview(
            columns=[*pks, *(name for name, kind in paths.values())],
            rows=output,
            errors=errors,
        )

    async def initialize(self, db, table, config):
        paths = config["paths"] = _selected(config["paths"])
        pks = await db.primary_keys(table)

        def add_columns(conn):
            details = table_column_details(conn, table)
            existing = {col.name.lower() for col in details}
            _validate(
                paths,
                existing,
                [*_protected(details, pks), config["source_column"]],
                config.get("overwrite"),
            )
            for name, kind in paths.values():
                if name.lower() not in existing:
                    conn.execute(
                        f"alter table {quote(table)} add column {quote(name)} {kind}"
                    )

        await db.execute_write_fn(add_columns)

    async def enrich_batch(self, db, table, rows, pks, config, job_id):
        activity = getattr(self, "activity", None)
        paths = config["paths"]
        sets = ", ".join(f"{quote(name)} = ?" for name, kind in paths.values())
        where = " and ".join(f"{quote(pk)} = ?" for pk in pks)
        updates = []
        outcomes = []
        for row in rows:
            try:
                keys, values = _unpack(row, pks, config["source_column"], paths)
                updates.append(values + keys)
                if activity:
                    outcomes.append((row, values.count(None)))
            except ValueError as ex:
                await self.log_error(db, job_id, pks_for_rows([row], pks), str(ex))
        if updates:
            await db.execute_write_many(
                f"update {quote(table)} set {sets} where {where}", updates
            )
        if activity:
            summary = (
                f"Unpacked {len(paths)} {'field' if len(paths) == 1 else 'fields'}"
            )
            for row, nulls in outcomes:
                activity(row, f"{summary} · {nulls} NULL" if nulls else summary)
        return len(updates)

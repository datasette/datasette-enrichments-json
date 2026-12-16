import json

from datasette.utils import decode_write_json_cell
from datasette_enrichments import Enrichment
from wtforms import Form, SelectField, StringField
from wtforms.validators import DataRequired, ValidationError

from .common import (
    MISSING,
    parse_json,
    parse_pointer,
    preview_config,
    quote,
    resolve,
)


def _schema(table, pks, config):
    parent_columns = [quote("parent_" + pk) for pk in pks or ["rowid"]]
    parents = ", ".join(parent_columns)
    # Bind the table to a specific source, even when different arrays have
    # identical schemas. The constraint name survives SQLite dumps and restores.
    source = json.dumps([table, config["source_column"], config["pointer"]])
    constraint = quote("json-array:" + source)
    definitions = [f"{column} NOT NULL" for column in parent_columns]
    definitions.extend(
        [
            "position INTEGER NOT NULL",
            "type TEXT NOT NULL",
            "value",
            f"CONSTRAINT {constraint} PRIMARY KEY ({parents}, position)",
        ]
    )
    if pks:  # SQLite does not allow foreign keys to an implicit rowid.
        keys = ", ".join(map(quote, pks))
        definitions.append(
            f"FOREIGN KEY ({parents}) REFERENCES {quote(table)} ({keys})"
            " ON DELETE CASCADE ON UPDATE CASCADE"
        )
    return f"CREATE TABLE {quote(config['output_table'])} ({', '.join(definitions)})"


def _item(value):
    if value is None:
        return "null", None
    if isinstance(value, bool):
        return "boolean", int(value)
    if isinstance(value, int):
        return "integer", value if -(2**63) <= value < 2**63 else str(value)
    if isinstance(value, float):
        return "real", value
    if isinstance(value, str):
        value.encode("utf-8")  # Catch unpaired surrogates before the batch write.
        return "string", value
    kind = "array" if isinstance(value, list) else "object"
    return kind, json.dumps(value, separators=(",", ":"), allow_nan=False)


def _array(row, pks, config):
    key = tuple(decode_write_json_cell(row[pk]) for pk in pks)
    if None in key:
        raise ValueError("A parent key cannot be null.")
    raw = row[config["source_column"]]
    items = resolve(parse_json(raw), config["pointer"]) if raw is not None else None
    if items is MISSING or items is None:
        items = []
    if not isinstance(items, list):
        raise TypeError("Expected a JSON array.")
    return key, items


async def _default_column(db, table, columns, pks):
    # Prefer an array, then an object for a nested pointer. Read only prefixes
    # of a few rows so the form stays cheap even for tables with large blobs.
    candidates = [column for column in columns if column not in pks] or columns
    prefixes = ", ".join(f"substr({quote(column)}, 1, 64)" for column in candidates)
    rows = await db.execute(f"select {prefixes} from {quote(table)} limit 10")
    fallback = candidates[0]
    for row in rows:
        for column, value in zip(candidates, row):
            if isinstance(value, str):
                if value.lstrip().startswith("["):
                    return column
                if value.lstrip().startswith("{"):
                    fallback = column
    return fallback


class ExplodeArrays(Enrichment):
    slug = "json-array"
    name = "Explode JSON arrays"
    description = "Create a related table with one row per array item, in order."

    agent_docs = (
        "Set source_column and output_table. Leave pointer empty for a top-level array, "
        "or use a JSON Pointer like /items. The child table stores the parent key, "
        "zero-based position, JSON type and value. Reruns refresh the selected parents."
    )

    async def get_config_form(self, db, table):
        columns = await db.table_columns(table)
        pks = await db.primary_keys(table)
        default_column = await _default_column(db, table, columns, pks)
        existing = {
            name.lower(): sql
            for name, sql in await db.execute(
                "select name, sql from sqlite_master where type in ('table', 'view', 'index')"
            )
        }

        class ConfigForm(Form):
            source_column = SelectField(
                "JSON column", choices=columns, default=default_column
            )
            pointer = StringField(
                "JSON Pointer",
                default="",
                description="Leave blank for a top-level array or enter a path such as /author/tags.",
            )
            output_table = StringField(
                "Output table",
                default=f"{table}_items",
                validators=[DataRequired()],
                description="Run again with the same settings to replace items for the selected rows.",
            )

            def validate_source_column(form, field):
                if not pks and any(col.lower() == "rowid" for col in columns):
                    raise ValidationError(
                        "This table hides its rowid. Add a primary key first."
                    )

            def validate_pointer(form, field):
                try:
                    parse_pointer(field.data)
                except ValueError as ex:
                    raise ValidationError(str(ex)) from ex

            def validate_output_table(form, field):
                name = field.data.lower()
                if "\x00" in name or name.startswith("sqlite_"):
                    raise ValidationError("Choose a valid SQLite table name.")
                if name in existing and existing[name] != _schema(
                    table, pks, form.data
                ):
                    raise ValidationError(
                        "That name is already in use. Choose a new table or one created for this array."
                    )

        return ConfigForm

    async def preview_batch(self, db, table, rows, pks, config):
        from datasette_enrichments import Preview

        if not config.get("source_column"):
            return None
        config = await preview_config(self, db, table, config)
        output, errors = [], {}
        total = empty = 0
        for index, row in enumerate(rows, 1):
            try:
                key, items = _array(row, pks, config)
                # Keep one extra row so Datasette can flag truncation without
                # materializing every child of a large array.
                shown = [
                    [*key, position, *_item(item)]
                    for position, item in enumerate(items[: 11 - len(output)])
                ]
            except (ValueError, TypeError, RecursionError) as ex:
                errors[index] = str(ex)
                continue
            output.extend(shown)
            total += len(items)
            if not items:
                empty += 1

        summary = (
            f"{total:,} {'row' if total == 1 else 'rows'} in {config['output_table']} "
            f"from {len(rows)} {'row' if len(rows) == 1 else 'rows'} in {table}"
        )
        if empty:
            summary += f" · {empty} empty or missing"
        if errors:
            summary += f" · {len(errors)} skipped"
        return Preview(
            columns=[*("parent_" + pk for pk in pks), "position", "type", "value"],
            rows=output,
            summary=summary,
            errors=errors,
        )

    async def initialize(self, db, table, config):
        schema = _schema(table, await db.primary_keys(table), config)
        await db.execute_write(
            schema.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)
        )

    async def enrich_batch(self, db, table, rows, pks, config, job_id):
        activity = getattr(self, "activity", None)
        updates = []
        for row in rows:
            try:
                key, items = _array(row, pks, config)
                updates.append((row, key, [_item(item) for item in items]))
            except (ValueError, TypeError, RecursionError) as ex:
                key = tuple(row[pk] for pk in pks)
                await self.log_error(
                    db, job_id, [key[0] if len(key) == 1 else key], str(ex)
                )

        schema = _schema(table, await db.primary_keys(table), config)
        output = quote(config["output_table"])
        where = " AND ".join(f"{quote('parent_' + pk)} = ?" for pk in pks)
        placeholders = ", ".join(["?"] * (len(pks) + 3))

        def write(conn):
            # Check again in case the destination changed since the job started.
            if not conn.execute(
                "select 1 from sqlite_master where type = 'table' and sql = ?",
                (schema,),
            ).fetchone():
                raise self.Cancel("The output table has changed.")
            for _, key, items in updates:
                conn.execute(f"DELETE FROM {output} WHERE {where}", key)
                conn.executemany(
                    f"INSERT INTO {output} VALUES ({placeholders})",
                    (key + (i, kind, value) for i, (kind, value) in enumerate(items)),
                )

        await db.execute_write_fn(write)
        if activity:
            for row, _, items in updates:
                count = len(items)
                unit = "row" if count == 1 else "rows"
                activity(row, f"Wrote {count:,} {unit} to {config['output_table']}")
        return len(updates)

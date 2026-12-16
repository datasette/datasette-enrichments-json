import json

import pytest
from datasette_enrichments.utils import wait_for_job

from datasette_enrichments_json.arrays import ExplodeArrays

pytestmark = pytest.mark.asyncio


async def explode(ds, table="events", query="", **config):
    response = await ds.client.post(
        f"/-/enrich/data/{table}/json-array{query}",
        actor={"id": "root"},
        data={"source_column": "tags", "output_table": "items", **config},
    )
    assert response.status_code == 302, response.text
    job_id = int(response.headers["location"].split("_enrichment_job=")[1])
    await wait_for_job(ds, job_id, "data", timeout=5)
    return job_id


async def test_array_form_defaults(ds):
    db = ds.get_database("data")
    form = await ExplodeArrays().get_config_form(db, "events")
    assert form().data == {
        "source_column": "tags",
        "pointer": "",
        "output_table": "events_items",
    }
    await db.execute_write("update events set tags = null")
    form = await ExplodeArrays().get_config_form(db, "events")
    assert form().source_column.data == "payload"


async def test_order_and_filtered_reruns(ds):
    db = ds.get_database("data")
    await explode(ds)
    assert [
        tuple(row) for row in await db.execute("select * from items order by 1,2")
    ] == [
        (1, 0, "string", "red"),
        (1, 1, "string", "green"),
        (2, 0, "string", "blue"),
    ]
    fk = (await db.execute("pragma foreign_key_list(items)")).first()
    assert (fk["table"], fk["from"], fk["to"]) == ("events", "parent_id", "id")

    await db.execute_write("""update events set tags = '["changed"]'""")
    await explode(ds, query="?id=1")
    assert [
        tuple(row) for row in await db.execute("select * from items order by 1,2")
    ] == [
        (1, 0, "string", "changed"),
        (2, 0, "string", "blue"),
    ]
    await db.execute_write("update events set tags = null where id = 2")
    await explode(ds, query="?id=2")
    assert (await db.execute("select count(*) from items")).first()[0] == 1


async def test_nested_values(ds):
    db = ds.get_database("data")
    values = [None, True, 1, 2.5, "003", ["a", "b"], {"x": 1}, 2**64]
    await db.execute_write("update events set tags = null")
    await db.execute_write(
        "update events set tags = ? where id = 1",
        [json.dumps({"a/b": [{"items": values}]})],
    )
    await db.execute_write("update events set tags = '{}' where id = 2")
    job_id = await explode(ds, pointer="/a~1b/0/items", output_table='my "items"')
    result = await db.execute(
        'select type, value from "my ""items""" order by position'
    )
    assert [tuple(row) for row in result] == [
        ("null", None),
        ("boolean", 1),
        ("integer", 1),
        ("real", 2.5),
        ("string", "003"),
        ("array", '["a","b"]'),
        ("object", '{"x":1}'),
        ("integer", str(2**64)),
    ]
    assert (
        await db.execute(
            "select error_count from _enrichment_jobs where id = ?", [job_id]
        )
    ).first()[0] == 0


async def test_row_errors_preserve_previous_items(ds):
    db = ds.get_database("data")
    await explode(ds)
    await db.execute_write("""update events set tags = case id
           when 1 then 'invalid' when 2 then '{}' else '["ok"]' end""")
    job_id = await explode(ds)
    errors = await db.execute(
        "select row_pks from _enrichment_errors where job_id = ? order by row_pks",
        [job_id],
    )
    assert [json.loads(row[0]) for row in errors] == [[1], [2]]
    assert [
        row[0]
        for row in await db.execute(
            "select value from items order by parent_id, position"
        )
    ] == ["red", "green", "blue", "ok"]


async def test_protect_existing_tables_and_validate_pointer(ds):
    db = ds.get_database("data")
    await explode(ds)
    for config in (
        {"output_table": "EVENTS"},
        {"output_table": "items", "source_column": "payload"},
        {"output_table": "items", "pointer": "/other"},
        {"output_table": "other", "pointer": "tags"},
    ):
        response = await ds.client.post(
            "/-/enrich/data/events/json-array",
            actor={"id": "root"},
            data={"source_column": "tags", **config},
        )
        assert response.status_code == 200
    assert (await db.execute("select count(*) from _enrichment_jobs")).first()[0] == 1
    assert (await db.execute("select count(*) from items")).first()[0] == 3


async def test_compound_keys_and_implicit_rowid(ds):
    db = ds.get_database("data")
    await db.execute_write(
        """create table versions(code text, revision integer, tags text,
            primary key (revision, code))"""
    )
    await db.execute_write(
        """insert into versions values ('foo', 1, '[2]'), ('foo', 2, '[3]')"""
    )
    await explode(ds, table="versions")
    result = await db.execute(
        "select parent_revision, parent_code, value from items order by parent_revision"
    )
    assert [tuple(row) for row in result] == [(1, "foo", 2), (2, "foo", 3)]

    await db.execute_write("create table unkeyed(tags text)")
    await db.execute_write("""insert into unkeyed(rowid, tags) values (99, '["ok"]')""")
    await explode(ds, table="unkeyed", output_table="implicit")
    result = await db.execute("select parent_rowid, value from implicit")
    assert [tuple(row) for row in result] == [(99, "ok")]
    assert not (await db.execute("pragma foreign_key_list(implicit)")).rows

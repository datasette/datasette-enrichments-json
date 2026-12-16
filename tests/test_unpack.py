import json

import pytest
from datasette_enrichments.utils import wait_for_job

from datasette_enrichments_json.unpack import UnpackJSON


async def unpack(
    ds, paths, *, table="events", query="", source="payload", overwrite=False
):
    data = {"source_column": source, "paths": json.dumps(paths)}
    if overwrite:
        data["overwrite"] = "y"
    response = await ds.client.post(
        f"/-/enrich/data/{table}/json-unpack{query}",
        actor={"id": "root"},
        data=data,
    )
    assert response.status_code == 302, response.text
    job_id = int(response.headers["location"].split("_enrichment_job=")[1])
    await wait_for_job(ds, job_id, "data", timeout=5)
    return job_id


def test_suggestions():
    rows = [
        {"payload": '{"a/b":{"~key":1},"paid":true,"code":"003"}'},
        {"payload": '{"a/b":{"~key":2.5},"paid":null,"code":5}'},
        {"payload": "invalid"},
        {"payload": None},
    ]
    preview = UnpackJSON.suggestions(rows, ["payload"])["columns"]["payload"]
    assert (preview["objects"], preview["invalid"]) == (2, 1)
    options = {opt["path"]: opt for opt in preview["options"]}
    assert options["/a~1b/~0key"]["type"] == "REAL"
    assert options["/a~1b/~0key"]["name"] == "a/b_~key"
    assert options["/paid"]["type"] == "INTEGER"
    assert options["/paid"]["count"] == 2
    assert options["/code"]["type"] == "TEXT"
    assert options["/code"]["example"] == "003"


def test_preview_bounds():
    obj = {str(i): "x" * 1000 for i in range(101)}
    rows = [{"payload": obj}] + [{"payload": None}] * 99 + [{"payload": "invalid"}]
    preview = UnpackJSON.suggestions(rows, ["payload"])
    assert preview["sample"] == 100
    column = preview["columns"]["payload"]
    assert column["invalid"] == 0
    assert column["limited"]
    assert len(column["options"]) == 100
    assert len(column["options"][0]["example"]) == 56


async def test_filtered_unpack_and_overwrite(ds):
    db = ds.get_database("data")
    paths = {
        "/user/name": ["name", "TEXT"],
        "/amount": ["amount", "REAL"],
        "/paid": ["paid", "INTEGER"],
    }
    await unpack(ds, paths, query="?id=2")
    columns = await db.execute("pragma table_info(events)")
    assert [(r["name"], r["type"]) for r in columns.rows[-3:]] == list(
        map(tuple, paths.values())
    )
    sql = "select id, name, amount, paid from events order by id"
    assert [tuple(row) for row in await db.execute(sql)] == [
        (1, None, None, None),
        (2, "Grace", 2.5, 0),
        (3, None, None, None),
    ]
    await db.execute_write("update events set name='old', amount=0, paid=1 where id=3")
    await unpack(ds, paths, query="?id__not=2", overwrite=True)
    assert [tuple(row) for row in await db.execute(sql)] == [
        (1, "Ada", 1.0, 1),
        (2, "Grace", 2.5, 0),
        (3, None, None, None),
    ]


async def test_escaped_pointers_quoted_identifiers_and_rowid(ds):
    db = ds.get_database("data")
    await db.execute_write('create table unkeyed("raw ""data""" text)')
    obj = {"a/b": {"~key": ["003", 2]}, "huge": 2**64}
    await db.execute_write(
        'insert into unkeyed(rowid, "raw ""data""") values (42, ?), (91, null)',
        [json.dumps(obj)],
    )
    await unpack(
        ds,
        {
            "/a~1b/~0key/0": ['quoted "value"', "TEXT"],
            "/a~1b/~0key/1": ["order", "INTEGER"],
            "/a~1b/~0key": ["items", "TEXT"],
            "/a~1b": ["obj", "TEXT"],
            "/huge": ["big", "TEXT"],
        },
        source='raw "data"',
        table="unkeyed",
    )
    result = await db.execute(
        'select rowid, "quoted ""value""", "order", items, obj, big from unkeyed order by rowid'
    )
    assert [tuple(row) for row in result] == [
        (42, "003", 2, '["003",2]', '{"~key":["003",2]}', str(2**64)),
        (91, None, None, None, None, None),
    ]


async def test_error_rows_are_unchanged(ds):
    db = ds.get_database("data")
    await db.execute_write("""update events set payload = case id
           when 1 then 'invalid'
           when 2 then '{"tag":"should not be saved","score":2.5}'
           else '{"tag":"ok","score":3}' end""")
    job_id = await unpack(
        ds, {"/tag": ["tags", "TEXT"], "/score": ["score", "INTEGER"]}, overwrite=True
    )
    errors = await db.execute(
        "select row_pks, error from _enrichment_errors where job_id = ? order by row_pks",
        [job_id],
    )
    assert [json.loads(row[0]) for row in errors] == [[1], [2]]
    assert "/score" in errors.rows[1]["error"]
    result = await db.execute("select tags, score from events order by id")
    assert [tuple(row) for row in result] == [
        ('["red","green"]', None),
        ('["blue"]', None),
        ("ok", 3),
    ]


@pytest.mark.parametrize(
    "paths,overwrite",
    [
        ({"/amount": ["tags", "TEXT"]}, False),
        ({"/amount": ["PAYLOAD", "TEXT"]}, True),
        ({"/amount": ["Id", "INTEGER"]}, True),
        ({"/amount": ["_ROWID_", "INTEGER"]}, True),
        ({"/a": ["col", "TEXT"], "/b": ["COL", "TEXT"]}, True),
        ({"/bad~2": ["col", "TEXT"]}, False),
        ({"/amount": ["col", "NUMERIC"]}, False),
        ({"/amount": [" ", "REAL"]}, False),
        ({}, False),
    ],
)
async def test_invalid_mapping_does_not_start_job(ds, paths, overwrite):
    db = ds.get_database("data")
    data = {"source_column": "payload", "paths": json.dumps(paths)}
    if overwrite:
        data["overwrite"] = "y"
    response = await ds.client.post(
        "/-/enrich/data/events/json-unpack", actor={"id": "root"}, data=data
    )
    assert response.status_code == 200
    assert await db.table_columns("events") == ["id", "payload", "tags"]
    if await db.table_exists("_enrichment_jobs"):
        assert not (await db.execute("select * from _enrichment_jobs")).rows


async def test_compound_key_and_bad_values(ds):
    db = ds.get_database("data")
    await db.execute_write("""create table revisions (
            slug text, version integer, payload text, primary key (slug, version)
        ) without rowid""")
    await db.execute_write_many(
        "insert into revisions values (?, ?, ?)",
        [
            ("a", 1, '{"n":1}'),
            ("a", 2, '{"n":2}'),
            ("b", 1, '{"n":3}'),
            ("b", 2, "[]"),
            ("c", 1, '{"n":1e600}'),
            ("c", 2, '{"n":9007199254740993}'),
        ],
    )
    job_id = await unpack(ds, {"/n": ["n", "REAL"]}, table="revisions")
    result = await db.execute("select n from revisions order by slug, version")
    assert [row[0] for row in result] == [1.0, 2.0, 3.0, None, None, None]
    errors = await db.execute(
        "select row_pks from _enrichment_errors where job_id = ? order by row_pks",
        [job_id],
    )
    assert [json.loads(row[0]) for row in errors] == [
        [["b", 2]],
        [["c", 1]],
        [["c", 2]],
    ]


async def test_schema_is_checked_again_before_changes(ds):
    db = ds.get_database("data")
    enrichment = UnpackJSON()
    form_class = await enrichment.get_config_form(db, "events")
    form = form_class(
        source_column="payload",
        paths=json.dumps({"/paid": ["paid", "INTEGER"], "/amount": ["amount", "REAL"]}),
    )
    assert form.validate()
    await db.execute_write("alter table events add column amount text")
    with pytest.raises(ValueError, match="already exists"):
        await enrichment.initialize(db, "events", form.data)
    assert await db.table_columns("events") == ["id", "payload", "tags", "amount"]


async def test_raw_mapping_with_unchecked_paths(ds):
    db = ds.get_database("data")
    job = await unpack(
        ds, {"/user": None, "/user/name": ["person", "TEXT"], "/paid": None}
    )
    assert await db.table_columns("events") == ["id", "payload", "tags", "person"]
    config = (
        await db.execute("select config from _enrichment_jobs where id=?", [job])
    ).first()[0]
    assert json.loads(config)["paths"] == {"/user/name": ["person", "TEXT"]}


@pytest.mark.parametrize("slug", ["json-array", "json-unpack"])
async def test_rowid_shadowed(ds, slug):
    db = ds.get_database("data")
    await db.execute_write("create table shadowed (rowid text, payload text)")
    response = await ds.client.post(
        f"/-/enrich/data/shadowed/{slug}",
        actor={"id": "root"},
        data={
            "source_column": "payload",
            "paths": '{"/a":["a","TEXT"]}',
            "output_table": "items",
        },
    )
    assert "hides its rowid" in response.text
    assert not await db.table_exists("_enrichment_jobs")

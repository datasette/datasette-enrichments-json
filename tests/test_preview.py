import json

import datasette_enrichments
import pytest
from datasette_enrichments.utils import wait_for_job

from datasette_enrichments_json import arrays

pytestmark = pytest.mark.skipif(
    not hasattr(datasette_enrichments, "Preview"),
    reason="Requires Datasette Enrichments with preview support",
)


async def preview(ds, slug, data, query="", status=200):
    response = await ds.client.post(
        f"/-/enrich/data/events/{slug}/-/preview{query}",
        data=data,
        actor={"id": "root"},
    )
    assert response.status_code == status, response.text
    return response.json()


async def run(ds, slug, data):
    response = await ds.client.post(
        f"/-/enrich/data/events/{slug}", data=data, actor={"id": "root"}
    )
    assert response.status_code == 302, response.text
    job_id = int(response.headers["location"].split("_enrichment_job=")[1])
    await wait_for_job(ds, job_id, "data", timeout=5)
    return job_id


async def test_unpack_matches_writes_and_row_errors(ds):
    db = ds.get_database("data")
    config = {
        "source_column": "payload",
        "paths": json.dumps(
            {
                "/user/name": ["person", "TEXT"],
                "/paid": ["paid", "INTEGER"],
                "/amount": ["amount", "REAL"],
            }
        ),
    }
    await db.execute_write(
        "update events set payload = ? where id=2", ['{"paid":"no"}']
    )
    result = await preview(ds, "json-unpack", config)
    assert result["columns"] == ["id", "person", "paid", "amount"]
    assert result["rows"] == [[1, "Ada", 1, 1.0], [3, None, None, None]]
    assert isinstance(result["rows"][0][-1], float)
    assert list(result["errors"]) == ["2"]
    assert await db.table_columns("events") == ["id", "payload", "tags"]
    assert not await db.table_exists("_enrichment_jobs")

    job_id = await run(ds, "json-unpack", config)
    written = await db.execute(
        "select id, person, paid, amount from events where id != 2 order by id"
    )
    assert [list(row) for row in written] == result["rows"]
    errors = await db.execute(
        "select row_pks, error from _enrichment_errors where job_id=?", [job_id]
    )
    assert [tuple(row) for row in errors] == [("[2]", result["errors"]["2"])]


async def test_array_matches_child_table(ds):
    db = ds.get_database("data")
    await db.execute_write(
        "update events set tags = ? where id=1",
        [json.dumps({"a/b": [True, 2.5, None, {"k": 1}, "003"]})],
    )
    await db.execute_write("update events set tags = 'bad' where id=2")
    config = {"source_column": "tags", "pointer": "/a~1b", "output_table": "items"}
    result = await preview(ds, "json-array", config)
    assert result["columns"] == ["parent_id", "position", "type", "value"]
    assert [row[2:] for row in result["rows"]] == [
        ["boolean", 1],
        ["real", 2.5],
        ["null", None],
        ["object", '{"k":1}'],
        ["string", "003"],
    ]
    assert "5 rows in items" in result["summary"]
    assert "1 empty" in result["summary"]
    assert "1 skipped" in result["summary"]
    assert list(result["errors"]) == ["2"]
    assert not await db.table_exists("items")
    assert not await db.table_exists("_enrichment_jobs")

    await run(ds, "json-array", config)
    written = await db.execute("select * from items order by parent_id, position")
    assert [list(row) for row in written] == result["rows"]


async def test_filtered_preview_numbers_inputs_independently_of_keys(ds):
    db = ds.get_database("data")
    await db.execute_write_many(
        "insert into events(id, tags) values (?, ?)",
        [(i, "invalid" if i == 11 else "[true]") for i in range(10, 18)],
    )
    result = await preview(
        ds,
        "json-array",
        {"source_column": "tags", "output_table": "items"},
        query="?id__gte=10",
    )
    assert result["sampled"] == 5
    assert [row[0] for row in result["rows"]] == [10, 12, 13, 14]
    assert list(result["errors"]) == ["2"]
    assert "4 rows in items" in result["summary"]


async def test_large_arrays_count_every_item_but_bound_expansion(ds, monkeypatch):
    db = ds.get_database("data")
    await db.execute_write(
        "update events set tags=? where id=1", [json.dumps(list(range(10000)))]
    )
    calls = []
    original = arrays._item

    def track(value):
        calls.append(value)
        return original(value)

    monkeypatch.setattr(arrays, "_item", track)
    data = {"source_column": "tags", "output_table": "items"}
    result = await preview(ds, "json-array", data)
    # Ten visible rows plus one to flag truncation. A later parent adds another item.
    assert calls == list(range(11))
    assert len(result["rows"]) == 10
    assert result["more_rows"]
    assert "10,001 rows in items" in result["summary"]
    assert not await db.table_exists("items")


@pytest.mark.parametrize(
    "slug,config,message",
    [
        (
            "json-array",
            {"source_column": "tags", "output_table": "events"},
            "already in use",
        ),
        ("json-array", {"source_column": "tags", "pointer": "bad"}, "JSON Pointer"),
        ("json-array", {"source_column": "missing"}, "JSON column"),
        (
            "json-unpack",
            {"source_column": "payload", "paths": '{"/a":["tags","TEXT"]}'},
            "already exists",
        ),
        (
            "json-unpack",
            {
                "source_column": "payload",
                "paths": '{"/a":["id","TEXT"]}',
                "overwrite": "y",
            },
            "Cannot replace",
        ),
        (
            "json-unpack",
            {"source_column": "payload", "paths": "{"},
            "Fields to extract",
        ),
    ],
)
async def test_preview_validates_settings(ds, slug, config, message):
    result = await preview(ds, slug, config, status=400)
    assert message in result["error"]
    assert not await ds.get_database("data").table_exists("_enrichment_jobs")


async def test_preview_before_selection_and_overwrite(ds):
    assert (
        await preview(ds, "json-unpack", {"source_column": "payload", "paths": "{}"})
        is None
    )
    config = {
        "source_column": "payload",
        "paths": '{"/user/name":["tags","TEXT"]}',
        "overwrite": "y",
    }
    result = await preview(ds, "json-unpack", config, query="?id=2")
    assert result["rows"] == [[2, "Grace"]]
    tags = await ds.get_database("data").execute("select tags from events where id=2")
    assert tags.first()[0] == '["blue"]'

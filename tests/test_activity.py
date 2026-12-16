from unittest.mock import ANY, AsyncMock

import pytest

from datasette_enrichments_json.arrays import ExplodeArrays
from datasette_enrichments_json.unpack import UnpackJSON


@pytest.mark.parametrize(
    "enrichment,config,writer,messages",
    [
        (
            ExplodeArrays(),
            {"source_column": "tags", "pointer": "", "output_table": "event_tags"},
            "execute_write_fn",
            [
                "Wrote 2 rows to event_tags",
                "Wrote 1 row to event_tags",
                "Wrote 0 rows to event_tags",
            ],
        ),
        (
            UnpackJSON(),
            {
                "source_column": "payload",
                "paths": '{"/user/name":["person","TEXT"],"/paid":["paid","INTEGER"]}',
            },
            "execute_write_many",
            ["Unpacked 2 fields", "Unpacked 2 fields", "Unpacked 2 fields · 2 NULL"],
        ),
    ],
)
async def test_activity_only_reports_successful_rows_after_write(
    ds, monkeypatch, enrichment, config, writer, messages
):
    db = ds.get_database("data")
    await enrichment.initialize(db, "events", config)
    rows = [dict(row) for row in await db.execute("select * from events order by id")]
    reports = []

    def activity(row, message):
        reports.append((row, message))

    monkeypatch.setattr(
        type(enrichment), "activity", staticmethod(activity), raising=False
    )
    with monkeypatch.context() as patch:
        patch.setattr(db, writer, AsyncMock(side_effect=RuntimeError("Write failed")))
        with pytest.raises(RuntimeError, match="Write failed"):
            await enrichment.enrich_batch(db, "events", rows, ["id"], config, 1)
        assert reports == []

    # Failed inputs in the middle of a batch are reported by log_error alone.
    errors = AsyncMock()
    monkeypatch.setattr(enrichment, "log_error", errors)
    bad = {"id": 10, "tags": "invalid", "payload": "invalid"}
    count = await enrichment.enrich_batch(
        db, "events", [rows[0], bad, *rows[1:]], ["id"], config, 1
    )
    assert count == 3
    assert reports == list(zip(rows, messages))
    errors.assert_awaited_once_with(db, 1, [10], ANY)

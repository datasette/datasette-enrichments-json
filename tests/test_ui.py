"""Run with uv run --with playwright pytest tests/test_ui.py and Playwright Chromium."""

import json
from importlib.resources import files
from urllib.parse import parse_qs, urlencode

import pytest
from datasette_enrichments.utils import wait_for_job

playwright = pytest.importorskip("playwright.async_api")
expect = playwright.expect
TABLE = "http://localhost/data/events"
FORM = "http://localhost/-/enrich/data/events/json-unpack"
requires_dialog = pytest.mark.skipif(
    not files("datasette_enrichments")
    .joinpath("templates/enrichment_dialog.html")
    .is_file(),
    reason="Requires the Datasette Enrichments dialog",
)


@pytest.fixture
async def page(ds):
    # Run the actual browser against the fixture database without binding a port.
    async def serve(route):
        request = route.request
        response = await ds.client.request(
            request.method,
            request.url.removeprefix("http://localhost"),
            actor={"id": "root"},
            headers=request.headers,
            content=request.post_data_buffer,
        )
        await route.fulfill(
            status=response.status_code,
            headers=dict(response.headers),
            body=response.content,
        )

    async with playwright.async_playwright() as pw:
        browser = await pw.chromium.launch()
        page = await browser.new_page()
        page.set_default_timeout(5000)
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        await page.route("**/*", serve)
        yield page
        await browser.close()
        assert not errors


async def test_standalone_editor(page):
    await page.goto(FORM)
    await expect(page.locator("#source_column")).to_have_value("payload")
    await page.get_by_role("button", name="Select all").click()
    await expect(page.locator("#json-fields input:checked")).to_have_count(4)
    await page.get_by_role("button", name="Clear").click()
    await expect(page.locator("#paths")).to_have_value("{}")
    await page.get_by_text("Edit mappings as JSON").click()
    await page.locator("#json-editor").fill('{"/user/id":["user_id","INTEGER"]}')
    await expect(page.get_by_role("checkbox", name="/user/id")).to_be_checked()
    await expect(page.get_by_text("Outside sample")).to_be_visible()
    await page.locator("#source_column").select_option("tags")
    await expect(page.locator("#paths")).to_have_value("")
    await expect(page.locator("#json-fields")).to_contain_text("0 JSON objects")


@requires_dialog
async def test_link_edit_reload_submit(page, ds):
    paths = {"/user/name": ["author", "TEXT"]}
    params = urlencode({"source_column": "payload", "paths": json.dumps(paths)})
    await page.goto(f"{TABLE}?id=1#enrich/json-unpack?{params}")
    dialog = page.locator("dialog.enrichment-dialog")
    await expect(dialog.get_by_role("checkbox", name="/user/name")).to_be_checked()
    await expect(dialog.get_by_label("Column name for /user/name")).to_have_value(
        "author"
    )
    await dialog.get_by_role("checkbox", name="/amount").check()
    await dialog.get_by_label("Column name for /amount").fill("cost")
    await dialog.get_by_label("Column type for /amount").select_option("REAL")
    paths["/amount"] = ["cost", "REAL"]
    options = parse_qs(page.url.split("#enrich/json-unpack?")[1])
    assert options["source_column"] == ["payload"]
    assert json.loads(options["paths"][0]) == paths

    await page.reload()
    await expect(dialog.get_by_label("Column name for /amount")).to_have_value("cost")
    await expect(dialog.get_by_label("Column type for /amount")).to_have_value("REAL")
    db = ds.get_database("data")
    assert "cost" not in await db.table_columns("events")
    await dialog.get_by_role("button", name="Enrich data").click()
    await expect(dialog).not_to_be_visible()
    await wait_for_job(ds, 1, "data", timeout=5)
    result = await db.execute("select author, cost from events order by id")
    assert [tuple(row) for row in result] == [("Ada", 1.0), (None, None), (None, None)]


@requires_dialog
async def test_mobile_mapping_link(page):
    await page.set_viewport_size({"width": 375, "height": 812})
    await page.goto(TABLE + "#enrich/json-unpack")
    await page.get_by_text("Edit mappings as JSON").click()
    await page.locator("#json-editor").fill('{"/user/name":["person","TEXT"]}')
    params = parse_qs(page.url.split("#enrich/json-unpack?")[1])
    assert params["source_column"] == ["payload"]
    await page.reload()
    await expect(page.locator("#source_column")).to_have_value("payload")
    await expect(page.get_by_label("Column name for /user/name")).to_have_value(
        "person"
    )
    await expect(page.get_by_role("checkbox", name="/user/name")).to_be_checked()
    assert await page.locator(".enrichment-dialog .modal-body").evaluate(
        "el => el.scrollWidth <= el.clientWidth"
    )

    # Validation keeps the checked path editable and lets the user opt into overwriting.
    await page.get_by_label("Column name for /user/name").fill("tags")
    dialog = page.locator("dialog.enrichment-dialog")
    await dialog.get_by_role("button", name="Enrich data").click()
    await expect(dialog.get_by_role("alert")).to_contain_text("already exists")
    await expect(dialog.get_by_label("Column name for /user/name")).to_have_value(
        "tags"
    )
    await dialog.get_by_role("checkbox", name="Overwrite existing columns").check()
    await page.reload()
    await expect(
        dialog.get_by_role("checkbox", name="Overwrite existing columns")
    ).to_be_checked()


@requires_dialog
async def test_live_mapping_sync(page, ds):
    await page.goto(TABLE + "#enrich/json-unpack")
    await page.get_by_text("Edit mappings as JSON").click()
    editor = page.get_by_label("JSON mappings")
    checkbox = page.get_by_role("checkbox", name="/amount", exact=True)
    name = page.get_by_label("Column name for /amount")
    kind = page.get_by_label("Column type for /amount")
    await expect(editor).to_have_value("{}")
    await checkbox.check()
    await name.fill("subtotal")
    await kind.select_option("TEXT")
    assert json.loads(await editor.input_value()) == {
        "/amount": ["subtotal", "TEXT"],
    }
    compact = json.loads(
        parse_qs(page.url.split("#enrich/json-unpack?")[1])["paths"][0]
    )
    assert compact == {"/amount": ["subtotal", "TEXT"]}
    await editor.fill('{"')
    await expect(page.locator("#json-map .jf-error")).to_contain_text("Finish editing")
    await expect(checkbox).to_be_checked()
    await expect(name).to_have_value("subtotal")
    await page.get_by_role("button", name="Enrich data").click()
    assert not await ds.get_database("data").table_exists("_enrichment_jobs")
    await editor.fill('{"/amount":["cost","REAL"],"/paid":["paid","INTEGER"]}')
    await expect(name).to_have_value("cost")
    await expect(kind).to_have_value("REAL")
    await expect(page.get_by_role("checkbox", name="/paid")).to_be_checked()
    await checkbox.uncheck()
    assert json.loads(await editor.input_value()) == {"/paid": ["paid", "INTEGER"]}
    await editor.fill('{"/amount":["cost","REAL"]}')
    await expect(page.get_by_role("checkbox", name="/paid")).not_to_be_checked()
    await editor.fill("{}")
    await expect(checkbox).not_to_be_checked()
    await page.get_by_role("button", name="Select all").click()
    mappings = json.loads(await editor.input_value())
    assert len(mappings) == 4 and all(mappings.values())
    await page.get_by_role("button", name="Clear").click()
    await expect(editor).to_have_value("{}")

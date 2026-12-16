import sqlite3

import pytest
from datasette.app import Datasette


@pytest.fixture
async def ds(tmp_path):
    path = tmp_path / "data.db"
    connection = sqlite3.connect(path)
    with connection:
        connection.execute(
            "create table events (id integer primary key, payload text, tags text)"
        )
        connection.executemany(
            "insert into events values (?, ?, ?)",
            [
                (
                    1,
                    '{"user":{"name":"Ada"},"amount":1,"paid":true}',
                    '["red","green"]',
                ),
                (2, '{"user":{"name":"Grace"},"amount":2.5,"paid":false}', '["blue"]'),
                (3, '{"amount":null}', "[]"),
            ],
        )
    connection.close()
    ds = Datasette([str(path)])
    ds.root_enabled = True
    await ds.invoke_startup()
    yield ds
    ds.close()

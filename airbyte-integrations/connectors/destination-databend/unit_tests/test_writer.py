#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

from typing import Any, Union
from unittest.mock import MagicMock

from destination_databend.writer import DatabendSQLWriter, validated_stream_name
from pytest import fixture, mark, raises


@fixture
def client() -> MagicMock:
    return MagicMock()


@fixture
def sql_writer(client: MagicMock) -> DatabendSQLWriter:
    return DatabendSQLWriter(client)


def test_sql_default(sql_writer: DatabendSQLWriter) -> None:
    assert len(sql_writer._buffer) == 0
    assert sql_writer.flush_interval == 1000


def test_validated_stream_name_preserves_unicode_letters() -> None:
    assert validated_stream_name("café_2024") == "café_2024"


@mark.parametrize("writer", ["sql_writer"])
def test_sql_create(client: MagicMock, writer: Union[DatabendSQLWriter], request: Any) -> None:
    writer = request.getfixturevalue(writer)
    writer.create_raw_table("dummy")


def test_data_buffering(sql_writer: DatabendSQLWriter) -> None:
    sql_writer.queue_write_data("dummy", "id1", 20200101, '{"key": "value"}')
    sql_writer._buffer["dummy"][0] == ("id1", 20200101, '{"key": "value"}')
    assert len(sql_writer._buffer["dummy"]) == 1
    assert len(sql_writer._buffer.keys()) == 1
    sql_writer.queue_write_data("dummy", "id2", 20200102, '{"key2": "value2"}')
    sql_writer._buffer["dummy"][0] == ("id2", 20200102, '{"key2": "value2"}')
    assert len(sql_writer._buffer["dummy"]) == 2
    assert len(sql_writer._buffer.keys()) == 1
    sql_writer.queue_write_data("dummy2", "id3", 20200103, '{"key3": "value3"}')
    sql_writer._buffer["dummy"][0] == ("id3", 20200103, '{"key3": "value3"}')
    assert len(sql_writer._buffer["dummy"]) == 2
    assert len(sql_writer._buffer["dummy2"]) == 1
    assert len(sql_writer._buffer.keys()) == 2


@mark.parametrize("name", ["orders; DROP TABLE other", "orders\n", 'orders"; DROP TABLE other; --'])
def test_writer_rejects_unsafe_names(client: MagicMock, sql_writer: DatabendSQLWriter, name: str) -> None:
    for operation in (
        lambda: sql_writer.delete_table(name),
        lambda: sql_writer.create_raw_table(name),
        lambda: sql_writer.queue_write_data(name, "id", 20200101, "{}"),
    ):
        with raises(ValueError):
            operation()

    sql_writer._buffer[name].append(("id", 20200101, "{}"))
    with raises(ValueError):
        sql_writer.flush()
    client.open.return_value.execute.assert_not_called()

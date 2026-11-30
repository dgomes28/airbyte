# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
from __future__ import annotations

import os
import tempfile
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from destination_duckdb.destination import CONFIG_DEFAULT_SCHEMA, DestinationDuckdb, validated_sql_name, validated_stream_name

from airbyte_cdk.models import AirbyteMessage, ConfiguredAirbyteCatalog, Status, Type


def test_validated_sql_name() -> None:
    assert validated_sql_name("valid_name") == "valid_name"
    with pytest.raises(ValueError):
        validated_sql_name("invalid-name")


def test_validated_stream_name_preserves_unicode_letters() -> None:
    assert validated_stream_name("café_2024") == "café_2024"


@patch("duckdb.connect")
@patch("os.makedirs")
def test_check(mock_connect, mock_makedirs) -> None:
    mock_connect.return_value.execute.return_value = True
    logger = Mock()
    temp_dir = tempfile.mkdtemp()
    config = {"destination_path": "/local/test"}
    # config = {"destination_path": f"{temp_dir}/testdb.db"}
    destination = DestinationDuckdb()
    result = destination.check(logger, config)
    assert result.status == Status.SUCCEEDED


@patch("duckdb.connect")
@patch("os.makedirs")
def test_check_failure(mock_connect, mock_makedirs) -> None:
    mock_connect.side_effect = Exception("Test exception")
    logger = Mock()
    config = {"destination_path": "/local/test"}
    destination = DestinationDuckdb()
    result = destination.check(logger, config)
    assert result.status == Status.FAILED
    assert "Test exception" in result.message


@patch("duckdb.connect")
@patch("os.makedirs")
def test_write(mock_connect, mock_makedirs) -> None:
    mock_connect.return_value.execute.return_value = True
    config = {"destination_path": "/local/test", "schema": CONFIG_DEFAULT_SCHEMA}
    catalog = ConfiguredAirbyteCatalog(streams=[])
    messages = [AirbyteMessage(type=Type.STATE, record=None)]
    destination = DestinationDuckdb()
    result = list(destination.write(config, catalog, messages))
    assert len(result) == 1
    assert result[0].type == Type.STATE


@pytest.mark.parametrize("name", ["orders; DROP TABLE other", "orders\n", 'orders"; DROP TABLE other; --'])
@patch("duckdb.connect")
def test_write_rejects_unsafe_catalog_name_before_connect(mock_connect, name: str) -> None:
    catalog = SimpleNamespace(streams=[SimpleNamespace(stream=SimpleNamespace(name=name))])

    with pytest.raises(ValueError):
        list(DestinationDuckdb().write({"destination_path": "/local/test"}, catalog, []))

    mock_connect.assert_not_called()


def test_safe_write_rejects_unsafe_stream_name_before_sql() -> None:
    connection = Mock()

    with pytest.raises(ValueError):
        DestinationDuckdb._safe_write(con=connection, buffer={}, schema_name="main", stream_name="orders; DROP TABLE other")

    connection.execute.assert_not_called()
    connection.sql.assert_not_called()

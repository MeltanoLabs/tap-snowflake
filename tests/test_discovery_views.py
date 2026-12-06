"""Tests for classifying Snowflake catalog entries."""

import json
from pathlib import Path
from unittest import mock

from singer_sdk.singerlib import Catalog

from tap_snowflake.tap import TapSnowflake


def test_discovery_lists_tables_and_views_once():
    catalog = Catalog.from_dict(json.loads(Path("tests/catalog.json").read_text()))
    config = {
        "user": "u",
        "password": "p",
        "account": "acct",
        "tables": ["tpch_sf1.customer", "tpch_sf1.customer_view"],
    }
    tap = TapSnowflake(config=config, catalog=catalog, validate_config=False)
    connector = tap.streams["tpch_sf1-customer"].connector
    inspector = mock.Mock()
    inspector.get_multi_pk_constraint.return_value = {}
    inspector.get_view_names.return_value = ["customer_view"]
    # Snowflake's bulk column reflection returns both kinds on each call.
    inspector.get_multi_columns.return_value = {
        ("tpch_sf1", "customer"): [],
        ("tpch_sf1", "customer_view"): [],
    }

    with (
        mock.patch.object(connector, "create_engine"),
        mock.patch("tap_snowflake.client.sqlalchemy.inspect", return_value=inspector),
        mock.patch.object(connector, "discover_catalog_entry") as discover,
    ):
        entries = connector.discover_catalog_entries(reflect_indices=False)

    assert len(entries) == 2
    assert [call.args[3:5] for call in discover.call_args_list] == [
        ("customer", False),
        ("customer_view", True),
    ]
    inspector.get_multi_columns.assert_called_once()

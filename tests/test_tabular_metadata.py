from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from fastmcp import Client

from src.tools import tabular


class TabularMetadataTests(IsolatedAsyncioTestCase):
    async def test_empty_resource_keeps_schema_and_later_resources(self):
        meta = {"count": 0, "data_schema": {"fields": []}, "headers_map": {"col1": "City"}}
        row = {"col1": {"val": "Poznań"}}
        responses = [
            {"data": [], "meta": meta},
            {"data": [{"attributes": row}], "meta": {"count": 1}},
        ]

        with patch.object(tabular, "_get", side_effect=responses):
            async with Client(tabular.mcp) as client:
                result = await client.call_tool(
                    "get_tabular_resource_metadata", {"resource_ids": [1, 2]}
                )

        self.assertEqual(result.data["1"], {**meta, "first_row": {}})
        self.assertEqual(result.data["2"]["first_row"], row)

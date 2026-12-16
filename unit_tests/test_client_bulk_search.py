import json
from unittest import TestCase
from unittest.mock import patch

from marqo.client import Client
from marqo.errors import InvalidArgError


class TestBulkSearchValidation(TestCase):
    def test_bulk_search_reports_invalid_queries_before_routing(self):
        invalid_batches = (
            [{"q": "running shoes"}],
            [{"index": "catalog", "q": "running shoes", "limit": "many"}],
            [{"index": "catalog", "q": "running shoes", "limt": 5}],
        )
        client = Client()
        with patch.object(client, "index") as route, patch.object(client.http, "post") as post:
            for queries in invalid_batches:
                with self.subTest(queries=queries):
                    with self.assertRaisesRegex(InvalidArgError, "parameters in search query"):
                        client.bulk_search(queries)
            route.assert_not_called()
            post.assert_not_called()

    def test_bulk_search_reports_an_empty_query_batch_before_routing(self):
        client = Client()
        with patch.object(client, "index") as route, patch.object(client.http, "post") as post:
            with self.assertRaisesRegex(InvalidArgError, "at least one query"):
                client.bulk_search([])
            route.assert_not_called()
            post.assert_not_called()

    def test_bulk_search_sends_valid_queries_in_input_order(self):
        client = Client()
        queries = [
            {"index": "catalog", "q": "running shoes", "limit": 3},
            {"index": "catalog", "q": "walking shoes", "limit": 5},
        ]
        response = {"result": []}
        with patch.object(client, "index") as route, patch.object(
            client.http, "post", return_value=response
        ) as post:
            self.assertIs(client.bulk_search(queries), response)
        route.assert_called_once_with("catalog")
        post.assert_called_once()
        args, kwargs = post.call_args
        self.assertEqual(args, ("indexes/bulk/search",))
        self.assertEqual(kwargs["index_name"], "catalog")
        sent_queries = json.loads(kwargs["body"])["queries"]
        self.assertEqual(
            [{key: sent[key] for key in query} for sent, query in zip(sent_queries, queries)],
            queries,
        )

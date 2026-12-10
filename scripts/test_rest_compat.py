"""Offline regression tests for the devtools-kafka REST call adaptation."""
import json
import os
import ssl
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import rest_server


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requests.append((self.command, self.path, self.headers["Accept"]))
        status, body = self.server.responses.pop(0)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode("utf-8"))

    def log_message(self, *args):
        pass


class RestTopicsTest(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.requests = []
        self.server.responses = []
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def test_java_compatible_get_and_header(self):
        self.server.responses = [(200, ["z", "a", "a"])]
        self.assertEqual(rest_server.fetch_topics(self.base, proxy_mode="direct"), ["a", "z"])
        self.assertEqual(self.server.requests, [(
            "GET", "/topics",
            "application/vnd.kafka.v2+json, application/vnd.kafka+json, application/json"
        )])

    def test_endpoint_not_duplicated(self):
        for suffix in ("/topics", "/topics/", "/topics?x=1"):
            with self.subTest(suffix=suffix):
                self.server.responses.append((200, []))
                self.assertEqual(rest_server.fetch_topics(self.base + suffix, proxy_mode="direct"), [])
        self.assertEqual([r[1] for r in self.server.requests],
                         ["/topics", "/topics", "/topics?x=1"])

    def test_http_error_is_not_an_empty_list(self):
        self.server.responses = [(403, {"error": "forbidden"})]
        with patch.dict(os.environ, {"KAFKA_REST_TOPICS_URL": self.base,
                                     "KAFKA_REST_PROXY_MODE": "direct",
                                     "KAFKA_REST_IGNORE_SSL": "false"}):
            result = json.loads(rest_server.kafka_list_topics())
        self.assertEqual(result["status"], "error")
        self.assertIn("403", result["message"])

    def test_non_200_success_is_rejected(self):
        self.server.responses = [(201, [])]
        with self.assertRaisesRegex(ValueError, "expected 200"):
            rest_server.fetch_topics(self.base, proxy_mode="direct")

    def test_pagination_preserved(self):
        self.server.responses = [
            (200, {"data": [{"topic_name": "z"}], "metadata": {"next": "/topics?page=2"}}),
            (200, {"data": [{"topic_name": "a"}], "metadata": {"next": None}}),
        ]
        self.assertEqual(rest_server.fetch_topics(self.base, proxy_mode="direct"), ["a", "z"])

    def count_env(self):
        return patch.dict(os.environ, {"KAFKA_REST_TOPICS_URL": self.base,
                                       "KAFKA_REST_PROXY_MODE": "direct",
                                       "KAFKA_REST_IGNORE_SSL": "false"})

    def test_count_multiple_partitions_and_empty_partition(self):
        self.server.responses = [
            (200, [{"partition": 2}, {"partition": 0}]),
            (200, {"beginning_offset": 100, "end_offset": 150}),
            (200, {"beginning_offset": 500, "end_offset": 500}),
        ]
        with self.count_env():
            data = rest_server.count_topic("orders")
        self.assertEqual(data["status"], "success")
        self.assertEqual(data["estimated_messages"], 50)
        self.assertEqual(data["partition_count"], 2)
        self.assertEqual([r[1] for r in self.server.requests],
                         ["/topics/orders/partitions",
                          "/topics/orders/partitions/0/offsets",
                          "/topics/orders/partitions/2/offsets"])

    def test_denied_offset_is_not_zero(self):
        self.server.responses = [(200, [{"partition": 0}]), (403, {})]
        with self.count_env():
            data = rest_server.count_topic("orders")
        self.assertEqual(data["status"], "error")
        self.assertIsNone(data["estimated_messages"])
        self.assertIn("403", data["message"])

    def test_invalid_offset_is_not_zero(self):
        self.server.responses = [(200, [{"partition": 0}]),
                                 (200, {"beginning_offset": 20, "end_offset": 10})]
        with self.count_env():
            data = rest_server.count_topic("orders")
        self.assertEqual(data["status"], "error")
        self.assertIsNone(data["estimated_messages"])

    def test_all_topics_partial_and_subtotal(self):
        self.server.responses = [(200, ["a", "b"]),
                                 (200, [{"partition": 0}]),
                                 (200, {"beginning_offset": 5, "end_offset": 15}),
                                 (404, {})]
        with self.count_env():
            data = rest_server.count_all_topics()
        self.assertEqual(data["status"], "partial")
        self.assertEqual(data["known_subtotal"], 10)
        self.assertIsNone(data["estimated_messages"])
        self.assertEqual(data["counted_topics"], 1)

    def test_invalid_topic_cannot_change_path(self):
        with self.count_env():
            data = rest_server.count_topic("..")
        self.assertEqual(data["status"], "error")
        self.assertEqual(self.server.requests, [])

    def test_ssl_context_respects_explicit_opt_in(self):
        # Capture the actual SSL context while using a local HTTP mock.
        original = rest_server.HTTPSHandler
        for ignore_ssl in (False, True):
            with self.subTest(ignore_ssl=ignore_ssl):
                self.server.responses.append((200, []))
                with patch.object(rest_server, "HTTPSHandler", wraps=original) as handler:
                    rest_server.fetch_topics(self.base, ignore_ssl=ignore_ssl, proxy_mode="direct")
                context = handler.call_args.kwargs["context"]
                self.assertEqual(context.verify_mode, ssl.CERT_NONE if ignore_ssl else ssl.CERT_REQUIRED)
                self.assertEqual(context.check_hostname, not ignore_ssl)


if __name__ == "__main__":
    unittest.main(verbosity=2)

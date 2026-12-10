"""Offline extended tools tests using a fake REST Proxy and Schema Registry."""
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import rest_server


class Handler(BaseHTTPRequestHandler):
    def reply(self, body=None, code=200):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        if body is not None:
            self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        self.server.calls.append(("GET", self.path, None))
        if self.path == "/topics/orders/partitions":
            self.reply([{"partition": 0}])
        elif self.path == "/topics/orders/partitions/0/offsets":
            self.reply({"beginning_offset": 1, "end_offset": 3})
        elif "/records?" in self.path:
            self.reply([{"topic": "orders", "partition": 0, "offset": 1,
                         "key": "other", "value": {"id": 1}},
                        {"topic": "orders", "partition": 0, "offset": 2,
                         "key": "match", "value": {"id": 2}}])
        elif self.path == "/subjects":
            self.reply(["orders-key", "orders-value"])
        elif self.path.endswith("/versions"):
            self.reply([1, 2])
        elif self.path == "/subjects/orders-key/versions/latest":
            self.reply({"schema": json.dumps("string")})
        elif self.path == "/subjects/orders-value/versions/latest":
            self.reply({"schema": json.dumps({"type": "record", "name": "Order",
                                             "fields": [{"name": "id", "type": "long"}]})})
        elif self.path == "/admin/consumer-groups":
            self.reply({"data": [{"consumer_group_id": "test"}]})
        else:
            self.reply({}, 404)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.calls.append(("POST", self.path, body))
        if self.path.startswith("/consumers/") and "/instances/" not in self.path:
            name = body["name"]
            self.reply({"instance_id": name, "base_uri": self.server.base + self.path + "/instances/" + name})
        elif self.path.endswith(("/assignment", "/positions")):
            self.reply(code=204)
        else:
            self.reply({}, 403)

    def do_DELETE(self):
        self.server.calls.append(("DELETE", self.path, None))
        self.reply(code=204)

    def log_message(self, *args):
        pass


class FeatureTests(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.base = "http://127.0.0.1:" + str(self.server.server_port)
        self.server.calls = []
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.env = patch.dict(os.environ, {
            "KAFKA_REST_TOPICS_URL": self.server.base + "/topics",
            "KAFKA_SCHEMA_REGISTRY_URL": self.server.base + "/subjects",
            "KAFKA_ADMIN_CLUSTER_URL": self.server.base + "/admin",
            "KAFKA_REST_PROXY_MODE": "direct", "KAFKA_REST_IGNORE_SSL": "false",
            "KAFKA_ENABLE_WRITE": "false", "KAFKA_WRITE_TOPICS": "",
        })
        self.env.start()

    def tearDown(self):
        self.env.stop()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def call(self, name, **args):
        return rest_server.call_extra(name, args)

    def test_search_and_cleanup_no_commits(self):
        data = self.call("kafka_search_by_key", topic="orders", key="match")
        self.assertEqual(data["status"], "success", data)
        self.assertEqual([x["offset"] for x in data["records"]], [2])
        calls = self.server.calls
        creation = next(x for x in calls if x[0] == "POST")
        self.assertEqual(creation[2]["auto.commit.enable"], "false")
        self.assertTrue(creation[1].startswith("/consumers/mcp-read-"))
        self.assertTrue(any(x[0] == "DELETE" for x in calls))
        self.assertFalse(any(x[0] == "POST" and x[1].endswith("/offsets") for x in calls))

    def test_null_key_does_not_match_all(self):
        data = self.call("kafka_search_by_key", topic="orders", key=None)
        self.assertEqual(data["records"], [])

    def test_missing_timestamp_is_partial(self):
        data = self.call("kafka_search_by_date", topic="orders",
                         start="2026-01-01T00:00:00Z", end="2026-01-02T00:00:00Z")
        self.assertEqual(data["status"], "partial")
        self.assertIn("timestamps", data["warning"])

    def test_dummy_and_validation(self):
        data = self.call("kafka_generate_dummy", topic="orders")
        self.assertEqual(data["status"], "success", data)
        self.assertEqual(data["value"], {"id": 0})
        good = self.call("kafka_validate_avro", topic="orders", key="key", value={"id": 3})
        bad = self.call("kafka_validate_avro", topic="orders", key="key", value={"id": "wrong"})
        self.assertTrue(good["valid"])
        self.assertEqual(bad["status"], "error")

    def test_publication_is_disabled_before_network(self):
        data = self.call("kafka_send_avro_message", topic="orders", key="x",
                         value={"id": 1}, confirmation="PUBLICAR orders")
        self.assertEqual(data["status"], "error")
        self.assertEqual(self.server.calls, [])

    def test_admin_and_subjects(self):
        self.assertEqual(self.call("kafka_list_consumer_groups")["data"][0]["consumer_group_id"], "test")
        self.assertEqual(len(self.call("kafka_list_schemas")["subjects"]), 2)

    def test_csv_export(self):
        data = self.call("kafka_export_messages", topic="orders", output_format="csv")
        self.assertEqual(data["record_count"], 2)
        self.assertIn("topic,partition,offset", data["export"])

    def test_global_search_continues_after_topic_error(self):
        with patch.object(rest_server, "fetch_topics", return_value=["broken", "orders"]):
            first = self.call("kafka_search_all_topics", mode="key", query="match",
                              max_topics=1)
            self.assertEqual(first["status"], "partial")
            self.assertEqual(first["topics"][0]["status"], "error")
            self.assertEqual(first["next_after_topic"], "broken")
            second = self.call("kafka_search_all_topics", mode="key", query="match",
                               after_topic=first["next_after_topic"], max_topics=1)
        self.assertEqual(second["topics"][0]["topic"], "orders")
        self.assertEqual(second["match_count"], 1)
        self.assertEqual(second["topics"][0]["records"][0]["offset"], 2)
        self.assertIsNone(second["next_after_topic"])

    def test_global_search_prefix_and_field(self):
        with patch.object(rest_server, "fetch_topics", return_value=["broken", "orders"]):
            result = self.call("kafka_search_all_topics", mode="field", field="id",
                               query=2, topic_prefix="ord")
        self.assertEqual(result["selected_topics"], 1)
        self.assertEqual(result["match_count"], 1)
        self.assertTrue(result["complete"])

    def test_global_search_invalid_filter_no_network(self):
        result = self.call("kafka_search_all_topics", mode="field", query=1)
        self.assertEqual(result["status"], "error")
        self.assertEqual(self.server.calls, [])

    def test_reject_invalid_arguments(self):
        data = self.call("kafka_get_latest_messages", topic="orders", limit=101)
        self.assertEqual(data["status"], "error")
        self.assertEqual(self.server.calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)

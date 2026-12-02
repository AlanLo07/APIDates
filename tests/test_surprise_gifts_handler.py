"""Surprise gift API tests without AWS access."""
import copy
import importlib.util
import json
import os
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

from test_weekly_questions_handler import MemoryDynamo, aws_error

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lambdas" / "layers" / "baselayer" / "python"))
HANDLER = ROOT / "lambdas" / "functions" / "SurpriseGiftsCRUD" / "handler.py"
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")


class GiftStore(MemoryDynamo):
    def __init__(self):
        super().__init__()
        self.before_write = None

    def _race(self):
        if self.before_write is not None:
            hook, self.before_write = self.before_write, None
            hook()

    def put_item(self, **kwargs):
        self._race()
        return super().put_item(**kwargs)

    def delete_item(self, Key, ConditionExpression=None, ExpressionAttributeNames=None,
                    ExpressionAttributeValues=None):
        self._race()
        key = self.key(Key)
        old = self.items.get(key, {})
        if not self.matches(ConditionExpression, old, ExpressionAttributeNames, ExpressionAttributeValues):
            raise aws_error("ConditionalCheckFailedException")
        del self.items[key]
        return {}


def load_handler():
    store = GiftStore()
    resource = MagicMock()
    resource.Table.return_value = store
    cognito = MagicMock()
    cognito.list_users.return_value = {"Users": [
        {"Attributes": [{"Name": "sub", "Value": sub}]}
        for sub in ("user-1", "user-2")
    ]}
    with patch("boto3.resource", return_value=resource), patch("boto3.client", return_value=cognito):
        spec = importlib.util.spec_from_file_location("surprise_gifts_test_handler", HANDLER)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    module.USER_POOL_ID = "test-pool"
    return module, store


class SurpriseGiftsTests(unittest.TestCase):
    def setUp(self):
        self.handler, self.store = load_handler()
        self.now = datetime(2026, 12, 1, 18, tzinfo=timezone.utc)
        clock = patch.object(self.handler, "_now", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)

    def request(self, method="GET", path="/regalos-sorpresa", body=None, user="user-1", expected=200):
        event = {
            "requestContext": {"http": {"method": method},
                               "authorizer": {"jwt": {"claims": {"sub": user} if user else {}}}},
            "rawPath": path,
            "body": json.dumps(body) if body is not None else None,
        }
        response = self.handler.lambda_handler(event, None)
        payload = json.loads(response["body"])
        self.assertEqual(response["statusCode"], expected, payload)
        self.assertEqual(response["headers"]["Cache-Control"], "no-store")
        return payload

    def create(self, **updates):
        data = {
            "title": "Una sorpresa", "date": "02-12-2026", "giftType": "fisico",
            "description": "Te quiero", "imageUrl": "https://example.com/secreto.jpg",
            "song": {"title": "Nuestra cancion", "link": "spotify:track:abc123"},
            "giftUrl": "https://www.amazon.com/dp/abc",
            "instructions": "Busca bajo el arbol", "hint": "Para compartir",
        }
        return self.request("POST", body={**data, **updates}, expected=201)

    @staticmethod
    def path(gift):
        return f"/regalos-sorpresa/{gift['id']}"

    def assert_hidden(self, gift):
        self.assertTrue(gift["bloqueado"])
        self.assertTrue(self.handler.CONTENT_FIELDS.isdisjoint(gift))
        self.assertNotIn("PK", gift)
        self.assertNotIn("SK", gift)

    def test_crud_responses_hide_content_from_both_users(self):
        gift = self.create()
        self.assert_hidden(gift)
        self.assertEqual(gift["hint"], "Para compartir")
        self.assertFalse(gift["canOpen"])
        for user in ("user-1", "user-2"):
            self.assert_hidden(self.request(path=self.path(gift), user=user))
            self.assert_hidden(self.request(user=user)[0])
        updated = self.request("PUT", self.path(gift),
                               {"version": 1, "description": "Nuevo secreto"}, user="user-2")
        self.assert_hidden(updated)
        self.assertEqual(updated["version"], 2)
        self.assertEqual(updated["updatedBy"], "user-2")
        self.request("DELETE", self.path(gift), user="user-2")
        self.request(path=self.path(gift), expected=404)
        self.request("DELETE", self.path(gift), expected=404)

    def test_opening_at_exact_mexico_midnight_is_shared_and_idempotent(self):
        gift = self.create()
        self.now = datetime(2026, 12, 2, 5, 59, 59, tzinfo=timezone.utc)
        self.request("PATCH", self.path(gift) + "/abrir", expected=403)
        self.assert_hidden(self.request(path=self.path(gift)))
        self.now = datetime(2026, 12, 2, 6, tzinfo=timezone.utc)
        ready = self.request(path=self.path(gift))
        self.assert_hidden(ready)
        self.assertTrue(ready["canOpen"])
        self.assertFalse(ready["abierta"])
        opened = self.request("PATCH", self.path(gift) + "/abrir", {})
        self.assertFalse(opened["bloqueado"])
        self.assertTrue(opened["abierta"])
        self.assertEqual(opened["openedAt"], self.now.isoformat())
        self.assertEqual(opened["timeZone"], "America/Mexico_City")
        self.assertEqual(opened["description"], "Te quiero")
        self.assertEqual(opened["song"]["link"], "spotify:track:abc123")
        self.assertTrue(self.handler.CONTENT_FIELDS.issubset(opened))
        self.assertEqual(self.request(path=self.path(gift), user="user-2"), opened)
        self.assertEqual(self.request(user="user-2"), [opened])
        self.assertEqual(self.request("PATCH", self.path(gift) + "/abrir", user="user-2"), opened)
        self.request("PUT", self.path(gift), {"version": 2, "date": "03-12-2026"}, expected=400)

    def test_cannot_bypass_lock_with_open_flags_or_date_edits(self):
        gift = self.create()
        for body in ({"abierta": True}, {"openedAt": "yesterday"}, {"bloqueado": False},
                     {"date": "01-12-2026"}, {"date": "30-11-2026"}):
            with self.subTest(body=body):
                self.request("PUT", self.path(gift), {"version": 1, **body}, expected=400)
        self.request("PATCH", self.path(gift) + "/abrir", {"abierta": True}, expected=400)
        self.assert_hidden(self.request(path=self.path(gift)))
        rescheduled = self.request("PUT", self.path(gift), {"version": 1, "date": "03-12-2026"})
        self.now = datetime(2026, 12, 2, 6, tzinfo=timezone.utc)
        self.request("PATCH", self.path(gift) + "/abrir", expected=403)
        self.assert_hidden(rescheduled)

    def test_partial_edits_preserve_content_and_allow_optional_removal(self):
        gift = self.create()
        updated = self.request("PUT", self.path(gift),
                               {"version": 1, "song": None, "imageUrl": "", "giftUrl": ""})
        self.assert_hidden(updated)
        self.now = datetime(2026, 12, 2, 6, tzinfo=timezone.utc)
        opened = self.request("PATCH", self.path(gift) + "/abrir")
        self.assertEqual(opened["description"], "Te quiero")
        self.assertEqual(opened["instructions"], "Busca bajo el arbol")
        self.assertIsNone(opened["song"])
        self.assertEqual(opened["imageUrl"], "")
        self.assertEqual(opened["giftUrl"], "")
        self.request("PUT", self.path(gift), {"version": 3, "description": "", "instructions": ""},
                     expected=400)

    def test_invalid_payloads_and_dates_are_rejected_without_writes(self):
        invalid = [
            [], {"title": "Sin fecha"}, {"title": 1, "date": "02-12-2026", "description": "x"},
            {"title": "x", "date": "2-12-2026", "description": "x"},
            {"title": "x", "date": "31-02-2027", "description": "x"},
            {"title": "x", "date": "01-12-2026", "description": "x"},
            {"title": "x", "date": "02-12-2026"},
            {"title": "x", "date": "02-12-2026", "description": "x", "giftType": []},
            {"title": "x", "date": "02-12-2026", "description": "x", "abierta": True},
            {"title": "x", "date": "02-12-2026", "description": "x", "id": "supplied"},
        ]
        for body in invalid:
            with self.subTest(body=body):
                self.request("POST", body=body, expected=400)
        self.assertEqual(self.store.items, {})
        self.now = datetime(2026, 12, 2, 6, tzinfo=timezone.utc)
        self.request("POST", body={"title": "x", "date": "02-12-2026", "description": "x"}, expected=400)

    def test_urls_song_shapes_and_text_limits(self):
        gift = self.create()
        for updates in (
            {"giftUrl": "javascript:alert(1)"}, {"imageUrl": "http://example.com/image"},
            {"giftUrl": "https://user:password@example.com"},
            {"giftUrl": "https://example.com:invalid"}, {"giftUrl": "https://exa mple.com"},
            {"description": "x" * 5001}, {"title": " "}, {"hint": None},
            {"song": []}, {"song": {"title": "Song"}}, {"song": {"link": "https://example.com"}},
            {"song": {"title": "Song", "link": "https://example.com", "secret": "x"}},
        ):
            with self.subTest(updates=updates):
                self.request("PUT", self.path(gift), {"version": 1, **updates}, expected=400)
        for gift_type in ("digital", "aplicacion"):
            updated = self.request("PUT", self.path(gift), {
                "version": self.request(path=self.path(gift))["version"],
                "giftType": gift_type, "song": {"title": "Song", "link": "https://example.com/song"},
            })
            self.assertEqual(updated["giftType"], gift_type)

    def test_authentication_couple_membership_and_configuration(self):
        self.request(user=None, expected=401)
        self.request(user="outsider", expected=403)
        self.handler.USER_POOL_ID = ""
        self.request(expected=503)
        self.handler.USER_POOL_ID = "test-pool"
        profiles = self.handler.cognito.list_users.return_value["Users"]
        for users in (profiles[:1], profiles + profiles[:1], [profiles[0], profiles[0]]):
            self.handler.cognito.list_users.return_value = {"Users": users}
            self.request(expected=503)
        self.assertEqual(self.store.items, {})

    def test_lists_paginate_and_do_not_return_another_couple_records(self):
        gift = self.create()
        later = self.create(date="03-12-2026")
        self.store.query_page_size = 1
        foreign = copy.deepcopy(next(iter(self.store.items.values())))
        foreign["PK"] = "COUPLE#other"
        self.store.items[self.store.key(foreign)] = foreign
        listed = self.request(user="user-2")
        self.assertEqual([item["id"] for item in listed], [gift["id"], later["id"]])
        for item in listed:
            self.assert_hidden(item)
        own_key = next(
            key for key in self.store.items
            if key[0] != "COUPLE#other" and key[1] == f"GIFT#{gift['id']}"
        )
        del self.store.items[own_key]
        self.request(path=self.path(gift), expected=404)

    def test_stale_versions_and_concurrent_writes_never_overwrite(self):
        gift = self.create()
        for version in (None, True, 0, "1"):
            self.request("PUT", self.path(gift), {"version": version, "description": "x"}, expected=400)
        self.request("PUT", self.path(gift), {"version": 1}, expected=400)
        self.request("PUT", self.path(gift), {"version": 2, "description": "x"}, expected=409)
        key = next(iter(self.store.items))

        def concurrent_edit():
            self.store.items[key]["version"] += 1
            self.store.items[key]["description"] = "Concurrent secret"

        self.store.before_write = concurrent_edit
        self.request("PUT", self.path(gift), {"version": 1, "description": "Lost edit"}, expected=409)
        self.assertEqual(self.store.items[key]["description"], "Concurrent secret")
        self.now = datetime(2026, 12, 2, 6, tzinfo=timezone.utc)
        self.store.before_write = concurrent_edit
        self.request("PATCH", self.path(gift) + "/abrir", expected=409)
        self.assertFalse(self.store.items[key]["abierta"])
        self.store.before_write = concurrent_edit
        self.request("DELETE", self.path(gift), expected=409)
        self.assertIn(key, self.store.items)
        self.assert_hidden(self.request(path=self.path(gift)))

    def test_aws_failures_are_reported_without_exposing_content(self):
        self.handler.cognito.list_users.side_effect = aws_error("ServiceUnavailableException")
        self.request(expected=503)
        self.handler.cognito.list_users.side_effect = None
        with patch.object(self.store, "query", side_effect=aws_error("ProvisionedThroughputExceededException")):
            self.request(expected=503)

    def test_invalid_routes_and_missing_gifts(self):
        gift = self.create()
        self.request(path="/regalos-sorpresa/not-a-uuid", expected=400)
        self.request(path=self.path(gift) + "/unknown", expected=404)
        self.request(path="/other", expected=404)
        self.request("PATCH", self.path(gift), expected=405)
        missing = "/regalos-sorpresa/00000000-0000-0000-0000-000000000000"
        self.request("PATCH", missing + "/abrir", expected=404)
        self.request("PUT", missing, {"version": 1, "description": "x"}, expected=404)


if __name__ == "__main__":
    unittest.main()

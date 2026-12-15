"""Wardrobe behavior using in-memory DynamoDB transactions and S3, never AWS."""
import copy
import importlib.util
import io
import json
import re
import sys
import unittest
import uuid
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.parse import urlencode

from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError
from PIL import Image

from test_weekly_questions_handler import MemoryDynamo, aws_error

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lambdas" / "layers" / "baselayer" / "python"))
HANDLER = ROOT / "lambdas" / "functions" / "WardrobeCRUD" / "handler.py"
DESERIALIZER = TypeDeserializer()


class WardrobeStore(MemoryDynamo):
    @staticmethod
    def matches(condition, item, names=None, values=None):
        if condition is None or condition == "attribute_not_exists(PK)":
            return MemoryDynamo.matches(condition, item, names, values)
        names, values = names or {}, values or {}
        for clause in condition.split(" AND "):
            field, operator, value = re.fullmatch(r"(\S+) (=|>|<=) (\S+)", clause).groups()
            actual, expected = item.get(names.get(field, field)), values[value]
            if operator == "=" and actual != expected:
                return False
            if operator == ">" and (actual is None or actual <= expected):
                return False
            if operator == "<=" and (actual is None or actual > expected):
                return False
        return True

    @staticmethod
    def query_matches(condition, item):
        expression = condition.get_expression()
        values = expression["values"]
        if expression["operator"] == "AND":
            return all(WardrobeStore.query_matches(value, item) for value in values)
        if expression["operator"] == "IN":
            return item.get(values[0].name) in values[1]
        return MemoryDynamo.query_matches(condition, item)

    def query(self, KeyConditionExpression, ExclusiveStartKey=None, Limit=100,
              FilterExpression=None, **kwargs):
        candidates = sorted(
            (copy.deepcopy(item) for item in self.items.values()
             if self.query_matches(KeyConditionExpression, item)
             and (ExclusiveStartKey is None or self.key(item) > self.key(ExclusiveStartKey))),
            key=self.key)
        evaluated = candidates[:Limit]
        result = {"Items": [item for item in evaluated if FilterExpression is None
                            or self.query_matches(FilterExpression, item)]}
        if len(candidates) > len(evaluated):
            result["LastEvaluatedKey"] = {key: evaluated[-1][key] for key in ("PK", "SK")}
        return result

    def scan(self, Limit, FilterExpression, ExclusiveStartKey=None):
        items = sorted((copy.deepcopy(item) for item in self.items.values()
                        if ExclusiveStartKey is None or self.key(item) > self.key(ExclusiveStartKey)),
                       key=self.key)
        evaluated = items[:Limit]
        result = {"Items": [item for item in evaluated if self.query_matches(FilterExpression, item)]}
        if len(items) > len(evaluated):
            result["LastEvaluatedKey"] = {key: evaluated[-1][key] for key in ("PK", "SK")}
        return result

    def transact_write_items(self, TransactItems):
        if self.before_transaction:
            hook, self.before_transaction = self.before_transaction, None
            hook()
        writes, reasons = [], []
        for action in TransactItems:
            operation, detail = next(iter(action.items()))
            decoded = {field: {key: DESERIALIZER.deserialize(value) for key, value in detail[field].items()}
                       for field in ("Item", "Key", "ExpressionAttributeValues") if field in detail}
            key = self.key(decoded.get("Item", decoded.get("Key")))
            old = self.items.get(key, {})
            valid = self.matches(detail.get("ConditionExpression"), old,
                                 detail.get("ExpressionAttributeNames"), decoded.get("ExpressionAttributeValues"))
            reasons.append({"Code": "None" if valid else "ConditionalCheckFailed"})
            if operation == "Put":
                writes.append((key, decoded["Item"]))
            elif operation == "Delete":
                writes.append((key, None))
            else:
                assert operation == "ConditionCheck"
        if any(reason["Code"] != "None" for reason in reasons):
            raise ClientError({"Error": {"Code": "TransactionCanceledException"},
                               "CancellationReasons": reasons}, "TransactWriteItems")
        for key, item in writes:
            if item is None:
                self.items.pop(key, None)
            else:
                self.items[key] = copy.deepcopy(item)
        return {}


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.metadata = {}
        self.signed = []
        self.deleted = []
        self.before_put = None
        self.fail_delete = False

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise aws_error("404")
        return {"ContentLength": len(self.objects[Key]), "Metadata": self.metadata.get(Key, {})}

    def get_object(self, Bucket, Key):
        self.head_object(Bucket, Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, IfNoneMatch, Metadata, **kwargs):
        if self.before_put:
            hook, self.before_put = self.before_put, None
            hook()
        assert IfNoneMatch == "*"
        if Key in self.objects:
            raise aws_error("PreconditionFailed")
        self.objects[Key], self.metadata[Key] = Body, Metadata
        return {}

    def delete_object(self, Bucket, Key):
        if self.fail_delete:
            raise aws_error("ServiceUnavailable")
        self.objects.pop(Key, None)
        self.deleted.append(Key)
        return {}

    def generate_presigned_url(self, operation, Params, ExpiresIn):
        self.signed.append((operation, Params, ExpiresIn))
        return f"https://example.com/temporary/{len(self.signed)}"


def load_handler():
    store, storage, cognito = WardrobeStore(), MemoryS3(), MagicMock()
    resource = MagicMock()
    resource.Table.return_value = store
    cognito.list_users.return_value = {"Users": [
        {"Attributes": [{"Name": "sub", "Value": sub}]} for sub in ("user-1", "user-2")]}
    clients = {"dynamodb": store, "s3": storage, "cognito-idp": cognito}
    with patch("boto3.resource", return_value=resource), patch(
            "boto3.client", side_effect=lambda service, **kwargs: clients[service]):
        spec = importlib.util.spec_from_file_location("wardrobe_test_handler", HANDLER)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    module.TABLE_NAME, module.BUCKET_NAME, module.USER_POOL_ID = "wardrobe", "images", "pool"
    module.ORIGINS = {"https://dates.example"}
    return module, store, storage


class WardrobeTests(unittest.TestCase):
    def setUp(self):
        self.handler, self.store, self.s3 = load_handler()
        self.now = 1800000000
        clock = patch.object(self.handler, "_now", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)

    def request(self, method="GET", path="/armario/prendas", body=None, user="user-1",
                expected=200, key=None, version=None, query=None, headers=None):
        request_headers = dict(headers or {})
        if method in {"POST", "PATCH", "DELETE"}:
            request_headers["Idempotency-Key"] = key or str(uuid.uuid4())
        if version is not None:
            request_headers["If-Match"] = f'"{version}"'
        event = {"requestContext": {"requestId": "req-1", "http": {"method": method},
                                   "authorizer": {"jwt": {"claims": {"sub": user} if user else {}}}},
                 "rawPath": path, "rawQueryString": urlencode(query or {}, doseq=True),
                 "body": json.dumps(body) if body is not None else None, "headers": request_headers}
        response = self.handler.lambda_handler(event, None)
        payload = json.loads(response["body"])
        self.assertEqual(response["statusCode"], expected, payload)
        self.assertEqual(response["headers"]["Cache-Control"], "no-store")
        return payload

    @staticmethod
    def image_bytes(format="JPEG", exif=False):
        output = io.BytesIO()
        image = Image.new("RGB", (640, 400), "blue")
        metadata = Image.Exif()
        if exif:
            metadata[270] = "private-description"
        image.save(output, format=format, exif=metadata)
        return output.getvalue()

    def upload(self, raw=None, content_type="image/jpeg", confirm=True, user="user-1"):
        raw = self.image_bytes() if raw is None else raw
        session = self.request("POST", "/armario/imagenes/subidas",
                               {"contentType": content_type, "sizeBytes": len(raw)},
                               user=user, expected=201)
        record = next(item for item in self.store.items.values() if item.get("id") == session["id"])
        self.s3.objects[self.handler._image_keys(record["PK"], session["id"])[0]] = raw
        if confirm:
            self.request("POST", f"/armario/imagenes/subidas/{session['id']}/confirmar", {}, user=user)
        return session

    def create(self, session=None, **changes):
        session = session or self.upload()
        data = {"name": "Camisa", "category": "upper", "clothingGender": "unisex",
                "sizeLabel": "unitalla", "imageUploadId": session["id"], **changes}
        return self.request("POST", body=data, expected=201)

    @staticmethod
    def path(garment):
        return f"/armario/prendas/{garment['id']}"

    def session(self, identifier):
        return next(item for item in self.store.items.values()
                    if item.get("id") == identifier and item["SK"].startswith("UPLOAD#"))

    def cleanup(self, expected=200):
        if expected != 200:
            with self.assertRaisesRegex(RuntimeError, "no confirmada"):
                self.handler.lambda_handler({"source": "aws.events"}, None)
            return
        response = self.handler.lambda_handler({"source": "aws.events"}, None)
        self.assertEqual(response["statusCode"], expected, response)

    def test_crud_both_members_unitalla_and_version_conflicts(self):
        garment = self.create()
        self.assertEqual(garment["sizeLabel"], "unitalla")
        for user in ("user-1", "user-2"):
            self.assertEqual(self.request(path=self.path(garment), user=user), garment)
        edited = self.request("PATCH", self.path(garment), {"name": "Nueva"},
                              version=1, user="user-2")
        self.assertEqual(edited["version"], 2)
        self.request("PATCH", self.path(garment), {"name": "Obsoleta"}, version=1, expected=409)
        self.request("DELETE", self.path(garment), version=1, expected=409)
        self.request("DELETE", self.path(garment), version=2, user="user-2")
        self.request(path=self.path(garment), expected=404)
        self.assertEqual(self.request()["items"], [])
        self.create(category="accessory", sizeLabel="S")

    def test_filters_or_and_stable_pagination_without_implicit_unisex(self):
        for gender, category in (("masculine", "upper"), ("feminine", "lower"),
                                 ("unisex", "upper"), ("masculine", "accessory")):
            self.create(clothingGender=gender, category=category)
        query = {"clothingGender": ["masculine", "feminine"], "category": "upper,lower", "limit": 1}
        items, cursor = [], None
        while True:
            page = self.request(query={**query, **({"cursor": cursor} if cursor else {})})
            items.extend(page["items"])
            cursor = page["nextCursor"]
            if cursor is None:
                break
        self.assertEqual({item["clothingGender"] for item in items}, {"masculine", "feminine"})
        self.assertEqual([item["id"] for item in items], sorted(item["id"] for item in items))
        all_items = self.request()["items"]
        self.assertEqual(len(all_items), 4)
        first = self.request(query={"limit": 1})
        self.request(query={"cursor": first["nextCursor"], "limit": 2}, expected=400)
        self.request(query={"cursor": "not-base64"}, expected=400)
        for query in ({"limit": 0}, {"limit": 101}, {"category": "invalid"},
                      {"clothingGender": "masculine,"}, {"wardrobeId": "foreign"}):
            self.request(query=query, expected=400)

    def test_validation_forbidden_fields_types_and_sizes(self):
        session = self.upload()
        valid = {"name": "Prenda", "category": "accessory", "clothingGender": "unisex",
                 "sizeLabel": "unitalla", "imageUploadId": session["id"]}
        for updates in ({"id": "client"}, {"wardrobeId": "foreign"}, {"userId": "foreign"},
                        {"imageObjectKey": "foreign/key"}, {"createdAt": "client"},
                        {"version": 1}, {"name": ""}, {"name": "x" * 121},
                        {"category": []}, {"clothingGender": False}, {"sizeLabel": 2},
                        {"sizeSystem": "x" * 25}, {"name": "private\nvalue"}):
            with self.subTest(updates=updates):
                self.request("POST", body={**valid, **updates}, expected=400)
        self.request("POST", body=[], expected=400)
        garment = self.create(session, sizeSystem="EU")
        edited = self.request("PATCH", self.path(garment), {"sizeSystem": None}, version=1)
        self.assertIsNone(edited["sizeSystem"])
        self.request("PATCH", self.path(garment), {}, version=2, expected=400)
        self.request("PATCH", self.path(garment), {"name": "x"}, expected=400)
        for size in (True, 0, -1, 5242881, "123"):
            self.request("POST", "/armario/imagenes/subidas",
                         {"contentType": "image/jpeg", "sizeBytes": size}, expected=400)

    def test_authorization_on_all_image_and_garment_operations(self):
        session, garment = self.upload(), self.create()
        for method, path, body, expected in (
                ("GET", "/armario/prendas", None, 403),
                ("GET", self.path(garment), None, 403),
                ("GET", self.path(garment) + "/imagen", None, 403),
                ("POST", "/armario/imagenes/subidas", {}, 403),
                ("POST", f"/armario/imagenes/subidas/{session['id']}/confirmar", {}, 403),
                ("PATCH", self.path(garment), {}, 403),
                ("DELETE", self.path(garment), {}, 403)):
            self.request(method, path, body, user="outsider", expected=expected, version=1)
        self.request(user=None, expected=401)
        users = self.handler.cognito.list_users.return_value["Users"]
        self.handler.cognito.list_users.return_value = {"Users": users[:1]}
        self.request(expected=503)
        self.handler.cognito.list_users.return_value = {"Users": users + [users[0]]}
        self.request(expected=503)
        self.handler.cognito.list_users.return_value = {"Users": users}
        with patch.object(self.handler, "couple_context", return_value={"pk": "COUPLE#" + "f" * 24}):
            self.request(path=self.path(garment), expected=404)
            self.request(path=self.path(garment) + "/imagen", expected=404)
            self.request("POST", f"/armario/imagenes/subidas/{session['id']}/confirmar", {}, expected=404)
            self.request("POST", body={"name": "x", "sizeLabel": "M", "category": "upper",
                                      "clothingGender": "unisex", "imageUploadId": session["id"]},
                         expected=404)
            self.assertEqual(self.request()["items"], [])

    def test_invalid_missing_unconfirmed_and_occupied_images(self):
        pending = self.upload(confirm=False)
        body = {"name": "x", "sizeLabel": "M", "category": "upper",
                "clothingGender": "unisex", "imageUploadId": pending["id"]}
        self.request("POST", body=body, expected=409)
        bad = self.upload(raw=b"not an image", confirm=False)
        self.request("POST", f"/armario/imagenes/subidas/{bad['id']}/confirmar", {}, expected=400)
        self.assertEqual(self.session(bad["id"])["state"], "PENDING")
        wrong_format = self.upload(raw=self.image_bytes("PNG"), confirm=False)
        self.request("POST", f"/armario/imagenes/subidas/{wrong_format['id']}/confirmar", {}, expected=400)
        missing = self.upload(confirm=False)
        record = self.session(missing["id"])
        self.s3.objects.pop(self.handler._image_keys(record["PK"], missing["id"])[0])
        self.request("POST", f"/armario/imagenes/subidas/{missing['id']}/confirmar", {}, expected=409)
        garment = self.create()
        attached = next(item for item in self.store.items.values()
                        if item.get("garmentId") == garment["id"])
        self.request("POST", body={**body, "imageUploadId": attached["id"]}, expected=409)

    def test_decoding_removes_exif_thumbnail_and_supported_formats(self):
        for format, content_type in (("JPEG", "image/jpeg"), ("PNG", "image/png"), ("WEBP", "image/webp")):
            session = self.upload(self.image_bytes(format, exif=True), content_type)
            record = self.session(session["id"])
            for key in self.handler._image_keys(record["PK"], session["id"])[1:]:
                with Image.open(io.BytesIO(self.s3.objects[key])) as image:
                    self.assertFalse(image.getexif())
                    self.assertEqual(image.format, "JPEG")
                    if key.endswith("-thumb.jpg"):
                        self.assertLessEqual(max(image.size), 320)
        with patch.object(self.handler, "MAX_PIXELS", 10):
            session = self.upload(confirm=False)
            self.request("POST", f"/armario/imagenes/subidas/{session['id']}/confirmar", {}, expected=400)

    def test_authorized_read_renewal_missing_objects_and_cors(self):
        garment = self.create()
        first = self.request(path=self.path(garment) + "/imagen", user="user-2")
        second = self.request(path=self.path(garment) + "/imagen")
        self.assertNotEqual(first["imageUrl"], second["imageUrl"])
        self.assertEqual(second["expiresIn"], 300)
        self.assertEqual(self.s3.signed[-1][0], "get_object")
        self.s3.objects.pop(garment["imageObjectKey"])
        self.request(path=self.path(garment) + "/imagen", expected=503)
        event = {"requestContext": {"http": {"method": "OPTIONS"}},
                 "headers": {"origin": "https://dates.example"}}
        response = self.handler.lambda_handler(event, None)
        self.assertEqual(response["headers"]["Access-Control-Allow-Origin"], "https://dates.example")
        event["headers"]["origin"] = "https://foreign.example"
        self.assertNotIn("Access-Control-Allow-Origin", self.handler.lambda_handler(event, None)["headers"])

    def test_idempotent_creation_confirmation_and_delete(self):
        session = self.upload(confirm=False)
        path = f"/armario/imagenes/subidas/{session['id']}/confirmar"
        confirmed = self.request("POST", path, {}, key="confirm-key")
        self.assertEqual(self.request("POST", path, {}, key="confirm-key", user="user-2"), confirmed)
        self.assertEqual(self.request("POST", path, {}, key="other-confirm-key"), confirmed)
        body = {"name": "x", "sizeLabel": "M", "category": "upper",
                "clothingGender": "unisex", "imageUploadId": session["id"]}
        garment = self.request("POST", body=body, key="create-key", expected=201)
        self.assertEqual(self.request("POST", body=body, key="create-key", expected=201), garment)
        self.request("POST", body={**body, "name": "changed"}, key="create-key", expected=409)
        deleted = self.request("DELETE", self.path(garment), version=1, key="delete-key")
        self.assertEqual(self.request("DELETE", self.path(garment), version=1, key="delete-key"), deleted)

    def test_upload_retry_renews_without_persisting_urls_and_prevents_overwrite(self):
        body = {"contentType": "image/jpeg", "sizeBytes": 100}
        first = self.request("POST", "/armario/imagenes/subidas", body, key="upload-key", expected=201)
        second = self.request("POST", "/armario/imagenes/subidas", body, key="upload-key", expected=201)
        self.assertEqual(first["id"], second["id"])
        self.assertNotEqual(first["uploadUrl"], second["uploadUrl"])
        self.assertEqual(first["headers"]["If-None-Match"], "*")
        self.assertEqual(self.s3.signed[-1][1]["IfNoneMatch"], "*")
        self.assertNotIn("uploadUrl", json.dumps(list(self.store.items.values())))
        self.now += 3601
        self.request("POST", "/armario/imagenes/subidas", body, key="upload-key", expected=409)

    def test_partial_confirmation_failure_retry_and_transaction_timeout(self):
        session = self.upload(confirm=False)
        path = f"/armario/imagenes/subidas/{session['id']}/confirmar"
        with patch.object(self.handler, "_transaction", side_effect=aws_error("ServiceUnavailable")):
            self.request("POST", path, {}, key="confirm-key", expected=503)
        self.assertEqual(self.session(session["id"])["state"], "PENDING")
        self.request("POST", path, {}, key="confirm-key")
        self.assertEqual(self.session(session["id"])["state"], "CONFIRMED")
        transaction = self.store.transact_write_items

        def committed_then_failed(actions):
            transaction(TransactItems=actions)
            raise aws_error("InternalServerError")

        with patch.object(self.handler, "_transaction", side_effect=committed_then_failed):
            self.create(session)

    def test_racing_edits_do_not_overwrite_partner(self):
        garment = self.create()

        def concurrent():
            self.request("PATCH", self.path(garment), {"name": "Partner"}, version=1, user="user-2")

        self.store.before_transaction = concurrent
        self.request("PATCH", self.path(garment), {"name": "Loser"}, version=1, expected=409)
        self.assertEqual(self.request(path=self.path(garment))["name"], "Partner")

    def test_replacement_cleanup_delete_failures_and_unattached_orphans(self):
        old = self.upload()
        garment = self.create(old)
        new = self.upload()
        updated = self.request("PATCH", self.path(garment), {"imageUploadId": new["id"]}, version=1)
        self.assertNotEqual(garment["imageObjectKey"], updated["imageObjectKey"])
        self.assertIn(garment["imageObjectKey"], self.s3.objects)
        self.assertEqual(self.session(old["id"])["state"], "RETIRED")
        self.assertEqual(self.session(new["id"])["state"], "ATTACHED")
        self.cleanup()
        self.assertEqual(self.session(old["id"])["state"], "DELETING")
        self.now += 601
        self.s3.fail_delete = True
        self.cleanup(expected=503)
        self.assertEqual(self.session(old["id"])["state"], "DELETING")
        self.s3.fail_delete = False
        self.cleanup()
        self.assertEqual(self.session(old["id"])["state"], "DELETED")
        self.assertIn(updated["imageObjectKey"], self.s3.objects)
        self.assertNotIn(garment["imageObjectKey"], self.s3.objects)
        orphan = self.upload()
        self.now += 86401
        self.cleanup()
        self.now += 601
        self.cleanup()
        self.assertEqual(self.session(orphan["id"])["state"], "DELETED")
        self.assertEqual(self.session(new["id"])["state"], "ATTACHED")
        self.request("DELETE", self.path(garment), version=2)
        self.cleanup()
        self.now += 601
        self.cleanup()
        self.assertNotIn(updated["imageObjectKey"], self.s3.objects)

    def test_replacement_failure_preserves_previous_image_and_pending_upload_cleanup(self):
        garment = self.create()
        pending = self.upload(confirm=False)
        self.request("PATCH", self.path(garment), {"imageUploadId": pending["id"]},
                     version=1, expected=409)
        self.assertEqual(self.request(path=self.path(garment)), garment)
        self.now += 3601
        self.cleanup()
        self.now += 601
        self.cleanup()
        self.assertEqual(self.session(pending["id"])["state"], "DELETED")
        self.assertIn(garment["imageObjectKey"], self.s3.objects)

    def test_cleanup_racing_confirmation_does_not_leave_late_objects(self):
        session = self.upload(confirm=False)
        record = self.session(session["id"])

        def cleanup_while_confirming():
            self.now += 3601
            self.cleanup()
            self.assertEqual(self.session(session["id"])["state"], "DELETING")

        self.s3.before_put = cleanup_while_confirming
        self.request("POST", f"/armario/imagenes/subidas/{session['id']}/confirmar", {}, expected=409)
        self.assertEqual(self.session(session["id"])["state"], "DELETING")
        self.now += 601
        self.cleanup()
        self.assertTrue(all(key not in self.s3.objects
                            for key in self.handler._image_keys(record["PK"], session["id"])))

    def test_confirm_rejects_size_mismatch_truncated_and_animated_files(self):
        session = self.upload(confirm=False)
        record = self.session(session["id"])
        self.s3.objects[self.handler._image_keys(record["PK"], session["id"])[0]] += b"x"
        self.request("POST", f"/armario/imagenes/subidas/{session['id']}/confirmar", {}, expected=400)
        truncated = self.upload(self.image_bytes()[:50], confirm=False)
        self.request("POST", f"/armario/imagenes/subidas/{truncated['id']}/confirmar", {}, expected=400)
        output = io.BytesIO()
        Image.new("RGB", (20, 20), "blue").save(
            output, format="PNG", save_all=True,
            append_images=[Image.new("RGB", (20, 20), "red")], duration=100)
        animated = self.upload(output.getvalue(), "image/png", confirm=False)
        self.request("POST", f"/armario/imagenes/subidas/{animated['id']}/confirmar", {}, expected=400)

    def test_database_failure_is_not_empty_success_and_logs_do_not_include_private_data(self):
        with patch.object(self.store, "query", side_effect=aws_error("InternalServerError")):
            with self.assertLogs(self.handler.logger, level="ERROR") as logs:
                self.request(expected=503, headers={"Authorization": "private-token"})
        self.assertNotIn("private-token", "".join(logs.output))
        self.assertNotIn("user-1", "".join(logs.output))
        payload = json.loads(logs.records[0].getMessage())
        self.assertEqual(set(payload), {"requestId", "status", "durationMs"})


if __name__ == "__main__":
    unittest.main()

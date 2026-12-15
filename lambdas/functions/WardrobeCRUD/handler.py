"""Couple wardrobe and validated image upload sessions."""
import base64
import binascii
import hashlib
import io
import json
import logging
import os
import re
import time
import uuid
import warnings
from datetime import datetime, timezone
from urllib.parse import parse_qs

import boto3
from boto3.dynamodb.conditions import Attr, Key
from boto3.dynamodb.types import TypeSerializer
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from PIL import Image, ImageOps, UnidentifiedImageError

from common.couples import CoupleError, couple_context
from common.utils import build_response, parse_body

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
TABLE_NAME = os.environ.get("WARDROBE_TABLE_NAME", "")
BUCKET_NAME = os.environ.get("WARDROBE_BUCKET_NAME", "")
USER_POOL_ID = os.environ.get("COGNITO_USER_POOL_ID", "")
ORIGINS = set(os.environ.get("WARDROBE_ALLOWED_ORIGINS", "").split(","))
table = boto3.resource("dynamodb").Table(TABLE_NAME or "WardrobeTable")
db = boto3.client("dynamodb")
cognito = boto3.client("cognito-idp")
s3 = boto3.client("s3", config=Config(signature_version="s3v4"))
serializer = TypeSerializer()
BASE = "/armario"
CATEGORIES = {"upper", "lower", "footwear", "one_piece", "outerwear", "accessory"}
GENDERS = {"masculine", "feminine", "unisex"}
FORMATS = {"image/jpeg": "JPEG", "image/png": "PNG", "image/webp": "WEBP"}
FIELDS = {"name", "category", "clothingGender", "sizeLabel", "sizeSystem"}
PUBLIC = FIELDS | {"id", "wardrobeId", "imageObjectKey", "createdAt", "updatedAt", "version"}
MAX_BYTES = 5 * 1024 * 1024
MAX_PIXELS = 16_000_000
URL_SECONDS = 300


class WardrobeError(ValueError):
    def __init__(self, message, status_code=400):
        super().__init__(message)
        self.status_code = status_code


def _now():
    return int(time.time())


def _timestamp():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode()).hexdigest()


def _headers(event):
    return {key.lower(): value for key, value in (event.get("headers") or {}).items()}


def _body(event, allowed):
    if event.get("isBase64Encoded"):
        try:
            event = {**event, "body": base64.b64decode(event.get("body", ""),
                                                     validate=True).decode("utf-8")}
        except (ValueError, UnicodeError) as exc:
            raise WardrobeError("Body JSON invalido") from exc
    try:
        data = parse_body(event)
    except ValueError as exc:
        raise WardrobeError("Body JSON invalido") from exc
    if not isinstance(data, dict) or set(data) - allowed:
        raise WardrobeError("El body debe ser un objeto con campos permitidos")
    return data


def _id(value):
    if not isinstance(value, str) or not re.fullmatch(
            r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", value):
        raise WardrobeError("Recurso no encontrado", 404)
    return value


def _text(value, field, maximum):
    if not isinstance(value, str):
        raise WardrobeError(f"{field} debe ser texto")
    value = value.strip()
    if not 1 <= len(value) <= maximum or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise WardrobeError(f"{field} debe tener entre 1 y {maximum} caracteres sin controles")
    return value


def _normalize(data):
    result = {
        "name": _text(data.get("name"), "name", 120),
        "sizeLabel": _text(data.get("sizeLabel"), "sizeLabel", 40),
        "sizeSystem": None if data.get("sizeSystem") is None else
        _text(data["sizeSystem"], "sizeSystem", 24),
    }
    for field, values in (("category", CATEGORIES), ("clothingGender", GENDERS)):
        value = data.get(field)
        if not isinstance(value, str) or value not in values:
            raise WardrobeError(f"{field} no valido")
        result[field] = value
    return result


def _key(pk, prefix, identifier):
    return {"PK": pk, "SK": f"{prefix}#{identifier}"}


def _get(key):
    return table.get_item(Key=key, ConsistentRead=True).get("Item")


def _require(pk, prefix, identifier):
    item = _get(_key(pk, prefix, _id(identifier)))
    if item is None:
        raise WardrobeError("Recurso no encontrado", 404)
    return item


def _view(item):
    return {key: item[key] for key in PUBLIC if key in item}


def _marshal(item):
    return {key: serializer.serialize(value) for key, value in item.items()}


def _put(item, condition="attribute_not_exists(PK)", values=None, names=None):
    action = {"TableName": TABLE_NAME, "Item": _marshal(item),
              "ConditionExpression": condition}
    if values:
        action["ExpressionAttributeValues"] = _marshal(values)
    if names:
        action["ExpressionAttributeNames"] = names
    return {"Put": action}


def _state_action(session, state, garment_id=None):
    changed = {**session, "state": state}
    if garment_id:
        changed["garmentId"] = garment_id
    if state == "RETIRED":
        changed["cleanupAt"] = _now()
    condition, values = "#state = :old", {":old": session["state"]}
    if state == "ATTACHED":
        condition += " AND cleanupAt > :now"
        values[":now"] = _now()
    return _put(changed, condition, values, {"#state": "state"})


def _transaction(actions):
    db.transact_write_items(TransactItems=actions)


def _operation(event, pk, method, path, data, build):
    headers = _headers(event)
    key = headers.get("idempotency-key")
    if not isinstance(key, str) or not 1 <= len(key) <= 128 or not re.fullmatch(r"[\x21-\x7e]+", key):
        raise WardrobeError("Idempotency-Key requerido (1-128 caracteres ASCII visibles)")
    operation_key = _key(pk, "IDEMPOTENCY", _hash([path, key]))
    request_hash = _hash([method, path, data, headers.get("if-match")])

    def replay(record):
        if record["requestHash"] != request_hash:
            raise WardrobeError("Idempotency-Key usado con otra solicitud", 409)
        return int(record["statusCode"]), record["result"]

    existing = _get(operation_key)
    if existing:
        return replay(existing)
    actions, status, result = build()
    actions.append(_put({**operation_key, "requestHash": request_hash,
                         "statusCode": status, "result": result}))
    try:
        _transaction(actions)
    except (ClientError, BotoCoreError) as exc:
        # A timeout may follow a committed transaction; only a stored record proves success.
        existing = _get(operation_key)
        if existing:
            return replay(existing)
        if isinstance(exc, ClientError):
            code = exc.response.get("Error", {}).get("Code")
            reasons = {reason.get("Code") for reason in exc.response.get("CancellationReasons", [])}
            if code == "ConditionalCheckFailedException" or (
                    code == "TransactionCanceledException" and reasons - {"None", None}
                    and reasons - {"None", None} <= {"ConditionalCheckFailed", "TransactionConflict"}):
                raise WardrobeError("Conflicto concurrente; consulta el estado y reintenta", 409) from exc
        raise
    return status, result


def _image_keys(pk, identifier):
    root = f"wardrobes/{pk}"
    return (f"wardrobes/staging/{pk}/{identifier}", f"{root}/images/{identifier}.jpg",
            f"{root}/images/{identifier}-thumb.jpg")


def _image_session(pk, identifier):
    session = _require(pk, "UPLOAD", identifier)
    if session["state"] != "CONFIRMED" or session["cleanupAt"] <= _now():
        raise WardrobeError("Imagen no confirmada, vencida o ya asociada", 409)
    for key in _image_keys(pk, identifier)[1:]:
        _head(key, "Imagen confirmada no disponible", 503)
    return session


def _head(key, message, status):
    try:
        return s3.head_object(Bucket=BUCKET_NAME, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            raise WardrobeError(message, status) from exc
        raise


def _upload(pk, data):
    content_type = data.get("contentType")
    size = data.get("sizeBytes")
    if not isinstance(content_type, str) or content_type not in FORMATS:
        raise WardrobeError("contentType debe ser image/jpeg, image/png o image/webp")
    if type(size) is not int or not 1 <= size <= MAX_BYTES:
        raise WardrobeError("sizeBytes debe ser entero entre 1 y 5242880")
    identifier = str(uuid.uuid4())
    session = {**_key(pk, "UPLOAD", identifier), "id": identifier, "state": "PENDING",
               "contentType": content_type, "sizeBytes": size, "cleanupAt": _now() + 3600}
    return [_put(session)], 201, {"id": identifier}


def _upload_permission(pk, result):
    session = _require(pk, "UPLOAD", result["id"])
    now = _now()
    if session["state"] != "PENDING" or session["cleanupAt"] <= now:
        raise WardrobeError("Permiso de subida vencido o ya confirmado", 409)
    expires = min(URL_SECONDS, int(session["cleanupAt"]) - now)
    url = s3.generate_presigned_url("put_object", Params={
        "Bucket": BUCKET_NAME, "Key": _image_keys(pk, session["id"])[0],
        "ContentType": session["contentType"], "IfNoneMatch": "*",
    }, ExpiresIn=expires)
    return {**result, "uploadUrl": url, "method": "PUT",
            "headers": {"Content-Type": session["contentType"], "If-None-Match": "*"},
            "expiresIn": expires}


def _decode(raw, expected_format):
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            with Image.open(io.BytesIO(raw)) as image:
                if image.format != expected_format or getattr(image, "n_frames", 1) != 1:
                    raise WardrobeError("Formato real no valido o imagen animada")
                if image.width * image.height > MAX_PIXELS:
                    raise WardrobeError("La imagen supera 16000000 pixeles")
                image.verify()
            with Image.open(io.BytesIO(raw)) as image:
                image.load()
                oriented = ImageOps.exif_transpose(image)
                # A fresh canvas removes all source metadata, including ICC/EXIF.
                clean = Image.new("RGB", oriented.size, "white")
                rgba = oriented.convert("RGBA")
                clean.paste(rgba, mask=rgba.getchannel("A"))
            full = io.BytesIO()
            clean.save(full, format="JPEG", quality=85)
            clean.thumbnail((320, 320))
            thumb = io.BytesIO()
            clean.save(thumb, format="JPEG", quality=80)
            return full.getvalue(), thumb.getvalue()
    except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError,
            Image.DecompressionBombWarning) as exc:
        if isinstance(exc, WardrobeError):
            raise
        raise WardrobeError("Archivo de imagen invalido") from exc


def _immutable_write(key, raw):
    digest = hashlib.sha256(raw).hexdigest()
    try:
        s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=raw, ContentType="image/jpeg",
                      CacheControl="no-store", Metadata={"sha256": digest}, IfNoneMatch="*")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "PreconditionFailed":
            raise
        if _head(key, "Imagen no disponible", 503).get("Metadata", {}).get("sha256") != digest:
            raise WardrobeError("Conflicto de archivo confirmado", 409) from exc


def _confirm(pk, identifier):
    session = _require(pk, "UPLOAD", identifier)
    result = {"id": identifier, "status": "CONFIRMED"}
    if session["state"] in {"CONFIRMED", "ATTACHED"}:
        for key in _image_keys(pk, identifier)[1:]:
            _head(key, "Imagen confirmada no disponible", 503)
        return [{"ConditionCheck": {
            "TableName": TABLE_NAME, "Key": _marshal(_key(pk, "UPLOAD", identifier)),
            "ConditionExpression": "#state = :old",
            "ExpressionAttributeNames": {"#state": "state"},
            "ExpressionAttributeValues": _marshal({":old": session["state"]}),
        }}], 200, result
    if session["state"] != "PENDING" or session["cleanupAt"] <= _now():
        raise WardrobeError("Subida no disponible para confirmar", 409)
    staging, full_key, thumb_key = _image_keys(pk, identifier)
    head = _head(staging, "Archivo no subido", 409)
    if head["ContentLength"] != session["sizeBytes"] or head["ContentLength"] > MAX_BYTES:
        raise WardrobeError("Tamano del archivo no coincide o supera el limite")
    response = s3.get_object(Bucket=BUCKET_NAME, Key=staging)
    stream = response["Body"]
    try:
        raw = stream.read(MAX_BYTES + 1)
    finally:
        stream.close()
    if len(raw) != session["sizeBytes"]:
        raise WardrobeError("Tamano del archivo no coincide")
    full, thumb = _decode(raw, FORMATS[session["contentType"]])
    _immutable_write(full_key, full)
    _immutable_write(thumb_key, thumb)
    confirmed = {**session, "state": "CONFIRMED", "cleanupAt": _now() + 86400}
    return [_put(confirmed, "#state = :pending AND cleanupAt > :now",
                 {":pending": "PENDING", ":now": _now()}, {"#state": "state"})], 200, result


def _version(event):
    value = _headers(event).get("if-match", "")
    if not isinstance(value, str) or not re.fullmatch(r'"[1-9][0-9]{0,9}"', value):
        raise WardrobeError('If-Match requerido con version entre comillas, por ejemplo "1"')
    return int(value[1:-1])


def _create(pk, data):
    normalized = _normalize(data)
    session = _image_session(pk, data.get("imageUploadId"))
    identifier = str(uuid.uuid4())
    now = _timestamp()
    garment = {**_key(pk, "GARMENT", identifier), **normalized, "id": identifier,
               "wardrobeId": pk, "imageUploadId": session["id"],
               "imageObjectKey": _image_keys(pk, session["id"])[1],
               "createdAt": now, "updatedAt": now, "version": 1}
    return [_put(garment), _state_action(session, "ATTACHED", identifier)], 201, _view(garment)


def _edit(event, pk, identifier, data, delete=False):
    version = _version(event)
    old = _require(pk, "GARMENT", identifier)
    if old["version"] != version:
        raise WardrobeError("La prenda cambio; consulta su version actual", 409)
    old_session = _require(pk, "UPLOAD", old["imageUploadId"])
    if old_session["state"] != "ATTACHED" or old_session.get("garmentId") != identifier:
        raise WardrobeError("Estado de imagen inconsistente", 503)
    names, values = {"#version": "version"}, {":version": version}
    if delete:
        action = {"Delete": {"TableName": TABLE_NAME, "Key": _marshal(_key(pk, "GARMENT", identifier)),
                             "ConditionExpression": "#version = :version",
                             "ExpressionAttributeNames": names,
                             "ExpressionAttributeValues": _marshal(values)}}
        return [action, _state_action(old_session, "RETIRED")], 200, {
            "message": "Prenda eliminada", "id": identifier}
    if not data:
        raise WardrobeError("Incluye al menos un campo editable")
    updated = {**old, **_normalize({**old, **data}),
               "updatedAt": _timestamp(), "version": version + 1}
    actions = []
    if "imageUploadId" in data:
        session = _image_session(pk, data["imageUploadId"])
        updated.update({"imageUploadId": session["id"],
                        "imageObjectKey": _image_keys(pk, session["id"])[1]})
        actions.extend([_state_action(session, "ATTACHED", identifier),
                        _state_action(old_session, "RETIRED")])
    actions.append(_put(updated, "#version = :version", values, names))
    return actions, 200, _view(updated)


def _list(event, pk):
    params = parse_qs(event.get("rawQueryString", ""), keep_blank_values=True)
    if not params:
        params = {key: [value] for key, value in (event.get("queryStringParameters") or {}).items()}
    if set(params) - {"category", "clothingGender", "limit", "cursor"}:
        raise WardrobeError("Filtro no permitido")
    groups = {}
    for field, allowed in (("category", CATEGORIES), ("clothingGender", GENDERS)):
        selected = set(part for value in params.get(field, []) for part in value.split(","))
        if selected - allowed:
            raise WardrobeError(f"Filtro {field} no valido")
        groups[field] = sorted(selected)
    limits = params.get("limit", ["20"])
    if len(limits) != 1 or not re.fullmatch(r"[1-9][0-9]{0,2}", limits[0]) or int(limits[0]) > 100:
        raise WardrobeError("limit debe ser entero entre 1 y 100")
    limit = int(limits[0])
    fingerprint = _hash([pk, groups, limit])
    request = {"KeyConditionExpression": Key("PK").eq(pk) & Key("SK").begins_with("GARMENT#"),
               "ConsistentRead": True, "ScanIndexForward": True, "Limit": limit}
    expression = None
    for field, selected in groups.items():
        if selected:
            clause = Attr(field).is_in(selected)
            expression = clause if expression is None else expression & clause
    if expression is not None:
        request["FilterExpression"] = expression
    cursors = params.get("cursor")
    if cursors is not None:
        try:
            if len(cursors) != 1 or len(cursors[0]) > 2048:
                raise ValueError("cursor")
            token = json.loads(base64.b64decode(cursors[0], altchars=b"-_", validate=True))
            key = token["key"]
            if token["filter"] != fingerprint or set(key) != {"PK", "SK"} or key["PK"] != pk:
                raise ValueError("cursor")
            if not isinstance(key["SK"], str) or not key["SK"].startswith("GARMENT#"):
                raise ValueError("cursor")
            _id(key["SK"][8:])
        except (ValueError, KeyError, TypeError, binascii.Error) as exc:
            raise WardrobeError("cursor no valido para esta consulta") from exc
        request["ExclusiveStartKey"] = key
    page = table.query(**request)
    next_key = page.get("LastEvaluatedKey")
    cursor = base64.urlsafe_b64encode(json.dumps(
        {"key": next_key, "filter": fingerprint}).encode()).decode() if next_key else None
    return 200, {"items": [_view(item) for item in page.get("Items", [])], "nextCursor": cursor}


def _reading(pk, identifier):
    garment = _require(pk, "GARMENT", identifier)
    session = _require(pk, "UPLOAD", garment["imageUploadId"])
    if session["state"] != "ATTACHED" or session.get("garmentId") != identifier:
        raise WardrobeError("Imagen no disponible", 503)
    urls = []
    for key in _image_keys(pk, session["id"])[1:]:
        _head(key, "Imagen no disponible", 503)
        urls.append(s3.generate_presigned_url("get_object", Params={
            "Bucket": BUCKET_NAME, "Key": key}, ExpiresIn=URL_SECONDS))
    return 200, {"imageUrl": urls[0], "thumbnailUrl": urls[1], "expiresIn": URL_SECONDS}


def _route(event):
    method = event.get("requestContext", {}).get("http", {}).get("method", "")
    path = event.get("rawPath", "")
    if method == "OPTIONS":
        return 200, {}
    if not TABLE_NAME or not BUCKET_NAME:
        raise WardrobeError("Armario no configurado", 503)
    pk = couple_context(event, cognito, USER_POOL_ID)["pk"]
    if path == f"{BASE}/prendas":
        if method == "GET":
            return _list(event, pk)
        if method == "POST":
            data = _body(event, FIELDS | {"imageUploadId"})
            return _operation(event, pk, method, path, data, lambda: _create(pk, data))
    if path == f"{BASE}/imagenes/subidas" and method == "POST":
        data = _body(event, {"contentType", "sizeBytes"})
        status, result = _operation(event, pk, method, path, data, lambda: _upload(pk, data))
        return status, _upload_permission(pk, result)
    confirm = re.fullmatch(r"/armario/imagenes/subidas/([^/]+)/confirmar", path)
    if confirm and method == "POST":
        identifier = _id(confirm[1])
        data = _body(event, set())
        return _operation(event, pk, method, path, data, lambda: _confirm(pk, identifier))
    garment = re.fullmatch(r"/armario/prendas/([^/]+)(/imagen)?", path)
    if garment:
        identifier = _id(garment[1])
        if garment[2] and method == "GET":
            return _reading(pk, identifier)
        if not garment[2]:
            if method == "GET":
                return 200, _view(_require(pk, "GARMENT", identifier))
            if method in {"PATCH", "DELETE"}:
                data = _body(event, FIELDS | {"imageUploadId"} if method == "PATCH" else set())
                return _operation(event, pk, method, path, data,
                                  lambda: _edit(event, pk, identifier, data, method == "DELETE"))
    raise WardrobeError("Ruta no encontrada", 404)


def _cleanup():
    checkpoint_key = {"PK": "MAINTENANCE", "SK": "CLEANUP"}
    checkpoint = _get(checkpoint_key) or {"version": 0}
    version = checkpoint["version"]
    request = {"Limit": 100, "FilterExpression": Attr("SK").begins_with("UPLOAD#")}
    if checkpoint.get("cursor"):
        request["ExclusiveStartKey"] = checkpoint["cursor"]
    page = table.scan(**request)
    for session in page.get("Items", []):
        state = session["state"]
        if state in {"PENDING", "CONFIRMED", "RETIRED"} and session["cleanupAt"] <= _now():
            marked = {**session, "state": "DELETING", "cleanupAt": _now() + 600}
            try:
                table.put_item(Item=marked, ConditionExpression="#state = :old AND cleanupAt <= :now",
                               ExpressionAttributeNames={"#state": "state"},
                               ExpressionAttributeValues={":old": state, ":now": _now()})
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                    raise
            # Delay deletion beyond any in-flight confirmation Lambda's lifetime.
            continue
        if state != "DELETING" or session["cleanupAt"] > _now():
            continue
        _id(session["id"])
        if not re.fullmatch(r"COUPLE#[0-9a-f]{24}", session["PK"]):
            raise WardrobeError("Estado de limpieza invalido", 503)
        for key in _image_keys(session["PK"], session["id"]):
            s3.delete_object(Bucket=BUCKET_NAME, Key=key)
        table.put_item(Item={**session, "state": "DELETED"},
                       ConditionExpression="#state = :old",
                       ExpressionAttributeNames={"#state": "state"},
                       ExpressionAttributeValues={":old": "DELETING"})
    saved = {**checkpoint_key, "version": version + 1}
    if page.get("LastEvaluatedKey"):
        saved["cursor"] = page["LastEvaluatedKey"]
    table.put_item(Item=saved,
                   ConditionExpression="attribute_not_exists(PK)" if version == 0 else "#v = :v",
                   **({} if version == 0 else {"ExpressionAttributeNames": {"#v": "version"},
                                               "ExpressionAttributeValues": {":v": version}}))
    return 200, {"message": "Limpieza procesada"}


def lambda_handler(event, context):
    started = time.monotonic()
    status = 500
    scheduled = event.get("source") == "aws.events" and "requestContext" not in event
    try:
        if scheduled:
            status, body = _cleanup()
        else:
            status, body = _route(event)
    except (WardrobeError, CoupleError) as exc:
        status, body = exc.status_code, {"error": str(exc)}
    except (ClientError, BotoCoreError):
        status, body = 503, {"error": "Servicio no disponible; reintenta con la misma clave"}
    except Exception:
        status, body = 500, {"error": "Error interno"}
    response = build_response(status, body)
    response["headers"] = {"Content-Type": "application/json", "Cache-Control": "no-store"}
    origin = _headers(event).get("origin")
    if origin in ORIGINS and origin and origin != "*":
        response["headers"].update({
            "Access-Control-Allow-Origin": origin, "Vary": "Origin",
            "Access-Control-Allow-Methods": "GET,POST,PATCH,DELETE,OPTIONS",
            "Access-Control-Allow-Headers": "Authorization,Content-Type,Idempotency-Key,If-Match",
        })
    logger.log(logging.ERROR if status >= 500 else logging.INFO, json.dumps({
        "requestId": event.get("requestContext", {}).get("requestId") or
        getattr(context, "aws_request_id", None),
        "status": status, "durationMs": round((time.monotonic() - started) * 1000),
    }))
    if scheduled and status != 200:
        raise RuntimeError("Limpieza de armario no confirmada") from None
    return response

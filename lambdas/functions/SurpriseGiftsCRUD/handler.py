"""Shared surprise gifts, with server-side content hiding and scheduled opening."""
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from common.couples import CoupleError, couple_context
from common.utils import build_response, log_event, parse_body, query_all

logger = logging.getLogger()
logger.setLevel(logging.INFO)

TABLE_NAME = os.environ.get("SURPRISE_GIFTS_TABLE_NAME", "SurpriseGiftsTable")
USER_POOL_ID = os.environ.get("COGNITO_USER_POOL_ID", "")
BASE_PATH = "/regalos-sorpresa"
TIME_ZONE = "America/Mexico_City"
LOCAL_ZONE = ZoneInfo(TIME_ZONE)
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)
cognito = boto3.client("cognito-idp")

EDITABLE_FIELDS = {
    "title", "date", "giftType", "description", "imageUrl", "song",
    "giftUrl", "instructions", "hint", "icon",
}
PUBLIC_FIELDS = {
    "id", "title", "date", "giftType", "hint", "icon", "abierta",
    "openedAt", "createdAt", "updatedAt", "createdBy", "updatedBy", "version",
}
CONTENT_FIELDS = {"description", "imageUrl", "song", "giftUrl", "instructions"}


class GiftError(ValueError):
    def __init__(self, message, status_code=400):
        super().__init__(message)
        self.status_code = status_code


def _now():
    return datetime.now(timezone.utc)


def _open_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"\d{2}-\d{2}-\d{4}", value):
        raise GiftError("date debe tener formato dd-mm-yyyy")
    try:
        return datetime.strptime(value, "%d-%m-%Y").replace(tzinfo=LOCAL_ZONE)
    except ValueError as exc:
        raise GiftError("date debe ser una fecha valida") from exc


def _text(value, field, maximum, required=False):
    if not isinstance(value, str):
        raise GiftError(f"{field} debe ser texto")
    value = value.strip()
    if len(value) > maximum or (required and not value):
        raise GiftError(f"{field} debe tener {'entre 1 y' if required else 'hasta'} {maximum} caracteres")
    return value


def _url(value, field, spotify=False):
    value = _text(value, field, 2048)
    if not value:
        return value
    if spotify and re.fullmatch(r"spotify:track:[A-Za-z0-9]+", value):
        return value
    try:
        parsed = urlsplit(value)
        valid = parsed.scheme == "https" and parsed.hostname and not parsed.username and not parsed.password
        parsed.port
    except ValueError as exc:
        raise GiftError(f"{field} debe ser una URL HTTPS valida") from exc
    if not valid or any(character.isspace() or ord(character) < 32 for character in value):
        raise GiftError(f"{field} debe ser una URL HTTPS valida")
    return value


def _normalize(data):
    title = _text(data.get("title", ""), "title", 200, required=True)
    date = data.get("date")
    _open_date(date)
    gift_type = data.get("giftType", "fisico")
    if not isinstance(gift_type, str) or gift_type not in {"fisico", "digital", "aplicacion"}:
        raise GiftError("giftType debe ser fisico, digital o aplicacion")
    song = data.get("song")
    if song is not None:
        if not isinstance(song, dict) or set(song) - {"title", "artista", "link"}:
            raise GiftError("song debe ser un objeto con title, artista y link, o null")
        song = {
            "title": _text(song.get("title", ""), "song.title", 200, required=True),
            "artista": _text(song.get("artista", ""), "song.artista", 200),
            "link": _url(song.get("link", ""), "song.link", spotify=True),
        }
        if not song["link"]:
            raise GiftError("song.link es requerido")
    item = {
        "title": title, "date": date, "giftType": gift_type,
        "description": _text(data.get("description", ""), "description", 5000),
        "imageUrl": _url(data.get("imageUrl", ""), "imageUrl"),
        "song": song,
        "giftUrl": _url(data.get("giftUrl", ""), "giftUrl"),
        "instructions": _text(data.get("instructions", ""), "instructions", 2000),
        "hint": _text(data.get("hint", ""), "hint", 300),
        "icon": _text(data.get("icon", "card_giftcard"), "icon", 80, required=True),
    }
    if not any(item[field] for field in CONTENT_FIELDS):
        raise GiftError("Incluye un mensaje, imagen, cancion, enlace o instrucciones")
    return item


def _body(event, allowed):
    try:
        data = parse_body(event)
    except ValueError as exc:
        raise GiftError(str(exc)) from exc
    if not isinstance(data, dict):
        raise GiftError("El body debe ser un objeto JSON")
    if set(data) - allowed:
        raise GiftError("El body contiene campos no permitidos")
    return data


def _key(ctx, gift_id):
    return {"PK": ctx["pk"], "SK": f"GIFT#{gift_id}"}


def _get(ctx, gift_id):
    item = table.get_item(Key=_key(ctx, gift_id), ConsistentRead=True).get("Item")
    if item is None:
        raise GiftError("Regalo no encontrado", 404)
    return item


def _view(item, now):
    can_open = now >= _open_date(item["date"])
    locked = not can_open or not item["abierta"]
    fields = PUBLIC_FIELDS if locked else PUBLIC_FIELDS | CONTENT_FIELDS
    view = {field: item[field] for field in fields if field in item}
    view.update({"bloqueado": locked, "canOpen": can_open, "timeZone": TIME_ZONE})
    return view


def _save(item, previous=None):
    params = {"Item": item, "ConditionExpression": "attribute_not_exists(PK)"}
    if previous is not None:
        params.update({
            "ConditionExpression": "#version = :version",
            "ExpressionAttributeNames": {"#version": "version"},
            "ExpressionAttributeValues": {":version": previous["version"]},
        })
    table.put_item(**params)


def _create(ctx, data):
    now = _now()
    item = _normalize(data)
    if _open_date(item["date"]) <= now:
        raise GiftError("La fecha de apertura debe ser futura")
    gift_id = str(uuid.uuid4())
    item.update(_key(ctx, gift_id))
    item.update({
        "id": gift_id, "abierta": False, "openedAt": None,
        "createdAt": now.isoformat(), "updatedAt": now.isoformat(),
        "createdBy": ctx["sub"], "updatedBy": ctx["sub"], "version": 1,
    })
    _save(item)
    return build_response(201, _view(item, now))


def _update(ctx, gift_id, data):
    version = data.get("version")
    if type(version) is not int or version < 1:
        raise GiftError("Envia version como entero positivo")
    updates = {key: value for key, value in data.items() if key != "version"}
    if not updates:
        raise GiftError("No hay campos para actualizar")
    previous = _get(ctx, gift_id)
    if previous["version"] != version:
        raise GiftError("El regalo cambio; vuelve a consultarlo", 409)
    now = _now()
    normalized = _normalize({**previous, **updates})
    if normalized["date"] != previous["date"]:
        if previous["abierta"]:
            raise GiftError("No se puede cambiar la fecha de un regalo abierto")
        if _open_date(normalized["date"]) <= now:
            raise GiftError("La nueva fecha de apertura debe ser futura")
    item = {**previous, **normalized, "version": version + 1,
            "updatedAt": now.isoformat(), "updatedBy": ctx["sub"]}
    _save(item, previous)
    return build_response(200, _view(item, now))


def _open(ctx, gift_id):
    previous = _get(ctx, gift_id)
    now = _now()
    if now < _open_date(previous["date"]):
        raise GiftError("El regalo aun no puede abrirse", 403)
    if previous["abierta"]:
        return build_response(200, _view(previous, now))
    item = {**previous, "abierta": True, "openedAt": now.isoformat(),
            "updatedAt": now.isoformat(), "updatedBy": ctx["sub"],
            "version": previous["version"] + 1}
    _save(item, previous)
    return build_response(200, _view(item, now))


def _route(event, ctx, method, path):
    if path == BASE_PATH:
        if method == "POST":
            return _create(ctx, _body(event, EDITABLE_FIELDS))
        if method == "GET":
            items = query_all(
                table, KeyConditionExpression=Key("PK").eq(ctx["pk"]) & Key("SK").begins_with("GIFT#"),
                ConsistentRead=True,
            )
            items.sort(key=lambda item: (_open_date(item["date"]), item["id"]))
            now = _now()
            return build_response(200, [_view(item, now) for item in items])
    elif path.startswith(f"{BASE_PATH}/"):
        parts = path[len(BASE_PATH) + 1:].split("/")
        if len(parts) > 2 or (len(parts) == 2 and parts[1] != "abrir"):
            raise GiftError("Ruta no encontrada", 404)
        try:
            gift_id = str(uuid.UUID(parts[0]))
        except ValueError as exc:
            raise GiftError("Identificador de regalo invalido") from exc
        if parts[0] != gift_id:
            raise GiftError("Identificador de regalo invalido")
        if len(parts) == 2:
            if method == "PATCH":
                _body(event, set())
                return _open(ctx, gift_id)
        elif method == "GET":
            return build_response(200, _view(_get(ctx, gift_id), _now()))
        elif method == "PUT":
            return _update(ctx, gift_id, _body(event, EDITABLE_FIELDS | {"version"}))
        elif method == "DELETE":
            previous = _get(ctx, gift_id)
            table.delete_item(
                Key=_key(ctx, gift_id), ConditionExpression="#version = :version",
                ExpressionAttributeNames={"#version": "version"},
                ExpressionAttributeValues={":version": previous["version"]},
            )
            return build_response(200, {"message": "Regalo eliminado", "id": gift_id})
    else:
        raise GiftError("Ruta no encontrada", 404)
    raise GiftError("Metodo no permitido", 405)


def lambda_handler(event, context):
    method = event.get("requestContext", {}).get("http", {}).get("method", "").upper()
    log_event(logger, "⚪️", "Solicitud SurpriseGiftsCRUD", method=method)
    try:
        ctx = couple_context(event, cognito, USER_POOL_ID)
        response = _route(event, ctx, method, event.get("rawPath", ""))
    except (GiftError, CoupleError) as exc:
        log_event(logger, "🟡", "Solicitud de regalos rechazada", status=exc.status_code)
        response = build_response(exc.status_code, {"error": str(exc)})
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "Unknown")
        log_event(logger, "🔴", "Error AWS en regalos sorpresa", error_code=code)
        if code == "ConditionalCheckFailedException":
            response = build_response(409, {"error": "El regalo cambio; vuelve a consultarlo"})
        else:
            response = build_response(503, {"error": "No fue posible acceder al servicio; vuelve a intentar"})
    response["headers"]["Cache-Control"] = "no-store"
    return response

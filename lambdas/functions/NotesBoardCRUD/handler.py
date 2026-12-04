"""
notesboard_handler.py — CRUD de Notas de Pizarró (Notes Board)
Funcionalidad:
✅ Notas románticas, recuerdos o mensajes personalizados
✅ Captura: mensaje, autor, timestamp
✅ Validación de campos requeridos
✅ UUID autogenerado si no se provee id
✅ Timestamps de auditoría (createdAt, updatedAt)
✅ Paginación en scan
✅ Búsqueda por autor ?author=nombre
✅ Ordenamiento por fecha (más recientes primero)
✅ Batch import (POST con lista)
✅ CORS headers incluidos
"""
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError

from common.utils import build_response, cached_scan_all, get_path_param, log_event, parse_body, scan_all

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.resource("dynamodb")
TABLE_NAME = os.environ.get("NOTESBOARD_TABLE_NAME", "NotesBoardTable")
table = dynamodb.Table(TABLE_NAME)

# ─── Modelo ───────────────────────────────────────────────────────────────────

REQUIRED_FIELDS = {"message", "author"}


# ─── Handler principal ────────────────────────────────────────────────────────

def lambda_handler(event, context):
    method      = event.get("requestContext", {}).get("http", {}).get("method", "")
    raw_path    = event.get("rawPath", "")
    item_id     = get_path_param(event, "id")
    query_params = event.get("queryStringParameters") or {}
    logger.info(json.dumps({
        "level": "⚪️",
        "message": "Solicitud NotesBoardCRUD",
        "method": method,
        "path": raw_path,
        "has_id": bool(item_id),
        "function": getattr(context, "function_name", "unknown")
    }, ensure_ascii=False))

    if method == "OPTIONS":
        logger.info(json.dumps({"level": "🟢", "message": "Preflight CORS NotesBoardCRUD"}, ensure_ascii=False))
        return build_response(200, {})

    try:
        match method:
            case "GET":
                # GET /notesboard/{id} — obtener nota específica
                if item_id:
                    return get_item(item_id)
                # GET /notesboard — obtener todas las notas (con filtros opcionales)
                return get_all_items(query_params)

            case "POST":
                body = parse_body(event)
                if isinstance(body, list):
                    return bulk_create(body)
                return create_item(body)

            case "PUT":
                if not item_id:
                    return build_response(400, {"error": "Se requiere {id} en la ruta"})
                body = parse_body(event)
                return update_item(item_id, body)

            case "DELETE":
                if not item_id:
                    return build_response(400, {"error": "Se requiere {id} en la ruta"})
                return delete_item(item_id)

            case _:
                return build_response(405, {"error": f"Método {method} no permitido"})

    except ValueError as e:
        logger.warning(json.dumps({
            "level": "🟡",
            "message": "Validación fallida en NotesBoardCRUD",
            "error": str(e)
        }, ensure_ascii=False))
        return build_response(400, {"error": str(e)})
    except ClientError as e:
        logger.error(json.dumps({
            "level": "🔴",
            "message": "Error DynamoDB en NotesBoardCRUD",
            "code": e.response.get("Error", {}).get("Code", "Unknown")
        }, ensure_ascii=False))
        return build_response(502, {"error": "Error de base de datos"})
    except Exception:
        logger.exception("🔴 Error inesperado en NotesBoardCRUD")
        return build_response(500, {"error": "Error interno del servidor"})


# ─── CRUD ─────────────────────────────────────────────────────────────────────

def get_item(item_id: str):
    """Obtiene una nota específica por ID."""
    result = table.get_item(Key={"id": item_id})
    if "Item" not in result:
        return build_response(404, {"error": f"Nota '{item_id}' no encontrada"})
    return build_response(200, result["Item"])


def get_all_items(query_params: dict):
    """
    Scan con paginación completa.
    Filtros opcionales:
    - ?author=nombre — filtra por autor
    - ?lastKey=id — para paginación
    """
    params: dict = {}

    # Filtrar por autor si se pasa como parámetro
    if author := query_params.get("author"):
        params["FilterExpression"] = Attr("author").eq(author)

    # Manejar paginación
    if last_key := query_params.get("lastKey"):
        params["ExclusiveStartKey"] = {"id": last_key}

    # Realizar scan
    items = scan_all(table, **params)

    # Ordenar por fecha (más recientes primero)
    items.sort(key=lambda x: x.get("createdAt", ""), reverse=True)

    return build_response(200, {
        "items": items,
        "count": len(items),
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    })


def create_item(data: dict):
    """Crea una nueva nota en la pizarró."""
    _validate(data)
    item = _normalize(data)
    log_event(logger, "🟢", "Nota creada en la pizarró", item_id=item["id"], extra={"author": item["author"]})
    table.put_item(Item=item)
    return build_response(201, {
        "message": "Nota creada con éxito",
        "id": item["id"],
        "createdAt": item["createdAt"]
    })


def bulk_create(items: list):
    """Carga masiva de notas usando batch_writer."""
    created = []
    errors  = []

    with table.batch_writer() as batch:
        for i, item_data in enumerate(items):
            try:
                _validate(item_data)
                item = _normalize(item_data)
                batch.put_item(Item=item)
                created.append(item["id"])
            except ValueError as e:
                errors.append({"index": i, "error": str(e)})

    status = 207 if errors else 201
    return build_response(status, {
        "message": f"{len(created)} notas creadas en la pizarró",
        "created": created,
        "errors":  errors,
    })


def update_item(item_id: str, data: dict):
    """Usa UpdateItem — solo modifica los campos enviados."""
    update_fields = {k: v for k, v in data.items() if k != "id" and k != "createdAt"}
    if not update_fields:
        return build_response(400, {"error": "No hay campos para actualizar"})

    # Agregar timestamp de actualización
    update_fields["updatedAt"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    expr_parts  = []
    expr_values = {}
    expr_names  = {}

    for key, value in update_fields.items():
        safe_key = f"#f_{key}"
        val_key  = f":v_{key}"
        expr_parts.append(f"{safe_key} = {val_key}")
        expr_values[val_key] = value
        expr_names[safe_key] = key

    update_expr = "SET " + ", ".join(expr_parts)

    try:
        table.update_item(
            Key={"id": item_id},
            UpdateExpression=update_expr,
            ExpressionAttributeValues=expr_values,
            ExpressionAttributeNames=expr_names,
            ConditionExpression=Attr("id").exists(),
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return build_response(404, {"error": f"Nota '{item_id}' no encontrada"})
        raise

    log_event(logger, "🔵", "Nota actualizada en la pizarró", item_id=item_id)
    return build_response(200, {"message": "Nota actualizada", "id": item_id})


def delete_item(item_id: str):
    """Elimina una nota de la pizarró."""
    existing = table.get_item(Key={"id": item_id})
    if "Item" not in existing:
        return build_response(404, {"error": f"Nota '{item_id}' no encontrada"})

    table.delete_item(Key={"id": item_id})
    log_event(logger, "🔴", "Nota eliminada de la pizarró", item_id=item_id)
    return build_response(200, {"message": "Nota eliminada con éxito", "id": item_id})


# ─── Validación y Normalización ───────────────────────────────────────────────

def _validate(data: dict):
    """Valida que los campos requeridos estén presentes y sean válidos."""
    missing = REQUIRED_FIELDS - data.keys()
    if missing:
        raise ValueError(f"Campos requeridos faltantes: {missing}")

    if not isinstance(data.get("message"), str) or not data["message"].strip():
        raise ValueError("El campo 'message' (mensaje) no puede estar vacío")

    if not isinstance(data.get("author"), str) or not data["author"].strip():
        raise ValueError("El campo 'author' (autor) no puede estar vacío")

    if len(data.get("message", "").strip()) > 2000:
        raise ValueError("El mensaje no puede exceder 2000 caracteres")


def _normalize(data: dict) -> dict:
    """
    Construye el item completo con valores por defecto.
    
    Estructura final:
    {
        "id": "uuid",                           # Identificador único
        "message": "texto del mensaje",         # Contenido de la nota
        "author": "nombre del autor",           # Quién escribió la nota
        "createdAt": "ISO timestamp",           # Cuándo se creó
        "updatedAt": "ISO timestamp",           # Cuándo se actualizó por última vez
        "emoji": "emoji opcional"               # Emoji decorativo (opcional)
    }
    """
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return {
        "id":        data.get("id") or str(uuid.uuid4()),
        "message":   data["message"].strip(),
        "author":    data["author"].strip(),
        "emoji":     data.get("emoji", "💝").strip() if data.get("emoji") else "💝",
        "createdAt": data.get("createdAt", now),
        "updatedAt": data.get("updatedAt", now),
    }
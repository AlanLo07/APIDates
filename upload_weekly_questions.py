#!/usr/bin/env python3
"""
Script para subir Weekly Questions a DynamoDB a través de API Gateway
Sube 25 preguntas serias + 25 divertidas = 50 total
"""

import requests
import json
import sys
from pathlib import Path

# ═════════════════════════════════════════════════════════════════════════════
# CONFIGURACIÓN
# ═════════════════════════════════════════════════════════════════════════════

# Reemplaza estos valores con tu configuración real
API_ENDPOINT = "https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog"
HEADERS = {
    "Content-Type": "application/json",
    # "Authorization": "Bearer {YOUR_TOKEN}"  # Si lo requiere Cognito
}

SERIAS_FILE = "BODY_UPLOAD_SERIAS.json"
DIVERTIDAS_FILE = "BODY_UPLOAD_DIVERTIDAS.json"

# ═════════════════════════════════════════════════════════════════════════════
# FUNCIONES
# ═════════════════════════════════════════════════════════════════════════════

def load_questions(file_path):
    """Carga preguntas desde archivo JSON"""
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        print(f"❌ Archivo no encontrado: {file_path}")
        return []
    except json.JSONDecodeError as e:
        print(f"❌ Error al parsear JSON: {e}")
        return []


def upload_questions(questions, category_name):
    """Sube preguntas individuales a la API"""
    if not questions:
        print(f"\n⚠️  No hay preguntas para subir en {category_name}")
        return 0, 0

    print(f"\n🚀 Subiendo {len(questions)} preguntas de {category_name}...")
    print("─" * 70)

    success = 0
    failed = 0

    for idx, question in enumerate(questions, 1):
        try:
            response = requests.post(API_ENDPOINT, json=question, headers=HEADERS, timeout=10)

            if response.status_code in [200, 201]:
                success += 1
                status = "✅"
                print(f"{status} [{idx:2d}/{len(questions)}] {question['id'][:8]}... | {question['text'][:45]}...")
            else:
                failed += 1
                status = "❌"
                error_msg = response.text[:50] if response.text else "HTTP " + str(response.status_code)
                print(f"{status} [{idx:2d}/{len(questions)}] Error: {error_msg}")

        except requests.exceptions.ConnectionError:
            failed += 1
            print(f"❌ [{idx:2d}/{len(questions)}] Error de conexión")
        except requests.exceptions.Timeout:
            failed += 1
            print(f"⏱️  [{idx:2d}/{len(questions)}] Timeout")
        except Exception as e:
            failed += 1
            print(f"❌ [{idx:2d}/{len(questions)}] Excepción: {str(e)[:40]}")

    return success, failed


# ═════════════════════════════════════════════════════════════════════════════
# MAIN
# ═════════════════════════════════════════════════════════════════════════════

def main():
    print("\n" + "=" * 70)
    print("📤 CARGADOR DE WEEKLY QUESTIONS A DYNAMODB")
    print("=" * 70)

    # Validar endpoint
    if "{" in API_ENDPOINT:
        print("\n⚠️  ERROR: Debes configurar API_ENDPOINT con tu valor real")
        print(f"   Actual: {API_ENDPOINT}")
        print("   Reemplaza {CitasApi} y {region} con tus valores")
        sys.exit(1)

    # Cargar preguntas
    serias = load_questions(SERIAS_FILE)
    divertidas = load_questions(DIVERTIDAS_FILE)

    if not serias and not divertidas:
        print("❌ No se pudieron cargar las preguntas")
        sys.exit(1)

    # Subir preguntas
    serias_success, serias_failed = upload_questions(serias, "Preguntas Serias")
    divertidas_success, divertidas_failed = upload_questions(divertidas, "Preguntas Divertidas")

    # Resumen
    total_success = serias_success + divertidas_success
    total_failed = serias_failed + divertidas_failed
    total = total_success + total_failed

    print("\n" + "=" * 70)
    print("📊 RESUMEN DE CARGA")
    print("=" * 70)
    print(f"Preguntas Serias:        {serias_success:2d}/{len(serias)} ✅")
    print(f"Preguntas Divertidas:    {divertidas_success:2d}/{len(divertidas)} ✅")
    print("─" * 70)
    print(f"Total Exitosas:          {total_success:2d}/{total} ✅")
    print(f"Total Fallidas:          {total_failed:2d}/{total} ❌")
    print("=" * 70)

    if total_failed == 0:
        print("\n🎉 ¡TODAS LAS PREGUNTAS SE SUBIERON CORRECTAMENTE!")
        return 0
    else:
        print(f"\n⚠️  Se encontraron {total_failed} error(es)")
        return 1


if __name__ == "__main__":
    sys.exit(main())

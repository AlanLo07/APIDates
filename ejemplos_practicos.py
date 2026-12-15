#!/usr/bin/env python3
"""
Ejemplos prácticos de uso del Catálogo de Preguntas Semanales.
Ejecutar cada ejemplo para ver cómo funciona.
"""

import json
from datetime import datetime, timezone
from typing import Dict, List, Any

# ============================================================================
# EJEMPLO 1: Cargar y revisar el catálogo JSON
# ============================================================================

def ejemplo_1_cargar_catalogo():
    """Cargar y revisar el catálogo desde JSON."""
    print("\n" + "="*70)
    print("EJEMPLO 1: Cargar Catálogo desde JSON")
    print("="*70)
    
    with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    
    questions = data["questions"]
    
    print(f"\n✅ Total de preguntas cargadas: {len(questions)}")
    print("\nPrimeras 5 preguntas:")
    print("-" * 70)
    
    for i, q in enumerate(questions[:5], 1):
        print(f"\n{i}. [{q['category']}]")
        print(f"   ID: {q['id']}")
        print(f"   Pregunta: {q['text']}")
        print(f"   Versión: {q['version']}")


# ============================================================================
# EJEMPLO 2: Filtrar por categoría
# ============================================================================

def ejemplo_2_filtrar_por_categoria():
    """Filtrar preguntas por categoría."""
    print("\n" + "="*70)
    print("EJEMPLO 2: Filtrar Preguntas por Categoría")
    print("="*70)
    
    with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    
    questions = data["questions"]
    
    # Contar preguntas por categoría
    categories = {}
    for q in questions:
        cat = q["category"]
        if cat not in categories:
            categories[cat] = []
        categories[cat].append(q)
    
    # Mostrar categoría con más preguntas
    print(f"\nTotal de categorías: {len(categories)}")
    print("\nDistribución de preguntas:")
    print("-" * 70)
    
    for cat in sorted(categories.keys(), key=lambda c: len(categories[c]), reverse=True):
        questions_in_cat = categories[cat]
        print(f"\n{cat}: {len(questions_in_cat)} pregunta(s)")
        for q in questions_in_cat:
            print(f"  • {q['text'][:60]}...")


# ============================================================================
# EJEMPLO 3: Simular selección semanal aleatoria
# ============================================================================

def ejemplo_3_seleccion_aleatoria():
    """Simular la selección aleatoria de pregunta de la semana."""
    print("\n" + "="*70)
    print("EJEMPLO 3: Simular Selección Aleatoria Semanal")
    print("="*70)
    
    import random
    
    with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    
    questions = data["questions"]
    
    print(f"\nTotal de preguntas disponibles: {len(questions)}")
    print("\nSimulando selección para 4 semanas consecutivas:")
    print("-" * 70)
    
    # Simular 4 selecciones aleatorias (sin respetar historial real)
    random.seed(42)  # Para reproducibilidad
    
    for week in range(1, 5):
        selected = random.choice(questions)
        print(f"\nSemana {week}:")
        print(f"  Pregunta: {selected['text']}")
        print(f"  Categoría: {selected['category']}")
        print(f"  ID: {selected['id']}")


# ============================================================================
# EJEMPLO 4: Crear estructura de respuesta
# ============================================================================

def ejemplo_4_estructura_respuesta():
    """Mostrar la estructura de una respuesta de usuario."""
    print("\n" + "="*70)
    print("EJEMPLO 4: Estructura de Respuesta de Usuario")
    print("="*70)
    
    with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    
    # Simular una pregunta presentada con respuestas
    pregunta_id = data["questions"][0]["id"]
    pregunta_texto = data["questions"][0]["text"]
    
    response = {
        "id": pregunta_id,
        "text": pregunta_texto,
        "category": "Momentos Especiales",
        "presented": True,
        "status": "partial",  # 1 de 2 ha respondido
        "answers": {
            "user123": {
                "text": "Cuando viajamos a Cancún el año pasado y vimos el atardecer juntos.",
                "createdAt": "2026-12-07T13:00:00Z",
                "updatedAt": "2026-12-07T13:00:00Z"
            }
            # user456 aún no ha respondido
        },
        "firstPresentedAt": "2026-12-07T10:30:00Z",
        "lastPresentedWeek": "2026-12-07",
        "canAnswer": True,  # Solo para user456
    }
    
    print("\nEstructura de Pregunta con Respuesta:")
    print("-" * 70)
    print(json.dumps(response, indent=2, ensure_ascii=False))


# ============================================================================
# EJEMPLO 5: Estados de pregunta
# ============================================================================

def ejemplo_5_estados_pregunta():
    """Mostrar los diferentes estados de una pregunta."""
    print("\n" + "="*70)
    print("EJEMPLO 5: Estados de Pregunta (Ciclo Completo)")
    print("="*70)
    
    estados = {
        "unseen": {
            "descripcion": "Pregunta nueva, no ha sido presentada",
            "condicion": "No existe history record",
            "puede_responder": False,
        },
        "pending": {
            "descripcion": "Presentada esta semana, nadie ha respondido",
            "condicion": "History existe, 0 respuestas",
            "puede_responder": True,
        },
        "partial": {
            "descripcion": "Una persona ha respondido",
            "condicion": "History existe, 1 respuesta",
            "puede_responder": True,  # Otra persona
        },
        "completed": {
            "descripcion": "Ambas personas han respondido",
            "condicion": "History existe, 2 respuestas",
            "puede_responder": False,
        }
    }
    
    print("\nProgresión de Estados:")
    print("-" * 70)
    
    for status, info in estados.items():
        print(f"\n{status.upper()}")
        print(f"  Descripción: {info['descripcion']}")
        print(f"  Condición: {info['condicion']}")
        print(f"  ¿Puede responder?: {info['puede_responder']}")


# ============================================================================
# EJEMPLO 6: Validaciones
# ============================================================================

def ejemplo_6_validaciones():
    """Mostrar validaciones de datos."""
    print("\n" + "="*70)
    print("EJEMPLO 6: Validaciones de Datos")
    print("="*70)
    
    validaciones = {
        "text": {
            "limite": 1000,
            "mensaje": "Texto de pregunta",
            "ejemplo_valido": "¿Cuál es el momento más feliz?",
            "ejemplo_invalido": "x" * 1001,
        },
        "category": {
            "limite": 60,
            "mensaje": "Categoría",
            "ejemplo_valido": "Amor y Afecto",
            "ejemplo_invalido": "x" * 61,
        },
        "answer": {
            "limite": 5000,
            "mensaje": "Respuesta de usuario",
            "ejemplo_valido": "Mi respuesta es...",
            "ejemplo_invalido": "x" * 5001,
        },
    }
    
    print("\nReglas de Validación:")
    print("-" * 70)
    
    for field, rules in validaciones.items():
        print(f"\n{field.upper()}: Máximo {rules['limite']} caracteres")
        print(f"  Campo: {rules['mensaje']}")
        print(f"  ✅ Válido: {rules['ejemplo_valido'][:50]}...")
        print(f"  ❌ Inválido: Sobrepasa {rules['limite']} caracteres")


# ============================================================================
# EJEMPLO 7: Query parameters
# ============================================================================

def ejemplo_7_query_parameters():
    """Mostrar ejemplos de query parameters."""
    print("\n" + "="*70)
    print("EJEMPLO 7: Query Parameters (Búsqueda y Filtrado)")
    print("="*70)
    
    ejemplos = [
        {
            "operacion": "Listar catálogo",
            "endpoint": "GET /weekly-questions/catalog",
            "params": {"limit": "20"},
            "curl": 'curl -X GET "https://api.example.com/weekly-questions/catalog?limit=20"'
        },
        {
            "operacion": "Filtrar por categoría",
            "endpoint": "GET /weekly-questions/catalog",
            "params": {"category": "Amor y Afecto", "limit": "10"},
            "curl": 'curl -X GET "https://api.example.com/weekly-questions/catalog?category=Amor%20y%20Afecto&limit=10"'
        },
        {
            "operacion": "Listar con estado específico",
            "endpoint": "GET /weekly-questions",
            "params": {"status": "pending", "limit": "20"},
            "curl": 'curl -X GET "https://api.example.com/weekly-questions?status=pending&limit=20"'
        },
        {
            "operacion": "Preguntas pendientes para pareja",
            "endpoint": "GET /weekly-questions",
            "params": {"pendingFor": "partner", "status": "partial"},
            "curl": 'curl -X GET "https://api.example.com/weekly-questions?pendingFor=partner&status=partial"'
        },
    ]
    
    print("\nEjemplos de Query:")
    print("-" * 70)
    
    for i, ex in enumerate(ejemplos, 1):
        print(f"\n{i}. {ex['operacion']}")
        print(f"   Endpoint: {ex['endpoint']}")
        print(f"   Parámetros: {ex['params']}")
        print(f"   Command:\n   {ex['curl']}")


# ============================================================================
# EJEMPLO 8: Flujo completo de CRUD
# ============================================================================

def ejemplo_8_flujo_completo():
    """Mostrar el flujo completo de operaciones CRUD."""
    print("\n" + "="*70)
    print("EJEMPLO 8: Flujo Completo CRUD")
    print("="*70)
    
    flujo = {
        "CREATE": {
            "descripcion": "Crear nueva pregunta en catálogo",
            "endpoint": "POST /weekly-questions/catalog",
            "datos": {
                "text": "Mi nueva pregunta",
                "category": "Mi Categoría"
            },
            "respuesta": {"id": "uuid", "version": 1, "createdAt": "timestamp"}
        },
        "READ": {
            "descripcion": "Obtener pregunta o listar preguntas",
            "endpoint": "GET /weekly-questions/catalog/{id}",
            "datos": None,
            "respuesta": {"id": "uuid", "text": "...", "category": "..."}
        },
        "UPDATE": {
            "descripcion": "Actualizar pregunta en catálogo",
            "endpoint": "PUT /weekly-questions/catalog/{id}",
            "datos": {
                "text": "Texto actualizado",
                "category": "Categoría actualizada",
                "version": 1
            },
            "respuesta": {"id": "uuid", "version": 2, "updatedAt": "timestamp"}
        },
        "ANSWER": {
            "descripcion": "Responder pregunta de la semana",
            "endpoint": "PUT /weekly-questions/{id}/answer",
            "datos": {"text": "Mi respuesta"},
            "respuesta": {"status": "partial", "answers": {"user123": {...}}}
        }
    }
    
    print("\nOperaciones Disponibles:")
    print("-" * 70)
    
    for op, details in flujo.items():
        print(f"\n{op}")
        print(f"  Descripción: {details['descripcion']}")
        print(f"  Endpoint: {details['endpoint']}")
        if details['datos']:
            print(f"  Datos: {json.dumps(details['datos'], indent=4)}")


# ============================================================================
# EJEMPLO 9: Estadísticas del catálogo
# ============================================================================

def ejemplo_9_estadisticas():
    """Calcular y mostrar estadísticas del catálogo."""
    print("\n" + "="*70)
    print("EJEMPLO 9: Estadísticas del Catálogo")
    print("="*70)
    
    with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    
    questions = data["questions"]
    
    # Calcular estadísticas
    total = len(questions)
    categories = set(q["category"] for q in questions)
    avg_length = sum(len(q["text"]) for q in questions) / total if total > 0 else 0
    min_length = min(len(q["text"]) for q in questions) if questions else 0
    max_length = max(len(q["text"]) for q in questions) if questions else 0
    
    # Por categoría
    category_counts = {}
    for q in questions:
        cat = q["category"]
        category_counts[cat] = category_counts.get(cat, 0) + 1
    
    print("\nEstadísticas Generales:")
    print("-" * 70)
    print(f"Total de preguntas: {total}")
    print(f"Total de categorías: {len(categories)}")
    print(f"Promedio de caracteres: {avg_length:.1f}")
    print(f"Mínimo de caracteres: {min_length}")
    print(f"Máximo de caracteres: {max_length}")
    
    print("\nDistribución por Categoría (Top 10):")
    print("-" * 70)
    
    for cat, count in sorted(category_counts.items(), key=lambda x: x[1], reverse=True)[:10]:
        print(f"{cat:30s}: {'█' * count} {count}")


# ============================================================================
# EJEMPLO 10: Integración con API
# ============================================================================

def ejemplo_10_integracion_api():
    """Mostrar ejemplos de integración con API."""
    print("\n" + "="*70)
    print("EJEMPLO 10: Integración con API (Ejemplos de Código)")
    print("="*70)
    
    code_examples = {
        "Python - Listar catálogo": '''
import boto3
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table("WeeklyQuestionsTable")
response = table.query(
    KeyConditionExpression=boto3.dynamodb.conditions.Key("PK").eq("CATALOG")
)
print(f"Total: {response['Count']} preguntas")
''',
        "cURL - Obtener pregunta actual": '''
curl -X GET https://api.example.com/weekly-questions/current \\
  -H "Authorization: Bearer <token>"
''',
        "JavaScript - Responder pregunta": '''
const response = await fetch(
  `/weekly-questions/{questionId}/answer`,
  {
    method: "PUT",
    headers: {
      "Content-Type": "application/json",
      "Authorization": `Bearer ${token}`
    },
    body: JSON.stringify({ text: "Mi respuesta" })
  }
);
''',
    }
    
    print("\nEjemplos de Código:")
    print("-" * 70)
    
    for titulo, code in code_examples.items():
        print(f"\n{titulo}")
        print(code)


# ============================================================================
# EJECUTOR PRINCIPAL
# ============================================================================

if __name__ == "__main__":
    print("\n")
    print("╔" + "="*68 + "╗")
    print("║" + " "*68 + "║")
    print("║" + "  EJEMPLOS PRÁCTICOS - CATÁLOGO DE PREGUNTAS SEMANALES".center(68) + "║")
    print("║" + " "*68 + "║")
    print("╚" + "="*68 + "╝")
    
    ejemplos = [
        ("1", "Cargar catálogo desde JSON", ejemplo_1_cargar_catalogo),
        ("2", "Filtrar por categoría", ejemplo_2_filtrar_por_categoria),
        ("3", "Simular selección aleatoria", ejemplo_3_seleccion_aleatoria),
        ("4", "Estructura de respuesta", ejemplo_4_estructura_respuesta),
        ("5", "Estados de pregunta", ejemplo_5_estados_pregunta),
        ("6", "Validaciones", ejemplo_6_validaciones),
        ("7", "Query parameters", ejemplo_7_query_parameters),
        ("8", "Flujo CRUD completo", ejemplo_8_flujo_completo),
        ("9", "Estadísticas del catálogo", ejemplo_9_estadisticas),
        ("10", "Integración con API", ejemplo_10_integracion_api),
    ]
    
    print("\nEjemplos disponibles:")
    for num, desc, _ in ejemplos:
        print(f"  {num}. {desc}")
    
    while True:
        try:
            choice = input("\n¿Qué ejemplo deseas ejecutar? (1-10, 0 para salir): ").strip()
            
            if choice == "0":
                print("\n¡Hasta pronto! 👋\n")
                break
            
            if choice not in [num for num, _, _ in ejemplos]:
                print("❌ Opción inválida. Intenta de nuevo.")
                continue
            
            # Ejecutar el ejemplo seleccionado
            for num, desc, func in ejemplos:
                if num == choice:
                    func()
                    break
        
        except KeyboardInterrupt:
            print("\n\n¡Hasta pronto! 👋\n")
            break
        except FileNotFoundError as e:
            print(f"❌ Error: {e}")
            print("Asegúrate de estar en el directorio correcto.\n")
            break
        except Exception as e:
            print(f"❌ Error: {e}\n")

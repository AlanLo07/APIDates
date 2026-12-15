#!/usr/bin/env python3
"""
Script para combinar catálogos de preguntas normales y divertidas.
Crea un catálogo mixto o permite cambiar entre modos.
"""
import json
import uuid
from datetime import datetime, timezone
from typing import List, Dict, Any

def merge_catalogs():
    """Combinar catálogos normales y divertidos."""
    print("\n📚 Combinando Catálogos...\n")
    
    # Cargar catálogos
    with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
        normal = json.load(f)
    
    with open("weekly_questions_funny.json", "r", encoding="utf-8") as f:
        funny = json.load(f)
    
    # Combinar
    all_questions = normal["questions"] + funny["funny_questions"]
    
    # Crear catálogo combinado
    combined = {"questions": all_questions}
    
    # Guardar
    with open("weekly_questions_combined.json", "w", encoding="utf-8") as f:
        json.dump(combined, f, indent=2, ensure_ascii=False)
    
    print(f"✅ Catálogo combinado creado!")
    print(f"   • Preguntas normales: {len(normal['questions'])}")
    print(f"   • Preguntas divertidas: {len(funny['funny_questions'])}")
    print(f"   • Total: {len(all_questions)}")
    print(f"   • Archivo: weekly_questions_combined.json\n")
    
    return combined

def create_separated_catalogs():
    """Crear catálogos separados (normal vs divertido)."""
    print("\n📚 Creando Catálogos Separados...\n")
    
    # Cargar ambos
    with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
        normal = json.load(f)
    
    with open("weekly_questions_funny.json", "r", encoding="utf-8") as f:
        funny = json.load(f)
    
    # Normal está bien
    with open("weekly_questions_normal.json", "w", encoding="utf-8") as f:
        json.dump(normal, f, indent=2, ensure_ascii=False)
    
    # Funny
    with open("weekly_questions_divertidas.json", "w", encoding="utf-8") as f:
        json.dump(funny, f, indent=2, ensure_ascii=False)
    
    print(f"✅ Catálogos separados creados!")
    print(f"   • weekly_questions_normal.json ({len(normal['questions'])} preguntas)")
    print(f"   • weekly_questions_divertidas.json ({len(funny['funny_questions'])} preguntas)\n")

def print_funny_questions_summary():
    """Imprimir resumen de preguntas divertidas."""
    with open("weekly_questions_funny.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    
    questions = data["funny_questions"]
    
    # Agrupar por categoría
    categories = {}
    for q in questions:
        cat = q["category"]
        if cat not in categories:
            categories[cat] = []
        categories[cat].append(q)
    
    print("\n" + "="*70)
    print("🎉 PREGUNTAS DIVERTIDAS Y ABSURDAS")
    print("="*70)
    print(f"\n📊 Total: {len(questions)} preguntas en {len(categories)} categorías\n")
    
    for cat in sorted(categories.keys()):
        questions_in_cat = categories[cat]
        print(f"\n🎭 {cat} ({len(questions_in_cat)})")
        print("-" * 70)
        for i, q in enumerate(questions_in_cat, 1):
            print(f"\n{i}. {q['text']}")

def create_batch_insert_funny():
    """Crear archivo batch para inserción de preguntas divertidas."""
    with open("weekly_questions_funny.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    
    questions = data["funny_questions"]
    
    batch = {
        "WeeklyQuestionsTable": [
            {
                "PutRequest": {
                    "Item": {
                        "PK": {"S": "CATALOG"},
                        "SK": {"S": f"QUESTION#{q['id']}"},
                        "id": {"S": q["id"]},
                        "text": {"S": q["text"]},
                        "category": {"S": q["category"]},
                        "version": {"N": "1"},
                        "createdAt": {"S": q["createdAt"]},
                        "updatedAt": {"S": q["updatedAt"]},
                        "createdBy": {"S": q["createdBy"]},
                        "updatedBy": {"S": q["updatedBy"]},
                    }
                }
            }
            for q in questions
        ]
    }
    
    with open("batch_insert_funny_questions.json", "w", encoding="utf-8") as f:
        json.dump(batch, f, indent=2, ensure_ascii=False)
    
    print("\n✅ Archivo batch creado!")
    print(f"   • batch_insert_funny_questions.json")
    print(f"   • {len(questions)} preguntas divertidas\n")

if __name__ == "__main__":
    import sys
    
    print("\n" + "="*70)
    print("🎉 HERRAMIENTA DE CATÁLOGOS DE PREGUNTAS")
    print("="*70)
    
    if len(sys.argv) < 2:
        print("\nOpciones disponibles:")
        print("  1. python merge_catalogs.py combined    - Crear catálogo combinado")
        print("  2. python merge_catalogs.py separate    - Crear catálogos separados")
        print("  3. python merge_catalogs.py preview     - Ver preguntas divertidas")
        print("  4. python merge_catalogs.py batch       - Crear archivo batch para divertidas")
        sys.exit(1)
    
    command = sys.argv[1]
    
    try:
        if command == "combined":
            merge_catalogs()
        elif command == "separate":
            create_separated_catalogs()
        elif command == "preview":
            print_funny_questions_summary()
        elif command == "batch":
            create_batch_insert_funny()
        else:
            print(f"❌ Comando desconocido: {command}")
            sys.exit(1)
    
    except FileNotFoundError as e:
        print(f"❌ Error: {e}")
        print("Asegúrate de estar en el directorio correcto.\n")
    except Exception as e:
        print(f"❌ Error: {e}\n")

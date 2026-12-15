#!/usr/bin/env python3
"""Insert weekly questions catalog into DynamoDB."""
import json
import boto3
from datetime import datetime, timezone
from botocore.exceptions import ClientError

# Configuration
REGION = "us-east-1"  # Change as needed
TABLE_NAME = "WeeklyQuestionsTable"
QUESTIONS_FILE = "weekly_questions_catalog.json"

# Initialize DynamoDB
dynamodb = boto3.resource("dynamodb", region_name=REGION)
table = dynamodb.Table(TABLE_NAME)

def insert_questions():
    """Load and insert questions into DynamoDB."""
    print(f"📖 Cargando preguntas desde {QUESTIONS_FILE}...")
    
    with open(QUESTIONS_FILE, 'r', encoding='utf-8') as f:
        data = json.load(f)
    
    questions = data.get("questions", [])
    print(f"✅ Se encontraron {len(questions)} preguntas\n")
    
    successful = 0
    failed = 0
    
    for idx, question in enumerate(questions, 1):
        try:
            # Format item for DynamoDB
            item = {
                "PK": "CATALOG",
                "SK": f"QUESTION#{question['id']}",
                "id": question["id"],
                "text": question["text"],
                "category": question["category"],
                "version": question["version"],
                "createdAt": question["createdAt"],
                "updatedAt": question["updatedAt"],
                "createdBy": question["createdBy"],
                "updatedBy": question["updatedBy"],
            }
            
            # Insert into DynamoDB
            table.put_item(Item=item)
            print(f"✓ [{idx:2d}] Insertado: {question['category']:25s} - {question['text'][:50]}")
            successful += 1
            
        except ClientError as e:
            print(f"✗ [{idx:2d}] Error: {str(e)}")
            failed += 1
        except Exception as e:
            print(f"✗ [{idx:2d}] Error inesperado: {str(e)}")
            failed += 1
    
    print(f"\n📊 Resultado final:")
    print(f"   ✅ Exitosas:  {successful}")
    print(f"   ❌ Fallidas:   {failed}")
    print(f"   📈 Total:     {successful + failed}")
    
    return successful, failed

if __name__ == "__main__":
    try:
        successful, failed = insert_questions()
        if failed == 0:
            print("\n🎉 ¡Todas las preguntas fueron insertadas exitosamente!")
        else:
            print(f"\n⚠️  {failed} preguntas fallaron. Revisa los errores arriba.")
    except FileNotFoundError:
        print(f"❌ Error: No se encontró el archivo {QUESTIONS_FILE}")
    except Exception as e:
        print(f"❌ Error fatal: {str(e)}")

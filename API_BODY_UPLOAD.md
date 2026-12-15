# 📤 API Body para Subir Weekly Questions

## 🎯 Endpoint
```
POST https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog
```

---

## 📌 Opción 1: Subir UNA Pregunta Seria

### Body (JSON)
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "text": "¿Cuál es el momento más feliz que hemos compartido juntos hasta ahora?",
  "category": "Momentos Especiales",
  "version": 1,
  "createdAt": "2026-12-01T10:00:00Z",
  "updatedAt": "2026-12-01T10:00:00Z",
  "createdBy": "admin",
  "updatedBy": "admin"
}
```

### cURL
```bash
curl -X POST https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog \
  -H "Content-Type: application/json" \
  -d '{
    "id": "550e8400-e29b-41d4-a716-446655440001",
    "text": "¿Cuál es el momento más feliz que hemos compartido juntos hasta ahora?",
    "category": "Momentos Especiales",
    "version": 1,
    "createdAt": "2026-12-01T10:00:00Z",
    "updatedAt": "2026-12-01T10:00:00Z",
    "createdBy": "admin",
    "updatedBy": "admin"
  }'
```

---

## 🎪 Opción 2: Subir UNA Pregunta Divertida

### Body (JSON)
```json
{
  "id": "666e8400-e29b-41d4-a716-446655550001",
  "text": "Si tuvieras que elegir entre yo y una pizza gigante, ¿cuántas rodajas debería tener para ganarte?",
  "category": "Absurdo y Diversión",
  "version": 1,
  "createdAt": "2026-12-07T13:00:00Z",
  "updatedAt": "2026-12-07T13:00:00Z",
  "createdBy": "admin",
  "updatedBy": "admin"
}
```

### cURL
```bash
curl -X POST https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog \
  -H "Content-Type: application/json" \
  -d '{
    "id": "666e8400-e29b-41d4-a716-446655550001",
    "text": "Si tuvieras que elegir entre yo y una pizza gigante, ¿cuántas rodajas debería tener para ganarte?",
    "category": "Absurdo y Diversión",
    "version": 1,
    "createdAt": "2026-12-07T13:00:00Z",
    "updatedAt": "2026-12-07T13:00:00Z",
    "createdBy": "admin",
    "updatedBy": "admin"
  }'
```

---

## 📚 Opción 3: Script Python para Subir Todas (25 Serias)

```python
import requests
import json

# Configuración
API_ENDPOINT = "https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog"
HEADERS = {"Content-Type": "application/json"}

# Cargar preguntas
with open("weekly_questions_catalog.json", "r", encoding="utf-8") as f:
    data = json.load(f)

# Subir cada pregunta
for question in data["questions"]:
    response = requests.post(API_ENDPOINT, json=question, headers=HEADERS)
    if response.status_code == 200:
        print(f"✅ Pregunta {question['id']} subida correctamente")
    else:
        print(f"❌ Error al subir {question['id']}: {response.text}")
```

---

## 🎪 Opción 4: Script Python para Subir Todas (25 Divertidas)

```python
import requests
import json

# Configuración
API_ENDPOINT = "https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog"
HEADERS = {"Content-Type": "application/json"}

# Cargar preguntas
with open("weekly_questions_funny.json", "r", encoding="utf-8") as f:
    data = json.load(f)

# Subir cada pregunta
for question in data["funny_questions"]:
    response = requests.post(API_ENDPOINT, json=question, headers=HEADERS)
    if response.status_code == 200:
        print(f"✅ Pregunta {question['id']} subida correctamente")
    else:
        print(f"❌ Error al subir {question['id']}: {response.text}")
```

---

## 🚀 Opción 5: Script Python para Subir TODO (25 Serias + 25 Divertidas)

```python
import requests
import json

# Configuración
API_ENDPOINT = "https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog"
HEADERS = {"Content-Type": "application/json"}

def upload_questions(file_name, section_key):
    """Sube todas las preguntas de un archivo JSON"""
    with open(file_name, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    questions = data.get(section_key, [])
    total = len(questions)
    success = 0
    
    print(f"\n📤 Subiendo {total} preguntas de {file_name}...")
    
    for idx, question in enumerate(questions, 1):
        try:
            response = requests.post(API_ENDPOINT, json=question, headers=HEADERS)
            if response.status_code in [200, 201]:
                success += 1
                print(f"  ✅ [{idx}/{total}] {question['id']}")
            else:
                print(f"  ❌ [{idx}/{total}] Error: {response.status_code}")
        except Exception as e:
            print(f"  ⚠️  [{idx}/{total}] Excepción: {str(e)}")
    
    return success, total

# Ejecutar
print("🚀 Iniciando carga de preguntas semanales...")

# Subir preguntas serias
serias_success, serias_total = upload_questions("weekly_questions_catalog.json", "questions")

# Subir preguntas divertidas
funny_success, funny_total = upload_questions("weekly_questions_funny.json", "funny_questions")

# Resumen
print("\n" + "="*60)
print("📊 RESUMEN DE CARGA")
print("="*60)
print(f"Preguntas Serias: {serias_success}/{serias_total} ✅")
print(f"Preguntas Divertidas: {funny_success}/{funny_total} ✅")
print(f"Total: {serias_success + funny_success}/{serias_total + funny_total}")
print("="*60)
```

---

## ⚙️ Opción 6: AWS CLI (Batch Insert)

```bash
# Para subir usando AWS CLI batch-write-item
aws dynamodb batch-write-item \
  --request-items file://batch_insert_questions.json \
  --region us-east-1
```

---

## 🔄 Todas las 50 Preguntas - Body Completo (Combinadas)

```json
{
  "questions": [
    // ===== 25 PREGUNTAS SERIAS =====
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "text": "¿Cuál es el momento más feliz que hemos compartido juntos hasta ahora?",
      "category": "Momentos Especiales",
      "version": 1,
      "createdAt": "2026-12-01T10:00:00Z",
      "updatedAt": "2026-12-01T10:00:00Z",
      "createdBy": "admin",
      "updatedBy": "admin"
    },
    {
      "id": "550e8400-e29b-41d4-a716-446655440002",
      "text": "¿Qué cosa pequeña que hago te hace sentir amado/a?",
      "category": "Amor y Afecto",
      "version": 1,
      "createdAt": "2026-12-01T10:00:00Z",
      "updatedAt": "2026-12-01T10:00:00Z",
      "createdBy": "admin",
      "updatedBy": "admin"
    },
    {
      "id": "550e8400-e29b-41d4-a716-446655440003",
      "text": "¿En qué aspecto crees que hemos crecido como pareja?",
      "category": "Relación",
      "version": 1,
      "createdAt": "2026-12-01T10:00:00Z",
      "updatedAt": "2026-12-01T10:00:00Z",
      "createdBy": "admin",
      "updatedBy": "admin"
    },
    {
      "id": "550e8400-e29b-41d4-a716-446655440004",
      "text": "¿Cuál fue el primer detalle que notaste de mí que te gustó?",
      "category": "Principios",
      "version": 1,
      "createdAt": "2026-12-01T10:00:00Z",
      "updatedAt": "2026-12-01T10:00:00Z",
      "createdBy": "admin",
      "updatedBy": "admin"
    },
    {
      "id": "550e8400-e29b-41d4-a716-446655440005",
      "text": "¿Qué sueño o meta compartida te emociona más lograr conmigo?",
      "category": "Futuro",
      "version": 1,
      "createdAt": "2026-12-01T10:00:00Z",
      "updatedAt": "2026-12-01T10:00:00Z",
      "createdBy": "admin",
      "updatedBy": "admin"
    },
    // ... (continúan las 20 preguntas serias restantes)
    
    // ===== 25 PREGUNTAS DIVERTIDAS =====
    {
      "id": "666e8400-e29b-41d4-a716-446655550001",
      "text": "Si tuvieras que elegir entre yo y una pizza gigante, ¿cuántas rodajas debería tener para ganarte?",
      "category": "Absurdo y Diversión",
      "version": 1,
      "createdAt": "2026-12-07T13:00:00Z",
      "updatedAt": "2026-12-07T13:00:00Z",
      "createdBy": "admin",
      "updatedBy": "admin"
    },
    {
      "id": "666e8400-e29b-41d4-a716-446655550002",
      "text": "¿Cuál es tu superpoder secreto que solo yo conozco?",
      "category": "Absurdo y Diversión",
      "version": 1,
      "createdAt": "2026-12-07T13:00:00Z",
      "updatedAt": "2026-12-07T13:00:00Z",
      "createdBy": "admin",
      "updatedBy": "admin"
    },
    // ... (continúan las 23 preguntas divertidas restantes)
  ]
}
```

---

## 📋 Estructura del Body (Por Pregunta)

| Campo | Tipo | Obligatorio | Ejemplo |
|-------|------|-------------|---------|
| `id` | UUID v4 | ✅ | `550e8400-e29b-41d4-a716-446655440001` |
| `text` | String (max 1000) | ✅ | `"¿Cuál es el momento más feliz..."` |
| `category` | String (max 60) | ✅ | `"Momentos Especiales"` |
| `version` | Integer | ✅ | `1` |
| `createdAt` | ISO 8601 | ✅ | `"2026-12-01T10:00:00Z"` |
| `updatedAt` | ISO 8601 | ✅ | `"2026-12-01T10:00:00Z"` |
| `createdBy` | String | ✅ | `"admin"` |
| `updatedBy` | String | ✅ | `"admin"` |

---

## 🔐 Headers Requeridos

```
Content-Type: application/json
Authorization: Bearer {YOUR_TOKEN} (si lo requiere Cognito)
```

---

## ✅ Respuesta Exitosa

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "message": "Pregunta creada exitosamente",
  "status": "success"
}
```

---

## ❌ Error Común

```json
{
  "error": "Invalid request",
  "message": "Missing required field: text",
  "status": "error"
}
```

---

## 🚀 Resumen Rápido

| Opción | Uso | Complejidad | Recomendado |
|--------|-----|-------------|------------|
| Opción 1 | Subir 1 pregunta seria | Muy Simple | ✅ Para testing |
| Opción 2 | Subir 1 pregunta divertida | Muy Simple | ✅ Para testing |
| Opción 3 | Subir 25 preguntas serias | Simple | ✅ Recomendado |
| Opción 4 | Subir 25 preguntas divertidas | Simple | ✅ Recomendado |
| Opción 5 | Subir 50 (serias + divertidas) | Moderada | ⭐ Mejor |
| Opción 6 | Batch Insert AWS CLI | Avanzada | ⭐ Más rápido |

---

## 📱 Ejemplo con Postman

1. **Method**: `POST`
2. **URL**: `https://{CitasApi}.execute-api.{region}.amazonaws.com/weekly-questions/catalog`
3. **Headers**:
   ```
   Content-Type: application/json
   ```
4. **Body** (raw JSON):
   ```json
   {
     "id": "550e8400-e29b-41d4-a716-446655440001",
     "text": "¿Cuál es el momento más feliz que hemos compartido juntos hasta ahora?",
     "category": "Momentos Especiales",
     "version": 1,
     "createdAt": "2026-12-01T10:00:00Z",
     "updatedAt": "2026-12-01T10:00:00Z",
     "createdBy": "admin",
     "updatedBy": "admin"
   }
   ```
5. **Click**: `Send`

---

## 💡 Próximos Pasos

1. Reemplaza `{CitasApi}` y `{region}` con tus valores reales
2. Elige la opción que mejor se adapte a tu caso
3. Ejecuta la carga
4. Verifica en DynamoDB que las preguntas se hayan guardado

**¡Listo para subir tus preguntas! 🚀**

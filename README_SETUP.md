# 📚 Catálogo de Preguntas Semanales - Setup Guide

## 📋 Archivos Creados

Este paquete contiene todos los recursos necesarios para configurar un catálogo diverso de **25 preguntas semanales** en DynamoDB:

### 1. **weekly_questions_catalog.json**
   - Contiene todas las 25 preguntas en formato JSON estándar
   - Ideal para revisar, editar o migrar datos
   - Estructura: `{ questions: [...] }`

### 2. **batch_insert_questions.json**
   - Formato nativo de DynamoDB (con tipos de datos especificados)
   - Listo para usar con AWS CLI `batch-write-item`
   - Estructura: RequestItems para BatchWriteItem

### 3. **insert_weekly_questions.py**
   - Script Python para insertar preguntas automáticamente
   - Requiere boto3 y AWS credentials
   - Proporciona feedback visual de cada inserción

### 4. **WEEKLY_QUESTIONS_GUIDE.md**
   - Documentación completa de uso
   - Ejemplos de todas las operaciones CRUD
   - Estructura de datos en DynamoDB

---

## 🚀 Métodos de Inserción

### **Método 1: Script Python (Recomendado)**

#### Requisitos:
```bash
pip install boto3
```

#### Configuración:
1. Asegurate de tener AWS credentials configuradas:
   ```bash
   aws configure
   # O establece las variables de entorno:
   # AWS_ACCESS_KEY_ID
   # AWS_SECRET_ACCESS_KEY
   # AWS_DEFAULT_REGION
   ```

2. Verifica que el nombre de la tabla sea correcto en `insert_weekly_questions.py`:
   ```python
   TABLE_NAME = "WeeklyQuestionsTable"  # Ajusta según tu entorno
   REGION = "us-east-1"                # Ajusta según tu región
   ```

#### Ejecución:
```bash
cd C:\Users\XMK4583\Documents\Alan\APIDates
python insert_weekly_questions.py
```

#### Salida esperada:
```
📖 Cargando preguntas desde weekly_questions_catalog.json...
✅ Se encontraron 25 preguntas

✓ [ 1] Insertado: Momentos Especiales   - ¿Cuál es el momento más feliz...
✓ [ 2] Insertado: Amor y Afecto         - ¿Qué cosa pequeña que hago te...
✓ [ 3] Insertado: Relación              - ¿En qué aspecto crees que hemos...
...
✓ [25] Insertado: Futuro                - ¿Cuál es la próxima fase de...

📊 Resultado final:
   ✅ Exitosas:  25
   ❌ Fallidas:   0
   📈 Total:     25

🎉 ¡Todas las preguntas fueron insertadas exitosamente!
```

---

### **Método 2: AWS CLI Batch Write**

#### Requisitos:
```bash
# Verifica que AWS CLI está instalado
aws --version
```

#### Ejecución:
```bash
aws dynamodb batch-write-item \
  --request-items file://batch_insert_questions.json \
  --region us-east-1
```

#### Notas:
- Máximo 25 items por request
- Si tienes más de 25, el script las dividirá automáticamente
- El archivo ya está preparado para esta operación

---

### **Método 3: AWS Console Web**

1. Abre [AWS DynamoDB Console](https://console.aws.amazon.com/dynamodbv2/)
2. Selecciona tu tabla `WeeklyQuestionsTable`
3. Click en "Create Item"
4. Copia y pega los datos de `weekly_questions_catalog.json`
5. Repite para cada pregunta

---

### **Método 4: Local (Para Testing)**

Si quieres probar localmente con DynamoDB local:

```bash
# Inicia DynamoDB local
docker run -p 8000:8000 amazon/dynamodb-local

# Modifica el script Python para usar el endpoint local:
dynamodb = boto3.resource(
    "dynamodb",
    region_name="us-east-1",
    endpoint_url="http://localhost:8000"
)

# Ejecuta el script
python insert_weekly_questions.py
```

---

## 📊 Estructura de Datos

### PK y SK en DynamoDB

```
Tabla: WeeklyQuestionsTable

Catálogo:
├── PK: "CATALOG"
│   ├── SK: "QUESTION#550e8400-e29b-41d4-a716-446655440001"
│   ├── SK: "QUESTION#550e8400-e29b-41d4-a716-446655440002"
│   └── ... (25 preguntas)
```

### Atributos de cada Pregunta

```json
{
  "PK": "CATALOG",
  "SK": "QUESTION#{questionId}",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "text": "¿Cuál es el momento más feliz que hemos compartido?",
  "category": "Momentos Especiales",
  "version": 1,
  "createdAt": "2026-12-01T10:00:00Z",
  "updatedAt": "2026-12-01T10:00:00Z",
  "createdBy": "admin",
  "updatedBy": "admin"
}
```

---

## 🧪 Verificación Post-Inserción

### Con AWS CLI:
```bash
# Contar items en el catálogo
aws dynamodb query \
  --table-name WeeklyQuestionsTable \
  --key-condition-expression "PK = :pk" \
  --expression-attribute-values '{":pk":{"S":"CATALOG"}}' \
  --region us-east-1

# Resultado esperado: Items = 25
```

### Con Python:
```python
import boto3
dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
table = dynamodb.Table("WeeklyQuestionsTable")
response = table.query(KeyConditionExpression=boto3.dynamodb.conditions.Key("PK").eq("CATALOG"))
print(f"Total de preguntas: {response['Count']}")  # Debe ser 25
```

### Con Lambda:
```python
def lambda_handler(event, context):
    dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table("WeeklyQuestionsTable")
    response = table.query(KeyConditionExpression=Key("PK").eq("CATALOG"))
    return {
        "statusCode": 200,
        "body": json.dumps({
            "total_questions": response['Count'],
            "questions": response['Items']
        })
    }
```

---

## 📈 Distribución de Categorías

| Categoría | Cantidad | Preguntas |
|-----------|----------|-----------|
| Amor y Afecto | 3 | #2, #11, #19 |
| Momentos Especiales | 2 | #1, #16 |
| Futuro | 2 | #5, #25 |
| Apoyo | 2 | #6, #14 |
| Crecimiento Personal | 2 | #8, #18 |
| Relación | 1 | #3 |
| Principios | 1 | #4 |
| Regalos | 1 | #7 |
| Experiencias | 1 | #9 |
| Generosidad | 1 | #10 |
| Celebraciones | 1 | #12 |
| Apreciación | 1 | #13 |
| Aventuras | 1 | #15 |
| Conflicto y Resolución | 1 | #17 |
| Tradiciones | 1 | #21 |
| Sorpresas | 1 | #22 |
| Sacrificio | 1 | #23 |
| Seguridad | 1 | #24 |
| Familia | 1 | #20 |

---

## 🔍 Troubleshooting

### Error: "AccessDenied"
**Causa:** AWS credentials no configuradas correctamente
**Solución:**
```bash
# Verifica las credenciales
aws sts get-caller-identity

# O configura nuevas
aws configure
```

### Error: "ResourceNotFoundException"
**Causa:** La tabla no existe
**Solución:** Crea la tabla con la siguiente estructura:
```bash
aws dynamodb create-table \
  --table-name WeeklyQuestionsTable \
  --attribute-definitions \
    AttributeName=PK,AttributeType=S \
    AttributeName=SK,AttributeType=S \
  --key-schema \
    AttributeName=PK,KeyType=HASH \
    AttributeName=SK,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST \
  --region us-east-1
```

### Error: "ValidationException"
**Causa:** Formato de datos incorrecto
**Solución:** Verifica que el archivo JSON esté bien formado:
```bash
python -m json.tool weekly_questions_catalog.json > /dev/null
```

### Las preguntas no aparecen
**Causa:** Versión antigua de boto3
**Solución:**
```bash
pip install --upgrade boto3
```

---

## 🔄 Actualizar Preguntas

### Agregar nueva pregunta:

```bash
aws dynamodb put-item \
  --table-name WeeklyQuestionsTable \
  --item '{
    "PK": {"S": "CATALOG"},
    "SK": {"S": "QUESTION#550e8400-e29b-41d4-a716-446655440026"},
    "id": {"S": "550e8400-e29b-41d4-a716-446655440026"},
    "text": {"S": "Tu nueva pregunta aquí"},
    "category": {"S": "Tu categoría"},
    "version": {"N": "1"},
    "createdAt": {"S": "2026-12-07T13:07:04Z"},
    "updatedAt": {"S": "2026-12-07T13:07:04Z"},
    "createdBy": {"S": "admin"},
    "updatedBy": {"S": "admin"}
  }' \
  --region us-east-1
```

### Actualizar pregunta existente:

```bash
aws dynamodb update-item \
  --table-name WeeklyQuestionsTable \
  --key '{"PK":{"S":"CATALOG"},"SK":{"S":"QUESTION#550e8400-e29b-41d4-a716-446655440001"}}' \
  --update-expression "SET #text = :text, #version = :version, #updated = :updated" \
  --expression-attribute-names '{
    "#text": "text",
    "#version": "version",
    "#updated": "updatedAt"
  }' \
  --expression-attribute-values '{
    ":text": {"S": "Texto actualizado"},
    ":version": {"N": "2"},
    ":updated": {"S": "2026-12-07T14:00:00Z"}
  }' \
  --region us-east-1
```

---

## 📝 Notas Importantes

1. **UUIDs**: Todos los IDs son UUID v4 válidos. Si necesitas generar nuevos:
   ```python
   import uuid
   new_id = str(uuid.uuid4())
   ```

2. **Timestamps**: Usa formato ISO 8601 con timezone UTC:
   ```python
   from datetime import datetime, timezone
   now = datetime.now(timezone.utc).isoformat()
   ```

3. **Versionamiento**: Las preguntas usan versionamiento optimista para evitar conflictos

4. **Timezone**: El handler usa `America/Mexico_City` por defecto, pero es configurable

---

## 🎯 Próximos Pasos

1. ✅ Insertar las 25 preguntas (este archivo)
2. ✅ Verificar que aparezcan en DynamoDB
3. 📋 Crear parejas de usuarios en Cognito
4. 🧪 Probar CRUD endpoints con usuarios registrados
5. 📊 Monitorear uso y agregar más preguntas según sea necesario

---

## 📞 Support

Para más información sobre el CRUD WeeklyQuestionsCRUD, consulta:
- [handler.py](./lambdas/functions/WeeklyQuestionsCRUD/handler.py)
- [WEEKLY_QUESTIONS_GUIDE.md](./WEEKLY_QUESTIONS_GUIDE.md)

¡Éxito! 🚀

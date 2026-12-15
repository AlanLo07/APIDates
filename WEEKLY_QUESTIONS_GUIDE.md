# Catálogo de Preguntas Semanales - Guía de Uso y Ejemplos

## 📋 Descripción General

Conjunto diverso de **25 preguntas semanales** diseñadas para parejas. El catálogo cubre 15 categorías diferentes y está optimizado para el CRUD `WeeklyQuestionsCRUD` en DynamoDB.

---

## 🏷️ Categorías

| Categoría | Cantidad | Ejemplos |
|-----------|----------|----------|
| Amor y Afecto | 3 | Detalles que muestran amor, lenguaje del amor |
| Momentos Especiales | 2 | Momentos felices, mejores momentos del día |
| Futuro | 2 | Sueños compartidos, próximas fases |
| Apoyo | 2 | Soporte emocional, mejores consejos |
| Crecimiento Personal | 2 | Transformación individual, desafíos |
| Relación | 1 | Crecimiento como pareja |
| Principios | 1 | Primeras impresiones |
| Regalos | 1 | Regalo favorito |
| Experiencias | 1 | Comidas y momentos especiales |
| Generosidad | 1 | Actos de bondad |
| Celebraciones | 1 | Próximo aniversario |
| Apreciación | 1 | Cualidades subestimadas |
| Aventuras | 1 | Viajes y aventuras |
| Conflicto y Resolución | 1 | Superación de discusiones |
| Tradiciones | 1 | Nuevas tradiciones |
| Sorpresas | 1 | Sorpresas personalizadas |
| Sacrificio | 1 | Sacrificios apreciados |
| Seguridad | 1 | Confianza y seguridad |
| Familia | 1 | Valores familiares |

---

## 🔄 Operaciones CRUD

### 1. **CREATE - Insertar Pregunta en Catálogo**

```bash
curl -X POST https://api.example.com/weekly-questions/catalog \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <token>" \
  -d '{
    "text": "¿Cuál es el momento más feliz que hemos compartido juntos?",
    "category": "Momentos Especiales"
  }'
```

**Respuesta (201 Created):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "text": "¿Cuál es el momento más feliz que hemos compartido juntos?",
  "category": "Momentos Especiales",
  "version": 1,
  "createdAt": "2026-12-07T13:07:04Z",
  "updatedAt": "2026-12-07T13:07:04Z",
  "createdBy": "user123",
  "updatedBy": "user123"
}
```

---

### 2. **READ - Obtener Pregunta de Catálogo**

```bash
curl -X GET https://api.example.com/weekly-questions/catalog/550e8400-e29b-41d4-a716-446655440001 \
  -H "Authorization: Bearer <token>"
```

**Respuesta (200 OK):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "text": "¿Cuál es el momento más feliz que hemos compartido juntos?",
  "category": "Momentos Especiales",
  "version": 1,
  "createdAt": "2026-12-07T13:07:04Z",
  "updatedAt": "2026-12-07T13:07:04Z",
  "createdBy": "user123",
  "updatedBy": "user123"
}
```

---

### 3. **READ - Listar Catálogo Completo**

```bash
curl -X GET "https://api.example.com/weekly-questions/catalog?limit=10" \
  -H "Authorization: Bearer <token>"
```

**Respuesta (200 OK):**
```json
{
  "items": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "text": "¿Cuál es el momento más feliz que hemos compartido juntos?",
      "category": "Momentos Especiales",
      "version": 1,
      "createdAt": "2026-12-07T13:07:04Z",
      "updatedAt": "2026-12-07T13:07:04Z",
      "createdBy": "user123",
      "updatedBy": "user123"
    },
    {
      "id": "550e8400-e29b-41d4-a716-446655440002",
      "text": "¿Qué cosa pequeña que hago te hace sentir amado/a?",
      "category": "Amor y Afecto",
      "version": 1,
      "createdAt": "2026-12-07T13:07:04Z",
      "updatedAt": "2026-12-07T13:07:04Z",
      "createdBy": "user123",
      "updatedBy": "user123"
    }
  ],
  "nextToken": "550e8400-e29b-41d4-a716-446655440010"
}
```

---

### 4. **READ - Filtrar por Categoría**

```bash
curl -X GET "https://api.example.com/weekly-questions/catalog?category=Amor%20y%20Afecto&limit=5" \
  -H "Authorization: Bearer <token>"
```

**Respuesta (200 OK):**
```json
{
  "items": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440002",
      "text": "¿Qué cosa pequeña que hago te hace sentir amado/a?",
      "category": "Amor y Afecto",
      "version": 1
    },
    {
      "id": "550e8400-e29b-41d4-a716-446655440011",
      "text": "¿Qué acto de bondad de mi parte te ha tocado el corazón?",
      "category": "Amor y Afecto",
      "version": 1
    },
    {
      "id": "550e8400-e29b-41d4-a716-446655440019",
      "text": "¿Cuál es tu lenguaje del amor preferido?",
      "category": "Amor y Afecto",
      "version": 1
    }
  ],
  "nextToken": null
}
```

---

### 5. **UPDATE - Actualizar Pregunta en Catálogo**

```bash
curl -X PUT https://api.example.com/weekly-questions/catalog/550e8400-e29b-41d4-a716-446655440001 \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <token>" \
  -d '{
    "text": "¿Cuál ha sido el momento más feliz que hemos compartido juntos?",
    "category": "Momentos Especiales",
    "version": 1
  }'
```

**Respuesta (200 OK):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "text": "¿Cuál ha sido el momento más feliz que hemos compartido juntos?",
  "category": "Momentos Especiales",
  "version": 2,
  "createdAt": "2026-12-07T13:07:04Z",
  "updatedAt": "2026-12-07T13:10:00Z",
  "createdBy": "user123",
  "updatedBy": "user123"
}
```

---

### 6. **READ - Obtener Pregunta de la Semana Actual**

```bash
curl -X GET https://api.example.com/weekly-questions/current \
  -H "Authorization: Bearer <token>"
```

**Respuesta (200 OK):**
```json
{
  "weekKey": "2026-12-07",
  "weekStart": "2026-12-07T00:00:00-06:00",
  "weekEnd": "2026-12-14T00:00:00-06:00",
  "timeZone": "America/Mexico_City",
  "users": [
    {
      "sub": "user123",
      "email": "usuario1@example.com"
    },
    {
      "sub": "user456",
      "email": "usuario2@example.com"
    }
  ],
  "question": {
    "id": "550e8400-e29b-41d4-a716-446655440005",
    "text": "¿Qué sueño o meta compartida te emociona más lograr conmigo?",
    "category": "Futuro",
    "catalogVersion": 1,
    "presented": true,
    "locked": false,
    "isCurrent": true,
    "status": "pending",
    "canAnswer": true,
    "canEdit": false,
    "answers": {
      "user456": {
        "text": "Viajar por Asia y vivir un año en el extranjero juntos",
        "createdAt": "2026-12-07T13:00:00Z",
        "updatedAt": "2026-12-07T13:00:00Z"
      }
    },
    "firstPresentedAt": "2026-12-07T10:30:00Z",
    "lastPresentedWeek": "2026-12-07"
  },
  "message": null
}
```

---

### 7. **CREATE - Responder Pregunta de la Semana**

```bash
curl -X PUT "https://api.example.com/weekly-questions/550e8400-e29b-41d4-a716-446655440005/answer" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <token>" \
  -d '{
    "text": "Definitivamente vivir un año en el extranjero. Siento que ampliaría nuestras perspectivas como pareja."
  }'
```

**Respuesta (201 Created):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440005",
  "text": "¿Qué sueño o meta compartida te emociona más lograr conmigo?",
  "category": "Futuro",
  "catalogVersion": 1,
  "presented": true,
  "locked": false,
  "isCurrent": true,
  "status": "partial",
  "canAnswer": false,
  "canEdit": true,
  "answers": {
    "user123": {
      "text": "Definitivamente vivir un año en el extranjero. Siento que ampliaría nuestras perspectivas como pareja.",
      "createdAt": "2026-12-07T13:05:00Z",
      "updatedAt": "2026-12-07T13:05:00Z"
    },
    "user456": {
      "text": "Viajar por Asia y vivir un año en el extranjero juntos",
      "createdAt": "2026-12-07T13:00:00Z",
      "updatedAt": "2026-12-07T13:00:00Z"
    }
  },
  "firstPresentedAt": "2026-12-07T10:30:00Z",
  "lastPresentedWeek": "2026-12-07"
}
```

---

### 8. **READ - Listar todas las Preguntas con Estados**

```bash
curl -X GET "https://api.example.com/weekly-questions?limit=20&status=pending" \
  -H "Authorization: Bearer <token>"
```

**Query Parameters disponibles:**
- `limit` (1-100): Número de resultados por página
- `nextToken`: Token para paginación
- `category`: Filtrar por categoría
- `status`: unseen | pending | partial | completed
- `pendingFor`: me | partner

---

## 📊 Estructura de Datos en DynamoDB

### Tabla: WeeklyQuestionsTable

**Catálogo de Preguntas:**
```
PK: "CATALOG"
SK: "QUESTION#{questionId}"

{
  "PK": "CATALOG",
  "SK": "QUESTION#550e8400-e29b-41d4-a716-446655440001",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "text": "¿Cuál es el momento más feliz que hemos compartido juntos?",
  "category": "Momentos Especiales",
  "version": 1,
  "createdAt": "2026-12-07T13:07:04Z",
  "updatedAt": "2026-12-07T13:07:04Z",
  "createdBy": "user123",
  "updatedBy": "user123"
}
```

**Historial de Usuario-Pregunta:**
```
PK: "{coupleId}"
SK: "HISTORY#{questionId}"

{
  "PK": "couple#user123#user456",
  "SK": "HISTORY#550e8400-e29b-41d4-a716-446655440001",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "snapshot": { ... pregunta original ... },
  "answers": {
    "user123": { "text": "...", "createdAt": "...", "updatedAt": "..." },
    "user456": { "text": "...", "createdAt": "...", "updatedAt": "..." }
  },
  "firstPresentedAt": "2026-12-07T10:30:00Z",
  "lastPresentedWeek": "2026-12-07",
  "version": 2
}
```

**Selección Semanal:**
```
PK: "{coupleId}"
SK: "WEEK#{weekKey}"

{
  "PK": "couple#user123#user456",
  "SK": "WEEK#2026-12-07",
  "questionId": "550e8400-e29b-41d4-a716-446655440005",
  "weekKey": "2026-12-07",
  "weekStart": "2026-12-07T00:00:00-06:00",
  "weekEnd": "2026-12-14T00:00:00-06:00",
  "timeZone": "America/Mexico_City",
  "selectedAt": "2026-12-07T10:30:00Z"
}
```

---

## 🎯 Estados de Preguntas

| Estado | Descripción | Puede Responder |
|--------|-------------|-----------------|
| `unseen` | Pregunta nueva, no presentada aún | No |
| `pending` | Presentada, nadie ha respondido | Sí (si es la semana actual) |
| `partial` | Presentada, solo 1 persona ha respondido | Sí (si es la semana actual) |
| `completed` | Presentada, ambas personas respondieron | No |

---

## 🚀 Instrucciones de Inserción

### Opción 1: Usar Script Python

```bash
cd C:\Users\XMK4583\Documents\Alan\APIDates
python insert_weekly_questions.py
```

### Opción 2: Usar AWS CLI

```bash
aws dynamodb batch-write-item \
  --request-items file://batch_insert.json \
  --region us-east-1
```

### Opción 3: Crear Manualmente en AWS Console

1. Ir a DynamoDB > Tables > WeeklyQuestionsTable
2. Crear nuevo item con:
   - `PK`: "CATALOG"
   - `SK`: "QUESTION#{uuid}"
   - Otros campos según el modelo

---

## 📈 Métricas y Monitoreo

- **Total de preguntas**: 25
- **Categorías**: 19
- **Límite de caracteres por pregunta**: 1000
- **Límite de caracteres por respuesta**: 5000
- **Rotación**: Semanal (cada lunes)
- **Reintentos automáticos**: 4 intentos máximo

---

## 🔐 Seguridad

- Todas las solicitudes requieren autenticación (Bearer token)
- Solo usuarios registrados en Cognito pueden acceder
- Las parejas solo pueden ver sus propias preguntas e historial
- Validación de versiones para evitar conflictos concurrentes

---

## 📝 Notas

- Las preguntas se seleccionan aleatoriamente cada semana
- Se prioriza mostrar preguntas que ambos han respondido menos de 2 veces
- Los cambios en el catálogo no afectan los historials ya respondidos
- Timezone por defecto: America/Mexico_City

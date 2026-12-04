# 🔗 API Quick Reference - Notas de Pizarró

## Base URL
```
https://tu-api.com/api/notesboard
```

---

## 📡 Endpoints

### 1. Obtener Todas las Notas
```http
GET /notesboard
```

**Query Parameters:**
- `author` (optional) - Filtrar por autor

**Response (200):**
```json
{
  "items": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440000",
      "message": "Te amo cada día más",
      "author": "Alan",
      "emoji": "💝",
      "createdAt": "2026-12-04T11:41:23Z",
      "updatedAt": "2026-12-04T11:41:23Z"
    }
  ],
  "count": 1,
  "timestamp": "2026-12-04T11:41:23Z"
}
```

**Ejemplo con Dart:**
```dart
final service = NotesBoardService();
final notes = await service.getAllNotes(author: "Alan");
```

---

### 2. Obtener Nota por ID
```http
GET /notesboard/{id}
```

**Response (200):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "message": "Te amo cada día más",
  "author": "Alan",
  "emoji": "💝",
  "createdAt": "2026-12-04T11:41:23Z",
  "updatedAt": "2026-12-04T11:41:23Z"
}
```

**Errores:**
- `404` - Nota no encontrada

---

### 3. Crear Nota
```http
POST /notesboard
Content-Type: application/json

{
  "message": "Mi mensaje romántico",
  "author": "Alan",
  "emoji": "💕"
}
```

**Response (201):**
```json
{
  "message": "Nota creada con éxito",
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "createdAt": "2026-12-04T11:41:23Z"
}
```

**Validación:**
- `message` - Requerido, 5-2000 caracteres
- `author` - Requerido, 2-100 caracteres
- `emoji` - Opcional (default: 💝)

**Errores:**
- `400` - Campos requeridos faltantes o inválidos

**Ejemplo con Dart:**
```dart
final note = await service.createNote(
  message: "Mi mensaje",
  author: "Alan",
  emoji: "💕",
);
print("Nota creada: ${note.id}");
```

---

### 4. Actualizar Nota
```http
PUT /notesboard/{id}
Content-Type: application/json

{
  "message": "Mensaje actualizado",
  "emoji": "💖"
}
```

**Response (200):**
```json
{
  "message": "Nota actualizada",
  "id": "550e8400-e29b-41d4-a716-446655440000"
}
```

**Notas:**
- Solo se actualizan los campos proporcionados
- `createdAt` no se puede modificar
- `updatedAt` se actualiza automáticamente

**Errores:**
- `404` - Nota no encontrada
- `400` - No hay campos para actualizar

**Ejemplo con Dart:**
```dart
await service.updateNote(
  "550e8400-e29b-41d4-a716-446655440000",
  message: "Mensaje nuevo",
  emoji: "💖",
);
```

---

### 5. Eliminar Nota
```http
DELETE /notesboard/{id}
```

**Response (200):**
```json
{
  "message": "Nota eliminada con éxito",
  "id": "550e8400-e29b-41d4-a716-446655440000"
}
```

**Errores:**
- `404` - Nota no encontrada

**Ejemplo con Dart:**
```dart
await service.deleteNote("550e8400-e29b-41d4-a716-446655440000");
```

---

## 🎨 Emojis Recomendados

```
Románticos:    💝 💕 💖 💗 💓 💞 ❤️ 🥰
Naturales:     🌹 🌸 🌺 🌻 ✨ 🌟 💫
Celebración:   🎉 🎊 🎈 🎁
Otros:         💑 👫 👨‍❤️‍👨 👩‍❤️‍👩 💏
```

---

## 🔄 Flujo de Integración

```
1. CREAR NOTA
   POST /notesboard
   ↓
   ID generado automáticamente ✅

2. OBTENER NOTAS
   GET /notesboard
   ↓
   Lista ordenada por fecha (recientes primero) ✅

3. ACTUALIZAR NOTA
   PUT /notesboard/{id}
   ↓
   Solo campos necesarios ✅

4. ELIMINAR NOTA
   DELETE /notesboard/{id}
   ↓
   Confirmación de eliminación ✅
```

---

## 📊 Estructura de Datos

```dart
class NoteModel {
  String id;              // UUID único
  String message;         // Contenido (5-2000 chars)
  String author;          // Autor (2-100 chars)
  String emoji;           // Decorativo (default: 💝)
  DateTime createdAt;     // Timestamp ISO
  DateTime updatedAt;     // Timestamp ISO
}
```

---

## ⚡ Tiempos de Respuesta

| Operación | Tiempo Esperado |
|-----------|-----------------|
| GET (una nota) | 100-300ms |
| GET (todas las notas) | 200-500ms |
| POST (crear) | 300-800ms |
| PUT (actualizar) | 300-800ms |
| DELETE | 200-600ms |

---

## 🛡️ Códigos de Error HTTP

| Código | Significado | Ejemplo |
|--------|------------|---------|
| 200 | OK | Operación exitosa |
| 201 | Created | Nota creada |
| 400 | Bad Request | Validación fallida |
| 404 | Not Found | Nota no existe |
| 405 | Not Allowed | Método HTTP incorrecto |
| 500 | Server Error | Error interno |
| 502 | Bad Gateway | Servicio no disponible |

---

## 🔐 Headers Requeridos

```dart
{
  'Content-Type': 'application/json',
  'Accept': 'application/json',
  // Opcional si usas autenticación:
  // 'Authorization': 'Bearer {token}'
}
```

---

## 📋 Ejemplo Completo en cURL

### Crear nota:
```bash
curl -X POST https://tu-api.com/api/notesboard \
  -H "Content-Type: application/json" \
  -d '{
    "message": "Te amo",
    "author": "Alan",
    "emoji": "💝"
  }'
```

### Obtener todas:
```bash
curl https://tu-api.com/api/notesboard
```

### Obtener por autor:
```bash
curl "https://tu-api.com/api/notesboard?author=Alan"
```

### Obtener una nota:
```bash
curl https://tu-api.com/api/notesboard/550e8400-e29b-41d4-a716-446655440000
```

### Actualizar:
```bash
curl -X PUT https://tu-api.com/api/notesboard/550e8400-e29b-41d4-a716-446655440000 \
  -H "Content-Type: application/json" \
  -d '{
    "message": "Te amo aún más",
    "emoji": "💖"
  }'
```

### Eliminar:
```bash
curl -X DELETE https://tu-api.com/api/notesboard/550e8400-e29b-41d4-a716-446655440000
```

---

## 📦 Respuesta Completa Ejemplo

```json
{
  "items": [
    {
      "id": "123e4567-e89b-12d3-a456-426614174000",
      "message": "Mi amor, cada momento contigo es especial",
      "author": "Alan",
      "emoji": "💝",
      "createdAt": "2026-12-04T10:30:00Z",
      "updatedAt": "2026-12-04T11:00:00Z"
    },
    {
      "id": "223e4567-e89b-12d3-a456-426614174001",
      "message": "Te quiero muchísimo",
      "author": "Mi Amor",
      "emoji": "💕",
      "createdAt": "2026-12-03T15:45:00Z",
      "updatedAt": "2026-12-03T15:45:00Z"
    }
  ],
  "count": 2,
  "timestamp": "2026-12-04T11:41:23Z"
}
```

---

## 🚀 Testing con Postman

1. **Crear colección:** "NotesBoardAPI"

2. **Requests:**

**GET - Todas las notas**
```
GET {{base_url}}/notesboard
```

**GET - Por autor**
```
GET {{base_url}}/notesboard?author=Alan
```

**POST - Crear nota**
```
POST {{base_url}}/notesboard
Body (JSON):
{
  "message": "Test message",
  "author": "Test Author",
  "emoji": "💝"
}
```

**PUT - Actualizar**
```
PUT {{base_url}}/notesboard/{{note_id}}
Body (JSON):
{
  "message": "Updated message"
}
```

**DELETE - Eliminar**
```
DELETE {{base_url}}/notesboard/{{note_id}}
```

---

## 💡 Tips

1. **IDs**: Siempre son UUIDs (ej: `550e8400-e29b-41d4-a716-446655440000`)
2. **Timestamps**: Formato ISO 8601 con UTC (Z)
3. **Emojis**: Solo 1 emoji por nota
4. **Búsqueda**: Filtra en frontend o usa `?author=`
5. **Paginación**: Implementar en cliente si hay muchas notas

---

## 📚 Referencias Rápidas

| Acción | Método | Ruta |
|--------|--------|------|
| Ver todas | GET | `/notesboard` |
| Ver una | GET | `/notesboard/{id}` |
| Crear | POST | `/notesboard` |
| Editar | PUT | `/notesboard/{id}` |
| Borrar | DELETE | `/notesboard/{id}` |

---

## 🎯 Próximos Pasos

1. Configura tu base URL
2. Instala las dependencias Flutter
3. Copia el `NotesBoardService`
4. Integra en tu app
5. ¡Disfruta creando notas románticas! 💝

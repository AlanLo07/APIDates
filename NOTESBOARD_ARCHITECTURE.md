# 📊 Diagrama de Arquitectura - Notas de Pizarró

## 🏗️ Arquitectura General

```
┌─────────────────────────────────────────────────────────────┐
│                       FLUTTER APP                            │
├──────────────────────┬──────────────────────────────────────┤
│                      │                                        │
│    UI Layer          │        Business Logic                 │
│  ┌────────────────┐  │   ┌──────────────────────────┐       │
│  │ NotesBoardPage │  │   │   StateNotifierProvider  │       │
│  ├────────────────┤  │   │  (NotesBoardNotifier)    │       │
│  │  - NoteCard    │  │   ├──────────────────────────┤       │
│  │  - AddDialog   │  │   │ - loadNotes()            │       │
│  │  - EditDialog  │  │   │ - addNote()              │       │
│  │  - EmptyState  │  │   │ - editNote()             │       │
│  └────────────────┘  │   │ - removeNote()           │       │
│         ↓            │   └──────────────────────────┘       │
│    Riverpod          │             ↓                         │
│   (State Mgmt)       │       Data Layer                      │
│                      │  ┌──────────────────────────┐       │
│                      │  │  Remote DataSource       │       │
│                      │  │ (NotesBoardRemoteDS)     │       │
│                      │  ├──────────────────────────┤       │
│                      │  │ - getAllNotes()          │       │
│                      │  │ - getNoteById()          │       │
│                      │  │ - createNote()           │       │
│                      │  │ - updateNote()           │       │
│                      │  │ - deleteNote()           │       │
│                      │  └──────────────────────────┘       │
│                      │             ↓                         │
│                      │       HTTP Client (http)             │
│                      │             ↓                         │
└──────────────────────┴──────────────────────────────────────┘
                             ↓
                    ┌─────────────────┐
                    │   AWS Lambda    │
                    │ NotesBoardCRUD  │
                    ├─────────────────┤
                    │  - Handler      │
                    │  - CRUD Logic   │
                    │  - Validation   │
                    └─────────────────┘
                             ↓
                    ┌─────────────────┐
                    │  DynamoDB       │
                    │ NotesBoardTable │
                    └─────────────────┘
```

---

## 🔄 Flujo de Datos

```
┌─────────────────────────────────────────────────────────────┐
│                    USER ACTION                              │
└─────────────────────────────────────────────────────────────┘
                            ↓
                   ┌────────────────┐
                   │  UI Widget     │
                   │  (NoteCard)    │
                   └────────────────┘
                            ↓
              ┌─────────────────────────────┐
              │  Riverpod Provider           │
              │  (notesBoardProvider)        │
              └─────────────────────────────┘
                            ↓
              ┌─────────────────────────────┐
              │  StateNotifier              │
              │  (NotesBoardNotifier)       │
              └─────────────────────────────┘
                            ↓
              ┌─────────────────────────────┐
              │  Remote DataSource          │
              │  (NotesBoardRemoteDS)       │
              └─────────────────────────────┘
                            ↓
              ┌─────────────────────────────┐
              │  HTTP Request               │
              │  to Lambda API              │
              └─────────────────────────────┘
                            ↓
              ┌─────────────────────────────┐
              │  AWS Lambda                 │
              │  (Handler Logic)            │
              └─────────────────────────────┘
                            ↓
              ┌─────────────────────────────┐
              │  DynamoDB Operation         │
              │  (Put/Get/Update/Delete)    │
              └─────────────────────────────┘
                            ↓
              ┌─────────────────────────────┐
              │  Response JSON              │
              └─────────────────────────────┘
                            ↓
       ┌────────────────────────────────────────┐
       │  Update State (AsyncValue)             │
       │  Rebuild UI with new data              │
       └────────────────────────────────────────┘
```

---

## 📁 Estructura de Carpetas Detallada

```
lib/
├── features/
│   └── notesboard/
│       ├── data/
│       │   ├── datasources/
│       │   │   └── notesboard_remote_datasource.dart
│       │   │       ├── NotesBoardRemoteDataSource (abstract)
│       │   │       └── NotesBoardRemoteDataSourceImpl
│       │   ├── models/
│       │   │   └── note_model.dart
│       │   │       └── NoteModel
│       │   └── repositories/
│       │       └── notesboard_repository.dart (opcional)
│       ├── domain/
│       │   ├── entities/
│       │   │   └── note_entity.dart (opcional)
│       │   └── usecases/
│       │       └── *.dart (opcional)
│       └── presentation/
│           ├── providers/
│           │   └── notesboard_provider.dart
│           │       ├── remoteDataSourceProvider
│           │       ├── notesBoardProvider
│           │       └── NotesBoardNotifier
│           ├── pages/
│           │   └── notesboard_page.dart
│           │       └── NotesBoardPage (Pantalla principal)
│           └── widgets/
│               ├── note_card.dart
│               │   └── NoteCard
│               ├── note_form_dialog.dart
│               │   └── NoteFormDialog
│               ├── empty_notes_state.dart
│               │   └── EmptyNotesState
│               └── note_list.dart
│                   └── NoteList
├── core/
│   ├── constants/
│   │   ├── api_constants.dart
│   │   └── ui_constants.dart
│   ├── errors/
│   │   ├── exception.dart
│   │   └── failure.dart
│   └── utils/
│       ├── validators.dart
│       └── date_formatter.dart
└── main.dart
```

---

## 🔀 Secuencia: Crear Nota

```
Flutter UI                 Riverpod                DataSource              Lambda API             DynamoDB
   │                           │                        │                       │                   │
   │  Presiona "Agregar"       │                        │                       │                   │
   ├──────────────────────────▶│                        │                       │                   │
   │                           │                        │                       │                   │
   │                    showDialog                      │                       │                   │
   │◀──────────────────────────┤                        │                       │                   │
   │                           │                        │                       │                   │
   │  Ingresa datos            │                        │                       │                   │
   │  "Te amo" + "Alan" + "💝" │                        │                       │                   │
   │                           │                        │                       │                   │
   │  Presiona "Guardar"       │                        │                       │                   │
   ├──────────────────────────▶│                        │                       │                   │
   │                           │  addNote()            │                       │                   │
   │                           ├──────────────────────▶│                        │                   │
   │                           │                       │                        │                   │
   │                           │                       │  POST /notesboard     │                   │
   │                           │                       ├───────────────────────▶│                   │
   │                           │                       │                        │                   │
   │                           │                       │                        │  Validar         │
   │                           │                       │                        │  Crear ID        │
   │                           │                       │                        │  Generar timestamp
   │                           │                       │                        │                   │
   │                           │                       │                        │  PUT_ITEM        │
   │                           │                       │                        ├──────────────────▶│
   │                           │                       │                        │                   │
   │                           │                       │                        │                   │ Crear
   │                           │                       │                        │◀──────────────────┤
   │                           │                       │                        │                   │
   │                           │                       │  Response 201         │                   │
   │                           │                       │◀───────────────────────┤                   │
   │                           │◀──────────────────────┤                        │                   │
   │                           │                       │                        │                   │
   │                        loadNotes()               │                        │                   │
   │                           ├──────────────────────▶│                        │                   │
   │                           │                       │                        │                   │
   │                           │                       │  GET /notesboard      │                   │
   │                           │                       ├───────────────────────▶│                   │
   │                           │                       │                        │                   │
   │                           │                       │                        │  SCAN_TABLE      │
   │                           │                       │                        ├──────────────────▶│
   │                           │                       │                        │                   │
   │                           │                       │                        │                   │ Retorna
   │                           │                       │                        │◀──────────────────┤
   │                           │                       │  Response 200         │                   │
   │                           │                       │◀───────────────────────┤                   │
   │                           │◀──────────────────────┤                        │                   │
   │                           │                       │                        │                   │
   │  Actualiza estado         │                       │                        │                   │
   │◀──────────────────────────┤                       │                        │                   │
   │                           │                       │                        │                   │
   │  Reconstruye UI           │                       │                        │                   │
   │  Muestra nueva nota       │                       │                        │                   │
   │                           │                       │                        │                   │
```

---

## 🔀 Secuencia: Actualizar Nota

```
UI                     Provider                DataSource             Lambda                DynamoDB
│                          │                        │                    │                     │
│  Usuario edita nota      │                        │                    │                     │
├─────────────────────────▶│                        │                    │                     │
│                          │                        │                    │                     │
│  Presiona "Guardar"      │                        │                    │                     │
├─────────────────────────▶│                        │                    │                     │
│                          │  editNote(id, data)   │                    │                     │
│                          ├───────────────────────▶│                    │                     │
│                          │                        │                    │                     │
│                          │                        │  PUT /notesboard   │                     │
│                          │                        │  /{id}             │                     │
│                          │                        ├───────────────────▶│                     │
│                          │                        │                    │                     │
│                          │                        │                    │  UpdateItem        │
│                          │                        │                    ├────────────────────▶│
│                          │                        │                    │                     │
│                          │                        │                    │                     │ Actualiza
│                          │                        │                    │◀────────────────────┤
│                          │                        │  Response 200     │                     │
│                          │                        │◀───────────────────┤                     │
│                          │◀───────────────────────┤                    │                     │
│                          │                        │                    │                     │
│  Recarga lista           │                        │                    │                     │
├─────────────────────────▶│  loadNotes()          │                    │                     │
│                          ├───────────────────────▶│                    │                     │
│                          │                        │  GET /notesboard  │                     │
│                          │                        ├───────────────────▶│                     │
│                          │                        │  Response 200     │                     │
│                          │                        │◀───────────────────┤                     │
│                          │◀───────────────────────┤                    │                     │
│                          │                        │                    │                     │
│  Muestra nota actualizada│                        │                    │                     │
│◀─────────────────────────┤                        │                    │                     │
```

---

## 🔀 Secuencia: Eliminar Nota

```
UI                     Provider                DataSource             Lambda                DynamoDB
│                          │                        │                    │                     │
│  Usuario presiona delete  │                        │                    │                     │
├─────────────────────────▶│                        │                    │                     │
│                          │                        │                    │                     │
│  Confirmación             │                        │                    │                     │
├─────────────────────────▶│                        │                    │                     │
│                          │  removeNote(id)       │                    │                     │
│                          ├───────────────────────▶│                    │                     │
│                          │                        │                    │                     │
│                          │                        │  DELETE            │                     │
│                          │                        │  /notesboard/{id}  │                     │
│                          │                        ├───────────────────▶│                     │
│                          │                        │                    │                     │
│                          │                        │                    │  DeleteItem        │
│                          │                        │                    ├────────────────────▶│
│                          │                        │                    │                     │
│                          │                        │                    │                     │ Elimina
│                          │                        │                    │◀────────────────────┤
│                          │                        │  Response 200     │                     │
│                          │                        │◀───────────────────┤                     │
│                          │◀───────────────────────┤                    │                     │
│                          │                        │                    │                     │
│  Recarga lista           │  loadNotes()          │                    │                     │
├─────────────────────────▶│├───────────────────────▶│                    │                     │
│                          │◀───────────────────────┤                    │                     │
│                          │                        │                    │                     │
│  Elimina de UI           │                        │                    │                     │
│◀─────────────────────────┤                        │                    │                     │
```

---

## 📊 Estados Riverpod

```
AsyncValue<List<NoteModel>>
│
├─── Loading
│    └─ Mostrando spinner/skeleton
│
├─── Data
│    ├─ Lista vacía → EmptyState
│    └─ Lista con notas → ListView
│
└─── Error
     └─ Mostrar mensaje de error + botón reintentar
```

---

## 🎯 Respuesta JSON: Estructura

```json
// Respuesta de GET /notesboard
{
  "items": [
    {
      "id": "UUID",
      "message": "String (5-2000)",
      "author": "String (2-100)",
      "emoji": "String (1 emoji)",
      "createdAt": "ISO8601",
      "updatedAt": "ISO8601"
    }
  ],
  "count": "Number",
  "timestamp": "ISO8601"
}
```

---

## 🔐 Validación en Capas

```
┌─────────────────────────────────────────────┐
│          Frontend Validation                │
│  ┌─────────────────────────────────────┐   │
│  │  - Campo no vacío                   │   │
│  │  - Longitud mínima/máxima           │   │
│  │  │  - Caracteres válidos             │   │
│  └─────────────────────────────────────┘   │
└─────────────────────────────────────────────┘
              ↓ HTTP POST
┌─────────────────────────────────────────────┐
│          Backend Validation (Lambda)        │
│  ┌─────────────────────────────────────┐   │
│  │  - Campos requeridos                │   │
│  │  - Tipo de dato correcto            │   │
│  │  - Rango de valores                 │   │
│  │  - Formato correcto                 │   │
│  └─────────────────────────────────────┘   │
└─────────────────────────────────────────────┘
              ↓ Success/Error
   ┌────────────────────────────┐
   │  Response 201 / 400 / 500  │
   └────────────────────────────┘
```

---

## 🎨 Estados UI

```
NotesBoardPage
│
├─ Initial Load
│  └─ Spinner
│
├─ Has Data
│  ├─ Empty List
│  │  └─ EmptyNotesState
│  │     └─ "No hay notas aún"
│  │
│  └─ Has Items
│     └─ ListView
│        └─ NoteCard (Dismissible)
│           ├─ Emoji + Author + Date
│           ├─ Message
│           └─ Acciones: Edit/Delete
│
└─ Error State
   ├─ Error Icon
   ├─ Error Message
   └─ Retry Button
```

---

## 🔄 Ciclo de Vida de Widget

```
1. initState()
   ├─ Crear TextEditingControllers
   └─ Cargar notas iniciales
      └─ ref.read(notesBoardProvider.notifier).loadNotes()

2. build()
   └─ notesAsync.when(
       loading: () → spinner,
       error: () → error widget,
       data: () → ListView
      )

3. onEdit/onDelete
   ├─ Validar datos
   ├─ Llamar provider
   └─ Recargar lista

4. dispose()
   └─ Limpiar controllers
```

---

## 📱 Responsive Design

```
Móvil (< 600px)
├─ AppBar completo
├─ ListView vertical
└─ FAB inferior

Tablet (600px - 1200px)
├─ AppBar + drawer
├─ GridView 2 columnas
└─ FAB corner

Desktop (> 1200px)
├─ AppBar + sidebar
├─ GridView 3+ columnas
└─ FAB corner
```

---

## 🚀 Mejoras Futuras

```
Fase 1 (Actual)
├─ CRUD básico
├─ Listado simple
└─ Validación

Fase 2
├─ Búsqueda
├─ Paginación
└─ Caché local

Fase 3
├─ Reacciones (likes/hearts)
├─ Comentarios en notas
└─ Compartir notas

Fase 4
├─ Sincronización offline
├─ Notificaciones
└─ Integración redes sociales
```

# 🚀 Guía de Configuración e Instalación - Notas de Pizarró

## 📋 Pre-requisitos

- Flutter 3.0+
- Dart 2.17+
- Conexión a Internet
- Acceso al API de APIDates

---

## 1️⃣ Instalación de Dependencias

### pubspec.yaml

```yaml
dependencies:
  flutter:
    sdk: flutter
  
  # HTTP & Networking
  http: ^1.1.0
  dio: ^5.3.0  # Alternativa a http
  
  # State Management
  flutter_riverpod: ^2.4.0
  riverpod_annotation: ^2.1.0
  
  # UI & Animation
  google_fonts: ^6.1.0
  intl: ^0.19.0
  
  # Utilities
  uuid: ^4.0.0
  collection: ^1.17.0

dev_dependencies:
  flutter_test:
    sdk: flutter
  riverpod_generator: ^2.3.0
  build_runner: ^2.4.0
  mockito: ^5.4.0
  http_mock_adapter: ^0.4.0
```

### Instalar dependencias

```bash
flutter pub get
```

---

## 2️⃣ Estructura de Carpetas

```
lib/
├── features/
│   └── notesboard/
│       ├── data/
│       │   ├── datasources/
│       │   │   └── notesboard_remote_datasource.dart
│       │   ├── models/
│       │   │   └── note_model.dart
│       │   └── repositories/
│       │       └── notesboard_repository.dart
│       ├── domain/
│       │   ├── entities/
│       │   │   └── note_entity.dart
│       │   └── usecases/
│       │       ├── get_all_notes_usecase.dart
│       │       ├── create_note_usecase.dart
│       │       ├── update_note_usecase.dart
│       │       └── delete_note_usecase.dart
│       └── presentation/
│           ├── providers/
│           │   └── notesboard_provider.dart
│           ├── pages/
│           │   └── notesboard_page.dart
│           └── widgets/
│               ├── note_card.dart
│               ├── note_form_dialog.dart
│               └── empty_notes_state.dart
├── core/
│   ├── constants/
│   │   └── api_constants.dart
│   ├── errors/
│   │   ├── exception.dart
│   │   └── failure.dart
│   └── utils/
│       ├── validators.dart
│       └── date_formatter.dart
└── main.dart
```

---

## 3️⃣ Archivo: api_constants.dart

```dart
// lib/core/constants/api_constants.dart

class ApiConstants {
  // Reemplaza con tu URL de API Gateway real
  // Formato: https://[api-id].execute-api.[region].amazonaws.com/api
  // Ejemplo: https://abc123def456.execute-api.us-east-1.amazonaws.com/api
  static const String baseUrl = 'YOUR_API_GATEWAY_URL_HERE/api';
  
  // Endpoints
  static const String notesBoardEndpoint = '$baseUrl/notesboard';
  
  // Timeouts
  static const Duration connectTimeout = Duration(seconds: 30);
  static const Duration receiveTimeout = Duration(seconds: 30);
  
  // Headers (Este CRUD no requiere Authorization)
  static Map<String, String> defaultHeaders = {
    'Content-Type': 'application/json',
    'Accept': 'application/json',
  };
  
  // HTTP Status Codes
  static const int successCode = 200;
  static const int createdCode = 201;
  static const int badRequestCode = 400;
  static const int unauthorizedCode = 401;
  static const int notFoundCode = 404;
  static const int conflictCode = 409;
  static const int serverErrorCode = 500;
}
```

---

## 4️⃣ Archivo: note_model.dart

```dart
// lib/features/notesboard/data/models/note_model.dart

class NoteModel {
  final String id;
  final String message;
  final String author;
  final String emoji;
  final DateTime createdAt;
  final DateTime updatedAt;

  NoteModel({
    required this.id,
    required this.message,
    required this.author,
    required this.emoji,
    required this.createdAt,
    required this.updatedAt,
  });

  factory NoteModel.fromJson(Map<String, dynamic> json) {
    return NoteModel(
      id: json['id'] as String,
      message: json['message'] as String,
      author: json['author'] as String,
      emoji: json['emoji'] as String? ?? '💝',
      createdAt: DateTime.parse(json['createdAt'] as String),
      updatedAt: DateTime.parse(json['updatedAt'] as String),
    );
  }

  Map<String, dynamic> toJson() => {
    'id': id,
    'message': message,
    'author': author,
    'emoji': emoji,
    'createdAt': createdAt.toIso8601String(),
    'updatedAt': updatedAt.toIso8601String(),
  };

  NoteModel copyWith({
    String? id,
    String? message,
    String? author,
    String? emoji,
    DateTime? createdAt,
    DateTime? updatedAt,
  }) {
    return NoteModel(
      id: id ?? this.id,
      message: message ?? this.message,
      author: author ?? this.author,
      emoji: emoji ?? this.emoji,
      createdAt: createdAt ?? this.createdAt,
      updatedAt: updatedAt ?? this.updatedAt,
    );
  }

  @override
  bool operator ==(Object other) =>
      identical(this, other) ||
      other is NoteModel &&
          runtimeType == other.runtimeType &&
          id == other.id;

  @override
  int get hashCode => id.hashCode;

  @override
  String toString() => 'NoteModel(id: $id, author: $author)';
}
```

---

## 5️⃣ Archivo: notesboard_remote_datasource.dart

```dart
// lib/features/notesboard/data/datasources/notesboard_remote_datasource.dart

import 'dart:convert';
import 'package:http/http.dart' as http;
import '../models/note_model.dart';
import '../../../../core/constants/api_constants.dart';

abstract class NotesBoardRemoteDataSource {
  Future<List<NoteModel>> getAllNotes({String? author});
  Future<NoteModel> getNoteById(String id);
  Future<NoteModel> createNote({
    required String message,
    required String author,
    String? emoji,
  });
  Future<void> updateNote(
    String id, {
    String? message,
    String? emoji,
  });
  Future<void> deleteNote(String id);
}

class NotesBoardRemoteDataSourceImpl implements NotesBoardRemoteDataSource {
  final http.Client _httpClient;

  NotesBoardRemoteDataSourceImpl({http.Client? httpClient})
      : _httpClient = httpClient ?? http.Client();

  @override
  Future<List<NoteModel>> getAllNotes({String? author}) async {
    try {
      String url = ApiConstants.notesBoardEndpoint;
      if (author != null) {
        url += '?author=$author';
      }

      final response = await _httpClient
          .get(
            Uri.parse(url),
            headers: ApiConstants.defaultHeaders,
          )
          .timeout(ApiConstants.receiveTimeout);

      if (response.statusCode == ApiConstants.successCode) {
        final json = jsonDecode(response.body);
        final items = (json['items'] as List)
            .map((item) => NoteModel.fromJson(item))
            .toList();
        return items;
      } else {
        throw _handleError(response.statusCode, response.body);
      }
    } catch (e) {
      rethrow;
    }
  }

  @override
  Future<NoteModel> getNoteById(String id) async {
    try {
      final response = await _httpClient
          .get(
            Uri.parse('${ApiConstants.notesBoardEndpoint}/$id'),
            headers: ApiConstants.defaultHeaders,
          )
          .timeout(ApiConstants.receiveTimeout);

      if (response.statusCode == ApiConstants.successCode) {
        return NoteModel.fromJson(jsonDecode(response.body));
      } else {
        throw _handleError(response.statusCode, response.body);
      }
    } catch (e) {
      rethrow;
    }
  }

  @override
  Future<NoteModel> createNote({
    required String message,
    required String author,
    String? emoji,
  }) async {
    try {
      final body = {
        'message': message,
        'author': author,
        'emoji': emoji ?? '💝',
      };

      final response = await _httpClient
          .post(
            Uri.parse(ApiConstants.notesBoardEndpoint),
            headers: ApiConstants.defaultHeaders,
            body: jsonEncode(body),
          )
          .timeout(ApiConstants.connectTimeout);

      if (response.statusCode == ApiConstants.createdCode) {
        return NoteModel.fromJson(jsonDecode(response.body));
      } else {
        throw _handleError(response.statusCode, response.body);
      }
    } catch (e) {
      rethrow;
    }
  }

  @override
  Future<void> updateNote(
    String id, {
    String? message,
    String? emoji,
  }) async {
    try {
      final body = <String, dynamic>{};
      if (message != null) body['message'] = message;
      if (emoji != null) body['emoji'] = emoji;

      if (body.isEmpty) {
        throw Exception('No hay campos para actualizar');
      }

      final response = await _httpClient
          .put(
            Uri.parse('${ApiConstants.notesBoardEndpoint}/$id'),
            headers: ApiConstants.defaultHeaders,
            body: jsonEncode(body),
          )
          .timeout(ApiConstants.connectTimeout);

      if (response.statusCode != ApiConstants.successCode) {
        throw _handleError(response.statusCode, response.body);
      }
    } catch (e) {
      rethrow;
    }
  }

  @override
  Future<void> deleteNote(String id) async {
    try {
      final response = await _httpClient
          .delete(
            Uri.parse('${ApiConstants.notesBoardEndpoint}/$id'),
            headers: ApiConstants.defaultHeaders,
          )
          .timeout(ApiConstants.connectTimeout);

      if (response.statusCode != ApiConstants.successCode) {
        throw _handleError(response.statusCode, response.body);
      }
    } catch (e) {
      rethrow;
    }
  }

  dynamic _handleError(int statusCode, String responseBody) {
    try {
      final error = jsonDecode(responseBody);
      final message = error['error'] ?? 'Error desconocido';
      
      switch (statusCode) {
        case ApiConstants.badRequestCode:
          return Exception('Error de validación: $message');
        case ApiConstants.unauthorizedCode:
          return Exception('No autorizado');
        case ApiConstants.notFoundCode:
          return Exception('No encontrado: $message');
        case ApiConstants.conflictCode:
          return Exception('Conflicto: $message');
        default:
          return Exception('Error en el servidor: $message');
      }
    } catch (_) {
      return Exception('Error HTTP $statusCode');
    }
  }
}
```

---

## 6️⃣ Archivo: notesboard_provider.dart

```dart
// lib/features/notesboard/presentation/providers/notesboard_provider.dart

import 'package:flutter_riverpod/flutter_riverpod.dart';
import '../../data/models/note_model.dart';
import '../../data/datasources/notesboard_remote_datasource.dart';

final remoteDataSourceProvider =
    Provider<NotesBoardRemoteDataSource>((ref) {
  return NotesBoardRemoteDataSourceImpl();
});

final notesBoardProvider =
    StateNotifierProvider<NotesBoardNotifier, AsyncValue<List<NoteModel>>>(
        (ref) {
  final dataSource = ref.watch(remoteDataSourceProvider);
  return NotesBoardNotifier(dataSource);
});

class NotesBoardNotifier extends StateNotifier<AsyncValue<List<NoteModel>>> {
  final NotesBoardRemoteDataSource _dataSource;

  NotesBoardNotifier(this._dataSource)
      : super(const AsyncValue.loading());

  Future<void> loadNotes({String? author}) async {
    state = const AsyncValue.loading();
    state = await AsyncValue.guard(
      () => _dataSource.getAllNotes(author: author),
    );
  }

  Future<void> addNote({
    required String message,
    required String author,
    String? emoji,
  }) async {
    try {
      await _dataSource.createNote(
        message: message,
        author: author,
        emoji: emoji,
      );
      await loadNotes();
    } catch (e) {
      state = AsyncValue.error(e, StackTrace.current);
    }
  }

  Future<void> removeNote(String id) async {
    try {
      await _dataSource.deleteNote(id);
      await loadNotes();
    } catch (e) {
      state = AsyncValue.error(e, StackTrace.current);
    }
  }

  Future<void> editNote(
    String id, {
    String? message,
    String? emoji,
  }) async {
    try {
      await _dataSource.updateNote(
        id,
        message: message,
        emoji: emoji,
      );
      await loadNotes();
    } catch (e) {
      state = AsyncValue.error(e, StackTrace.current);
    }
  }
}
```

---

## 7️⃣ main.dart

```dart
// lib/main.dart

import 'package:flutter/material.dart';
import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'features/notesboard/presentation/pages/notesboard_page.dart';

void main() {
  runApp(
    const ProviderScope(
      child: MyApp(),
    ),
  );
}

class MyApp extends StatelessWidget {
  const MyApp({Key? key}) : super(key: key);

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'APIDates - Pizarró de Notas',
      theme: ThemeData(
        primarySwatch: Colors.pink,
        useMaterial3: true,
        colorScheme: ColorScheme.fromSeed(
          seedColor: Colors.pink,
          brightness: Brightness.light,
        ),
      ),
      darkTheme: ThemeData(
        useMaterial3: true,
        colorScheme: ColorScheme.fromSeed(
          seedColor: Colors.pink,
          brightness: Brightness.dark,
        ),
      ),
      themeMode: ThemeMode.system,
      home: const NotesBoardPage(),
    );
  }
}
```

---

## 8️⃣ Validadores

```dart
// lib/core/utils/validators.dart

class NoteValidator {
  static const int minMessageLength = 5;
  static const int maxMessageLength = 2000;
  static const int minAuthorLength = 2;
  static const int maxAuthorLength = 100;

  static String? validateMessage(String? value) {
    if (value == null || value.isEmpty) {
      return 'El mensaje no puede estar vacío';
    }
    if (value.trim().isEmpty) {
      return 'El mensaje no puede contener solo espacios';
    }
    if (value.length < minMessageLength) {
      return 'Mínimo $minMessageLength caracteres';
    }
    if (value.length > maxMessageLength) {
      return 'Máximo $maxMessageLength caracteres';
    }
    return null;
  }

  static String? validateAuthor(String? value) {
    if (value == null || value.isEmpty) {
      return 'El nombre no puede estar vacío';
    }
    if (value.trim().isEmpty) {
      return 'El nombre no puede contener solo espacios';
    }
    if (value.length < minAuthorLength) {
      return 'Mínimo $minAuthorLength caracteres';
    }
    if (value.length > maxAuthorLength) {
      return 'Máximo $maxAuthorLength caracteres';
    }
    return null;
  }

  static bool isValidNote(String message, String author) {
    return validateMessage(message) == null &&
        validateAuthor(author) == null;
  }
}
```

---

## ✅ Checklist de Configuración

- [ ] Crear carpeta `lib/features/notesboard`
- [ ] Crear subcarpetas (`data`, `domain`, `presentation`)
- [ ] Copiar archivos de modelos
- [ ] Copiar archivo de datasource
- [ ] Copiar archivo de provider
- [ ] Instalar dependencias con `flutter pub get`
- [ ] Configurar URL base del API
- [ ] Crear widgets UI (NoteCard, NoteFormDialog)
- [ ] Probar con `flutter run`
- [ ] Verificar conexión con API real

---

## 🧪 Testing Local

```bash
# Ejecutar tests
flutter test

# Ejecutar con logs detallados
flutter run -v

# Compilar para release
flutter build apk
flutter build ios
```

---

## 📱 Variables de Entorno (Opcional)

Crea un archivo `.env`:

```
# Reemplaza con tu URL de API Gateway real
# Formato: https://[api-id].execute-api.[region].amazonaws.com/api
API_BASE_URL=https://abc123def456.execute-api.us-east-1.amazonaws.com/api
NOTESBOARD_ENDPOINT=/notesboard
API_TIMEOUT=30
# Nota: Este CRUD NO requiere autenticación
```

Y usa con el package `flutter_dotenv`:

```dart
import 'package:flutter_dotenv/flutter_dotenv.dart';

final apiUrl = dotenv.env['API_BASE_URL'] ?? 'https://default.com';
```

---

## 🚨 Troubleshooting

### Error: "Failed to connect to API"
- Verifica que la URL del API sea correcta
- Comprueba la conexión a Internet
- Revisa los headers HTTP

### Error: "Invalid JSON"
- Verifica que el API devuelve JSON válido
- Comprueba que los modelos Dart coinciden con la respuesta

### Error: "Null safety"
- Asegúrate de usar `flutter pub get`
- Regenera los archivos con `build_runner`

### Performance: "Slow list scrolling"
- Usa `ListView.builder` en lugar de `ListView`
- Implementa paginación
- Considera usar `Skeletons` mientras carga

---

## ✨ Siguiente Paso

Ahora puedes usar el ejemplo completo en `NOTESBOARD_INTEGRATION_EXAMPLES.md`

# 📋 Guía de Implementación Frontend - Notas de Pizarró

## 📑 Tabla de Contenidos
1. [Configuración Inicial](#configuración-inicial)
2. [Servicio API](#servicio-api)
3. [Implementación en Dart/Flutter](#implementación-en-dartflutter)
4. [Gestión de Estado](#gestión-de-estado)
5. [Componentes UI](#componentes-ui)
6. [Validación](#validación)
7. [Manejo de Errores](#manejo-de-errores)
8. [Ejemplos Completos](#ejemplos-completos)

---

## 🔧 Configuración Inicial

### Variables de Entorno
Crea un archivo `.env` o `constants.dart`:

```dart
class ApiConstants {
  // Reemplaza con tu URL base real del despliegue
  // Formato: https://[api-gateway-id].execute-api.[region].amazonaws.com/api
  static const String baseUrl = '${YOUR_API_GATEWAY_URL}/api';
  static const String notesBoardEndpoint = '$baseUrl/notesboard';
  static const int timeoutSeconds = 30;
  
  // Ejemplo de URL completa:
  // static const String baseUrl = 'https://abc123def456.execute-api.us-east-1.amazonaws.com/api';
}
```

### Headers HTTP
```dart
class ApiHeaders {
  static Map<String, String> getHeaders() {
    return {
      'Content-Type': 'application/json',
      'Accept': 'application/json',
      // Este CRUD NO requiere autenticación
      // No envíes 'Authorization' header
    };
  }
}
```

---

## 🌐 Servicio API

### Clase NoticesBoardService (Dart)

```dart
import 'package:http/http.dart' as http;
import 'dart:convert';

class NotesBoardService {
  // Reemplaza con tu URL del despliegue real
  // Formato: https://[api-gateway-id].execute-api.[region].amazonaws.com/api/notesboard
  static const String _baseUrl = '${ApiConstants.notesBoardEndpoint}';
  final http.Client _client;

  NotesBoardService({http.Client? client}) : _client = client ?? http.Client();

  Future<List<NoteModel>> getAllNotes({String? author}) async {
    try {
      String url = _baseUrl;
      if (author != null) {
        url += '?author=$author';
      }

      final response = await _client
          .get(
            Uri.parse(url),
            headers: {'Content-Type': 'application/json'},
          )
          .timeout(const Duration(seconds: 30));

      if (response.statusCode == 200) {
        final json = jsonDecode(response.body);
        final items = (json['items'] as List)
            .map((item) => NoteModel.fromJson(item))
            .toList();
        return items;
      } else {
        throw ApiException(
          message: 'Error al obtener notas: ${response.statusCode}',
          statusCode: response.statusCode,
        );
      }
    } on SocketException {
      throw ApiException(message: 'No hay conexión a Internet');
    } catch (e) {
      throw ApiException(message: 'Error: ${e.toString()}');
    }
  }

  Future<NoteModel> getNoteById(String id) async {
    try {
      final response = await _client
          .get(
            Uri.parse('$_baseUrl/$id'),
            headers: {'Content-Type': 'application/json'},
          )
          .timeout(const Duration(seconds: 30));

      if (response.statusCode == 200) {
        return NoteModel.fromJson(jsonDecode(response.body));
      } else if (response.statusCode == 404) {
        throw ApiException(message: 'Nota no encontrada');
      } else {
        throw ApiException(message: 'Error al obtener la nota');
      }
    } catch (e) {
      throw ApiException(message: 'Error: ${e.toString()}');
    }
  }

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

      final response = await _client
          .post(
            Uri.parse(_baseUrl),
            headers: {'Content-Type': 'application/json'},
            body: jsonEncode(body),
          )
          .timeout(const Duration(seconds: 30));

      if (response.statusCode == 201) {
        final json = jsonDecode(response.body);
        return NoteModel.fromJson(json);
      } else if (response.statusCode == 400) {
        final error = jsonDecode(response.body);
        throw ApiException(message: error['error'] ?? 'Error de validación');
      } else {
        throw ApiException(message: 'Error al crear la nota');
      }
    } catch (e) {
      throw ApiException(message: 'Error: ${e.toString()}');
    }
  }

  Future<void> updateNote(
    String id, {
    String? message,
    String? author,
    String? emoji,
  }) async {
    try {
      final body = <String, dynamic>{};
      if (message != null) body['message'] = message;
      if (author != null) body['author'] = author;
      if (emoji != null) body['emoji'] = emoji;

      if (body.isEmpty) {
        throw ApiException(message: 'No hay campos para actualizar');
      }

      final response = await _client
          .put(
            Uri.parse('$_baseUrl/$id'),
            headers: {'Content-Type': 'application/json'},
            body: jsonEncode(body),
          )
          .timeout(const Duration(seconds: 30));

      if (response.statusCode == 200) {
        return;
      } else if (response.statusCode == 404) {
        throw ApiException(message: 'Nota no encontrada');
      } else {
        throw ApiException(message: 'Error al actualizar la nota');
      }
    } catch (e) {
      throw ApiException(message: 'Error: ${e.toString()}');
    }
  }

  Future<void> deleteNote(String id) async {
    try {
      final response = await _client
          .delete(
            Uri.parse('$_baseUrl/$id'),
            headers: {'Content-Type': 'application/json'},
          )
          .timeout(const Duration(seconds: 30));

      if (response.statusCode == 200) {
        return;
      } else if (response.statusCode == 404) {
        throw ApiException(message: 'Nota no encontrada');
      } else {
        throw ApiException(message: 'Error al eliminar la nota');
      }
    } catch (e) {
      throw ApiException(message: 'Error: ${e.toString()}');
    }
  }
}
```

---

## 📦 Modelo de Datos

### NoteModel.dart

```dart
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
      id: json['id'],
      message: json['message'],
      author: json['author'],
      emoji: json['emoji'] ?? '💝',
      createdAt: DateTime.parse(json['createdAt']),
      updatedAt: DateTime.parse(json['updatedAt']),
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

  String get formattedDate {
    return createdAt.toString().split('.')[0];
  }

  bool isRecent() {
    return DateTime.now().difference(createdAt).inDays < 7;
  }
}
```

---

## 🏗️ Gestión de Estado

### Con Provider (Recomendado)

```dart
import 'package:flutter/material.dart';
import 'package:flutter_riverpod/flutter_riverpod.dart';

final notesBoardProvider = StateNotifierProvider<
    NotesBoardNotifier,
    AsyncValue<List<NoteModel>>>((ref) {
  return NotesBoardNotifier(NotesBoardService());
});

class NotesBoardNotifier extends StateNotifier<AsyncValue<List<NoteModel>>> {
  final NotesBoardService _service;

  NotesBoardNotifier(this._service) : super(const AsyncValue.loading());

  Future<void> loadNotes({String? author}) async {
    state = const AsyncValue.loading();
    state = await AsyncValue.guard(
      () => _service.getAllNotes(author: author),
    );
  }

  Future<void> addNote({
    required String message,
    required String author,
    String? emoji,
  }) async {
    try {
      await _service.createNote(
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
      await _service.deleteNote(id);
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
      await _service.updateNote(id, message: message, emoji: emoji);
      await loadNotes();
    } catch (e) {
      state = AsyncValue.error(e, StackTrace.current);
    }
  }
}
```

---

## 🎨 Componentes UI

### Pantalla Principal - NotesBoardScreen

```dart
class NotesBoardScreen extends ConsumerWidget {
  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final notesAsync = ref.watch(notesBoardProvider);

    return Scaffold(
      appBar: AppBar(
        title: const Text('💝 Pizarró de Notas'),
        elevation: 0,
        backgroundColor: Colors.pink.shade100,
      ),
      floatingActionButton: FloatingActionButton(
        onPressed: () => _showAddNoteDialog(context, ref),
        backgroundColor: Colors.pink.shade400,
        child: const Icon(Icons.add),
      ),
      body: notesAsync.when(
        loading: () => const Center(child: CircularProgressIndicator()),
        error: (error, stack) => Center(
          child: Text('Error: $error'),
        ),
        data: (notes) => notes.isEmpty
            ? _buildEmptyState()
            : ListView.builder(
                padding: const EdgeInsets.all(16),
                itemCount: notes.length,
                itemBuilder: (context, index) {
                  return NoteCard(
                    note: notes[index],
                    onEdit: () => _showEditNoteDialog(
                      context,
                      ref,
                      notes[index],
                    ),
                    onDelete: () => _confirmDelete(context, ref, notes[index].id),
                  );
                },
              ),
      ),
    );
  }

  Widget _buildEmptyState() {
    return Center(
      child: Column(
        mainAxisAlignment: MainAxisAlignment.center,
        children: [
          Text(
            '💭',
            style: TextStyle(fontSize: 64),
          ),
          const SizedBox(height: 16),
          const Text(
            'No hay notas aún',
            style: TextStyle(fontSize: 18, fontWeight: FontWeight.bold),
          ),
          const SizedBox(height: 8),
          const Text(
            'Crea tu primer mensaje romántico',
            style: TextStyle(color: Colors.grey),
          ),
        ],
      ),
    );
  }

  void _showAddNoteDialog(BuildContext context, WidgetRef ref) {
    final messageController = TextEditingController();
    final authorController = TextEditingController();
    String selectedEmoji = '💝';

    showDialog(
      context: context,
      builder: (context) => AlertDialog(
        title: const Text('Nueva Nota 💝'),
        content: SingleChildScrollView(
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              TextField(
                controller: messageController,
                maxLines: 4,
                decoration: InputDecoration(
                  hintText: 'Tu mensaje...',
                  border: OutlineInputBorder(
                    borderRadius: BorderRadius.circular(8),
                  ),
                ),
              ),
              const SizedBox(height: 16),
              TextField(
                controller: authorController,
                decoration: InputDecoration(
                  hintText: 'Tu nombre',
                  border: OutlineInputBorder(
                    borderRadius: BorderRadius.circular(8),
                  ),
                ),
              ),
              const SizedBox(height: 16),
              _buildEmojiSelector((emoji) {
                selectedEmoji = emoji;
              }),
            ],
          ),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(context),
            child: const Text('Cancelar'),
          ),
          ElevatedButton(
            onPressed: () {
              if (messageController.text.isEmpty ||
                  authorController.text.isEmpty) {
                ScaffoldMessenger.of(context).showSnackBar(
                  const SnackBar(content: Text('Completa todos los campos')),
                );
                return;
              }

              ref.read(notesBoardProvider.notifier).addNote(
                message: messageController.text,
                author: authorController.text,
                emoji: selectedEmoji,
              );

              Navigator.pop(context);
            },
            child: const Text('Guardar'),
          ),
        ],
      ),
    );
  }

  void _showEditNoteDialog(
    BuildContext context,
    WidgetRef ref,
    NoteModel note,
  ) {
    final messageController = TextEditingController(text: note.message);
    String selectedEmoji = note.emoji;

    showDialog(
      context: context,
      builder: (context) => AlertDialog(
        title: const Text('Editar Nota'),
        content: SingleChildScrollView(
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              TextField(
                controller: messageController,
                maxLines: 4,
                decoration: InputDecoration(
                  border: OutlineInputBorder(
                    borderRadius: BorderRadius.circular(8),
                  ),
                ),
              ),
              const SizedBox(height: 16),
              _buildEmojiSelector((emoji) {
                selectedEmoji = emoji;
              }),
            ],
          ),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(context),
            child: const Text('Cancelar'),
          ),
          ElevatedButton(
            onPressed: () {
              ref.read(notesBoardProvider.notifier).editNote(
                note.id,
                message: messageController.text,
                emoji: selectedEmoji,
              );
              Navigator.pop(context);
            },
            child: const Text('Guardar'),
          ),
        ],
      ),
    );
  }

  void _confirmDelete(BuildContext context, WidgetRef ref, String id) {
    showDialog(
      context: context,
      builder: (context) => AlertDialog(
        title: const Text('¿Eliminar nota?'),
        content: const Text('Esta acción no se puede deshacer'),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(context),
            child: const Text('Cancelar'),
          ),
          ElevatedButton(
            onPressed: () {
              ref.read(notesBoardProvider.notifier).removeNote(id);
              Navigator.pop(context);
            },
            style: ElevatedButton.styleFrom(
              backgroundColor: Colors.red,
            ),
            child: const Text('Eliminar'),
          ),
        ],
      ),
    );
  }

  Widget _buildEmojiSelector(Function(String) onSelect) {
    final emojis = ['💝', '💕', '💖', '💗', '💓', '💞', '🌹', '✨', '💫'];
    return Wrap(
      spacing: 8,
      children: emojis
          .map(
            (emoji) => GestureDetector(
              onTap: () => onSelect(emoji),
              child: Container(
                padding: const EdgeInsets.all(8),
                decoration: BoxDecoration(
                  border: Border.all(color: Colors.pink),
                  borderRadius: BorderRadius.circular(8),
                ),
                child: Text(emoji, style: const TextStyle(fontSize: 24)),
              ),
            ),
          )
          .toList(),
    );
  }
}
```

### Tarjeta de Nota - NoteCard

```dart
class NoteCard extends StatelessWidget {
  final NoteModel note;
  final VoidCallback onEdit;
  final VoidCallback onDelete;

  const NoteCard({
    required this.note,
    required this.onEdit,
    required this.onDelete,
  });

  @override
  Widget build(BuildContext context) {
    return Card(
      margin: const EdgeInsets.only(bottom: 16),
      shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(12)),
      elevation: 2,
      child: Container(
        decoration: BoxDecoration(
          borderRadius: BorderRadius.circular(12),
          gradient: LinearGradient(
            colors: [
              Colors.pink.shade50,
              Colors.red.shade50,
            ],
          ),
        ),
        child: Padding(
          padding: const EdgeInsets.all(16),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Row(
                mainAxisAlignment: MainAxisAlignment.spaceBetween,
                children: [
                  Row(
                    children: [
                      Text(
                        note.emoji,
                        style: const TextStyle(fontSize: 32),
                      ),
                      const SizedBox(width: 12),
                      Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Text(
                            note.author,
                            style: const TextStyle(
                              fontWeight: FontWeight.bold,
                              fontSize: 16,
                            ),
                          ),
                          Text(
                            note.formattedDate,
                            style: TextStyle(
                              color: Colors.grey.shade600,
                              fontSize: 12,
                            ),
                          ),
                        ],
                      ),
                    ],
                  ),
                  PopupMenuButton(
                    itemBuilder: (context) => [
                      PopupMenuItem(
                        onTap: onEdit,
                        child: const Row(
                          children: [
                            Icon(Icons.edit, size: 18),
                            SizedBox(width: 8),
                            Text('Editar'),
                          ],
                        ),
                      ),
                      PopupMenuItem(
                        onTap: onDelete,
                        child: const Row(
                          children: [
                            Icon(Icons.delete, color: Colors.red, size: 18),
                            SizedBox(width: 8),
                            Text('Eliminar'),
                          ],
                        ),
                      ),
                    ],
                  ),
                ],
              ),
              const SizedBox(height: 12),
              Text(
                note.message,
                style: const TextStyle(fontSize: 15, height: 1.6),
              ),
              if (note.isRecent())
                Padding(
                  padding: const EdgeInsets.only(top: 12),
                  child: Container(
                    padding: const EdgeInsets.symmetric(
                      horizontal: 8,
                      vertical: 4,
                    ),
                    decoration: BoxDecoration(
                      color: Colors.pink.shade200,
                      borderRadius: BorderRadius.circular(4),
                    ),
                    child: const Text(
                      '✨ Reciente',
                      style: TextStyle(fontSize: 12, color: Colors.white),
                    ),
                  ),
                ),
            ],
          ),
        ),
      ),
    );
  }
}
```

---

## ✅ Validación

### NoteValidator.dart

```dart
class NoteValidator {
  static const int minMessageLength = 5;
  static const int maxMessageLength = 2000;
  static const int minAuthorLength = 2;
  static const int maxAuthorLength = 100;

  static String? validateMessage(String? value) {
    if (value == null || value.isEmpty) {
      return 'El mensaje no puede estar vacío';
    }
    if (value.length < minMessageLength) {
      return 'El mensaje debe tener al menos $minMessageLength caracteres';
    }
    if (value.length > maxMessageLength) {
      return 'El mensaje no puede exceder $maxMessageLength caracteres';
    }
    return null;
  }

  static String? validateAuthor(String? value) {
    if (value == null || value.isEmpty) {
      return 'El nombre no puede estar vacío';
    }
    if (value.length < minAuthorLength) {
      return 'El nombre debe tener al menos $minAuthorLength caracteres';
    }
    if (value.length > maxAuthorLength) {
      return 'El nombre no puede exceder $maxAuthorLength caracteres';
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

## ⚠️ Manejo de Errores

### ApiException.dart

```dart
class ApiException implements Exception {
  final String message;
  final int? statusCode;
  final dynamic originalError;

  ApiException({
    required this.message,
    this.statusCode,
    this.originalError,
  });

  @override
  String toString() => message;

  bool get isNetworkError => originalError is SocketException;
  bool get isNotFound => statusCode == 404;
  bool get isValidationError => statusCode == 400;
  bool get isUnauthorized => statusCode == 401;
  bool get isServerError => statusCode != null && statusCode! >= 500;

  String getReadableError() {
    if (isNetworkError) {
      return 'No hay conexión a Internet. Verifica tu conexión y vuelve a intentar.';
    }
    if (isNotFound) {
      return 'La nota no fue encontrada.';
    }
    if (isValidationError) {
      return 'Los datos enviados no son válidos. $message';
    }
    if (isUnauthorized) {
      return 'No tienes permiso para realizar esta acción.';
    }
    if (isServerError) {
      return 'Error en el servidor. Por favor intenta más tarde.';
    }
    return message;
  }
}
```

---

## 📚 Ejemplos Completos

Ver archivo: `NOTESBOARD_INTEGRATION_EXAMPLES.md`

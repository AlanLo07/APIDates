# 📚 Ejemplos de Integración - Notas de Pizarró

## 1️⃣ Ejemplo Básico - Obtener Notas

```dart
// En tu pantalla
class SimpleNotesScreen extends StatefulWidget {
  @override
  State<SimpleNotesScreen> createState() => _SimpleNotesScreenState();
}

class _SimpleNotesScreenState extends State<SimpleNotesScreen> {
  final _service = NotesBoardService();
  late Future<List<NoteModel>> _notesFuture;

  @override
  void initState() {
    super.initState();
    _notesFuture = _service.getAllNotes();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('Mis Notas')),
      body: FutureBuilder<List<NoteModel>>(
        future: _notesFuture,
        builder: (context, snapshot) {
          if (snapshot.connectionState == ConnectionState.waiting) {
            return const Center(child: CircularProgressIndicator());
          }

          if (snapshot.hasError) {
            return Center(
              child: Text('Error: ${snapshot.error}'),
            );
          }

          final notes = snapshot.data ?? [];

          return ListView.builder(
            itemCount: notes.length,
            itemBuilder: (context, index) {
              final note = notes[index];
              return ListTile(
                leading: Text(note.emoji, style: const TextStyle(fontSize: 24)),
                title: Text(note.author),
                subtitle: Text(note.message),
              );
            },
          );
        },
      ),
    );
  }
}
```

---

## 2️⃣ Ejemplo - Crear Nota Simple

```dart
Future<void> createSimpleNote() async {
  final service = NotesBoardService();

  try {
    final note = await service.createNote(
      message: "Te amo cada día más",
      author: "Alan",
      emoji: "💝",
    );

    print("Nota creada: ${note.id}");
  } catch (e) {
    print("Error: $e");
  }
}
```

---

## 3️⃣ Ejemplo - Stream de Notas (Tiempo Real)

```dart
class RealtimeNotesScreen extends ConsumerWidget {
  @override
  Widget build(BuildContext context, WidgetRef ref) {
    return StreamBuilder<List<NoteModel>>(
      stream: _notesStream(),
      builder: (context, snapshot) {
        if (snapshot.connectionState == ConnectionState.waiting) {
          return const Center(child: CircularProgressIndicator());
        }

        if (snapshot.hasError) {
          return Center(child: Text('Error: ${snapshot.error}'));
        }

        final notes = snapshot.data ?? [];

        return ListView.builder(
          itemCount: notes.length,
          itemBuilder: (context, index) {
            return AnimatedNoteCard(note: notes[index]);
          },
        );
      },
    );
  }

  Stream<List<NoteModel>> _notesStream() async* {
    final service = NotesBoardService();
    while (true) {
      try {
        final notes = await service.getAllNotes();
        yield notes;
        await Future.delayed(const Duration(seconds: 5));
      } catch (e) {
        yield [];
      }
    }
  }
}

class AnimatedNoteCard extends StatefulWidget {
  final NoteModel note;

  const AnimatedNoteCard({required this.note});

  @override
  State<AnimatedNoteCard> createState() => _AnimatedNoteCardState();
}

class _AnimatedNoteCardState extends State<AnimatedNoteCard>
    with SingleTickerProviderStateMixin {
  late AnimationController _controller;
  late Animation<Offset> _offsetAnimation;

  @override
  void initState() {
    super.initState();
    _controller = AnimationController(
      duration: const Duration(milliseconds: 500),
      vsync: this,
    );
    _offsetAnimation = Tween<Offset>(
      begin: const Offset(0.0, 0.5),
      end: Offset.zero,
    ).animate(CurvedAnimation(parent: _controller, curve: Curves.easeOut));
    _controller.forward();
  }

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return SlideTransition(
      position: _offsetAnimation,
      child: Card(
        margin: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
        child: Padding(
          padding: const EdgeInsets.all(16),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Row(
                children: [
                  Text(widget.note.emoji, style: const TextStyle(fontSize: 32)),
                  const SizedBox(width: 12),
                  Expanded(
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Text(
                          widget.note.author,
                          style: const TextStyle(fontWeight: FontWeight.bold),
                        ),
                        Text(
                          widget.note.formattedDate,
                          style: const TextStyle(fontSize: 12, color: Colors.grey),
                        ),
                      ],
                    ),
                  ),
                ],
              ),
              const SizedBox(height: 12),
              Text(widget.note.message),
            ],
          ),
        ),
      ),
    );
  }
}
```

---

## 4️⃣ Ejemplo - Filtrar por Autor

```dart
class AuthorFilterScreen extends ConsumerWidget {
  final String selectedAuthor;

  const AuthorFilterScreen({required this.selectedAuthor});

  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final notesAsync = ref.watch(
      notesBoardProvider.select(
        (state) => state.whenData(
          (notes) => notes
              .where((note) => note.author == selectedAuthor)
              .toList(),
        ),
      ),
    );

    return Scaffold(
      appBar: AppBar(title: Text('Notas de $selectedAuthor')),
      body: notesAsync.when(
        loading: () => const Center(child: CircularProgressIndicator()),
        error: (error, stack) => Center(child: Text('Error: $error')),
        data: (notes) => notes.isEmpty
            ? const Center(child: Text('Sin notas'))
            : ListView.builder(
                itemCount: notes.length,
                itemBuilder: (context, index) {
                  final note = notes[index];
                  return ListTile(
                    leading: Text(note.emoji),
                    title: Text(note.message),
                    subtitle: Text(note.formattedDate),
                  );
                },
              ),
      ),
    );
  }
}
```

---

## 5️⃣ Ejemplo - Búsqueda de Notas

```dart
class NotesSearchScreen extends ConsumerWidget {
  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final searchQuery = ref.watch(searchQueryProvider);
    final allNotes = ref.watch(notesBoardProvider);

    final filteredNotes = allNotes.whenData((notes) {
      if (searchQuery.isEmpty) return notes;

      return notes
          .where((note) =>
              note.message.toLowerCase().contains(searchQuery.toLowerCase()) ||
              note.author.toLowerCase().contains(searchQuery.toLowerCase()))
          .toList();
    });

    return Scaffold(
      appBar: AppBar(
        title: TextField(
          onChanged: (value) {
            ref.read(searchQueryProvider.notifier).state = value;
          },
          decoration: InputDecoration(
            hintText: 'Buscar notas...',
            border: InputBorder.none,
            suffixIcon: const Icon(Icons.search),
          ),
        ),
      ),
      body: filteredNotes.when(
        loading: () => const Center(child: CircularProgressIndicator()),
        error: (error, stack) => Center(child: Text('Error: $error')),
        data: (notes) => notes.isEmpty
            ? const Center(child: Text('No hay resultados'))
            : ListView.builder(
                itemCount: notes.length,
                itemBuilder: (context, index) {
                  return NoteCard(note: notes[index]);
                },
              ),
      ),
    );
  }
}

final searchQueryProvider = StateProvider<String>((ref) => '');
```

---

## 6️⃣ Ejemplo - CRUD Completo

```dart
class FullNotesCrudScreen extends ConsumerStatefulWidget {
  @override
  ConsumerState<FullNotesCrudScreen> createState() =>
      _FullNotesCrudScreenState();
}

class _FullNotesCrudScreenState extends ConsumerState<FullNotesCrudScreen> {
  late TextEditingController _messageController;
  late TextEditingController _authorController;

  @override
  void initState() {
    super.initState();
    _messageController = TextEditingController();
    _authorController = TextEditingController();
    
    // Cargar notas al iniciar
    Future.microtask(
      () => ref.read(notesBoardProvider.notifier).loadNotes(),
    );
  }

  @override
  void dispose() {
    _messageController.dispose();
    _authorController.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final notesAsync = ref.watch(notesBoardProvider);

    return Scaffold(
      appBar: AppBar(
        title: const Text('💝 Pizarró de Amor'),
        actions: [
          IconButton(
            icon: const Icon(Icons.refresh),
            onPressed: () {
              ref.read(notesBoardProvider.notifier).loadNotes();
            },
          ),
        ],
      ),
      floatingActionButton: FloatingActionButton(
        onPressed: () => _showAddDialog(context, ref),
        child: const Icon(Icons.add),
      ),
      body: notesAsync.when(
        loading: () => const Center(child: CircularProgressIndicator()),
        error: (error, stack) => Center(
          child: Column(
            mainAxisAlignment: MainAxisAlignment.center,
            children: [
              const Icon(Icons.error_outline, size: 48, color: Colors.red),
              const SizedBox(height: 16),
              Text(error.toString()),
              const SizedBox(height: 16),
              ElevatedButton(
                onPressed: () {
                  ref.read(notesBoardProvider.notifier).loadNotes();
                },
                child: const Text('Reintentar'),
              ),
            ],
          ),
        ),
        data: (notes) => notes.isEmpty
            ? _buildEmptyState(context, ref)
            : ListView.builder(
                padding: const EdgeInsets.all(16),
                itemCount: notes.length,
                itemBuilder: (context, index) {
                  final note = notes[index];
                  return Dismissible(
                    key: Key(note.id),
                    direction: DismissDirection.endToStart,
                    confirmDismiss: (direction) => _confirmDelete(context),
                    onDismissed: (direction) {
                      ref.read(notesBoardProvider.notifier).removeNote(note.id);
                      ScaffoldMessenger.of(context).showSnackBar(
                        SnackBar(
                          content: const Text('Nota eliminada'),
                          action: SnackBarAction(
                            label: 'Deshacer',
                            onPressed: () {
                              ref
                                  .read(notesBoardProvider.notifier)
                                  .loadNotes();
                            },
                          ),
                        ),
                      );
                    },
                    background: Container(
                      color: Colors.red,
                      alignment: Alignment.centerRight,
                      padding: const EdgeInsets.only(right: 16),
                      child: const Icon(Icons.delete, color: Colors.white),
                    ),
                    child: GestureDetector(
                      onTap: () => _showEditDialog(context, ref, note),
                      child: NoteCard(
                        note: note,
                        onEdit: () => _showEditDialog(context, ref, note),
                        onDelete: () => _confirmDeleteNote(context, ref, note.id),
                      ),
                    ),
                  );
                },
              ),
      ),
    );
  }

  Widget _buildEmptyState(BuildContext context, WidgetRef ref) {
    return Center(
      child: Column(
        mainAxisAlignment: MainAxisAlignment.center,
        children: [
          const Text('💭', style: TextStyle(fontSize: 64)),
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
          const SizedBox(height: 32),
          ElevatedButton.icon(
            onPressed: () => _showAddDialog(context, ref),
            icon: const Icon(Icons.add),
            label: const Text('Crear Nota'),
          ),
        ],
      ),
    );
  }

  void _showAddDialog(BuildContext context, WidgetRef ref) {
    _messageController.clear();
    _authorController.clear();

    showDialog(
      context: context,
      builder: (context) => AlertDialog(
        title: const Text('Nueva Nota 💝'),
        content: SingleChildScrollView(
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              TextField(
                controller: _messageController,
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
                controller: _authorController,
                decoration: InputDecoration(
                  hintText: 'Tu nombre',
                  border: OutlineInputBorder(
                    borderRadius: BorderRadius.circular(8),
                  ),
                ),
              ),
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
              if (_validateForm()) {
                ref.read(notesBoardProvider.notifier).addNote(
                  message: _messageController.text,
                  author: _authorController.text,
                );
                Navigator.pop(context);
                ScaffoldMessenger.of(context).showSnackBar(
                  const SnackBar(content: Text('Nota creada con éxito')),
                );
              }
            },
            child: const Text('Guardar'),
          ),
        ],
      ),
    );
  }

  void _showEditDialog(BuildContext context, WidgetRef ref, NoteModel note) {
    _messageController.text = note.message;

    showDialog(
      context: context,
      builder: (context) => AlertDialog(
        title: const Text('Editar Nota'),
        content: TextField(
          controller: _messageController,
          maxLines: 4,
          decoration: InputDecoration(
            border: OutlineInputBorder(
              borderRadius: BorderRadius.circular(8),
            ),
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
                message: _messageController.text,
              );
              Navigator.pop(context);
              ScaffoldMessenger.of(context).showSnackBar(
                const SnackBar(content: Text('Nota actualizada')),
              );
            },
            child: const Text('Guardar'),
          ),
        ],
      ),
    );
  }

  Future<bool?> _confirmDelete(BuildContext context) {
    return showDialog<bool>(
      context: context,
      builder: (context) => AlertDialog(
        title: const Text('¿Eliminar nota?'),
        content: const Text('Esta acción no se puede deshacer'),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(context, false),
            child: const Text('Cancelar'),
          ),
          ElevatedButton(
            onPressed: () => Navigator.pop(context, true),
            style: ElevatedButton.styleFrom(backgroundColor: Colors.red),
            child: const Text('Eliminar'),
          ),
        ],
      ),
    );
  }

  void _confirmDeleteNote(BuildContext context, WidgetRef ref, String id) {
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
            style: ElevatedButton.styleFrom(backgroundColor: Colors.red),
            child: const Text('Eliminar'),
          ),
        ],
      ),
    );
  }

  bool _validateForm() {
    if (_messageController.text.isEmpty) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Por favor ingresa un mensaje')),
      );
      return false;
    }

    if (_authorController.text.isEmpty) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Por favor ingresa tu nombre')),
      );
      return false;
    }

    if (_messageController.text.length < 5) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('El mensaje debe tener al menos 5 caracteres')),
      );
      return false;
    }

    return true;
  }
}
```

---

## 7️⃣ Ejemplo - Paginación

```dart
class PaginatedNotesScreen extends ConsumerWidget {
  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final paginatedNotes = ref.watch(paginatedNotesProvider);

    return Scaffold(
      appBar: AppBar(title: const Text('Notas (Paginadas)')),
      body: paginatedNotes.when(
        loading: () => const Center(child: CircularProgressIndicator()),
        error: (error, stack) => Center(child: Text('Error: $error')),
        data: (data) => Column(
          children: [
            Expanded(
              child: ListView.builder(
                itemCount: data['items'].length,
                itemBuilder: (context, index) {
                  final note = data['items'][index];
                  return NoteCard(note: note);
                },
              ),
            ),
            Padding(
              padding: const EdgeInsets.all(16),
              child: Row(
                mainAxisAlignment: MainAxisAlignment.spaceBetween,
                children: [
                  if (data['hasPrevious'])
                    ElevatedButton(
                      onPressed: () {
                        ref.read(paginatedNotesProvider.notifier).previousPage();
                      },
                      child: const Text('Anterior'),
                    ),
                  Text('Página ${data['currentPage']}'),
                  if (data['hasNext'])
                    ElevatedButton(
                      onPressed: () {
                        ref.read(paginatedNotesProvider.notifier).nextPage();
                      },
                      child: const Text('Siguiente'),
                    ),
                ],
              ),
            ),
          ],
        ),
      ),
    );
  }
}
```

---

## 8️⃣ Ejemplo - Testing

```dart
// test/services/notesboard_service_test.dart

void main() {
  group('NotesBoardService', () {
    late MockHttpClient mockHttpClient;
    late NotesBoardService service;

    setUp(() {
      mockHttpClient = MockHttpClient();
      service = NotesBoardService(client: mockHttpClient);
    });

    test('getAllNotes retorna lista de notas', () async {
      final mockResponse = '''
      {
        "items": [
          {
            "id": "1",
            "message": "Test message",
            "author": "Test Author",
            "emoji": "💝",
            "createdAt": "2026-12-04T11:41:23Z",
            "updatedAt": "2026-12-04T11:41:23Z"
          }
        ],
        "count": 1
      }
      ''';

      when(
        mockHttpClient.get(any, headers: anyNamed('headers')),
      ).thenAnswer(
        (_) async => http.Response(mockResponse, 200),
      );

      final result = await service.getAllNotes();

      expect(result, isA<List<NoteModel>>());
      expect(result.length, 1);
      expect(result.first.message, 'Test message');
    });

    test('createNote crea una nota exitosamente', () async {
      final mockResponse = '''
      {
        "id": "1",
        "message": "New note",
        "author": "Alan",
        "emoji": "💝",
        "createdAt": "2026-12-04T11:41:23Z",
        "updatedAt": "2026-12-04T11:41:23Z"
      }
      ''';

      when(
        mockHttpClient.post(any, headers: anyNamed('headers'), body: anyNamed('body')),
      ).thenAnswer(
        (_) async => http.Response(mockResponse, 201),
      );

      final result = await service.createNote(
        message: 'New note',
        author: 'Alan',
      );

      expect(result, isA<NoteModel>());
      expect(result.message, 'New note');
    });

    test('deleteNote elimina una nota', () async {
      when(
        mockHttpClient.delete(any, headers: anyNamed('headers')),
      ).thenAnswer(
        (_) async => http.Response('', 200),
      );

      await service.deleteNote('1');

      verify(mockHttpClient.delete(any, headers: anyNamed('headers'))).called(1);
    });
  });
}
```

---

## Próximos Pasos

1. Copia estos ejemplos a tu proyecto Flutter
2. Ajusta la URL base del API con tu despliegue real:
   ```dart
   // Reemplaza con tu API Gateway URL
   // Formato: https://[api-id].execute-api.[region].amazonaws.com/api
   static const String baseUrl = 'YOUR_API_GATEWAY_URL_HERE/api';
   ```
3. Instala las dependencias necesarias:
   ```yaml
   dependencies:
     flutter_riverpod: ^2.0.0
     http: ^1.1.0
   ```
4. Prueba primero con un servicio mock
5. Integra con tu pantalla principal
6. Este CRUD **no requiere autenticación** (a diferencia de otros CRUD del proyecto)

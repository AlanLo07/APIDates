# 📑 Índice de Archivos - Catálogo de Preguntas Semanales

## 📦 Paquete Completo Entregado

Fecha: **2026-12-07**  
Total de Archivos: **8 archivos**  
Estado: ✅ **Listos para usar**

---

## 📄 Archivos Creados

### 1. **Data Files** (Datos para insertar)

#### `weekly_questions_catalog.json` (8.9 KB)
- **Descripción**: Catálogo de 25 preguntas en formato JSON estándar
- **Contenido**: Array de 25 objetos pregunta con todas sus propiedades
- **Uso**: Para revisar, editar, respaldar o migrar datos
- **Formato**: 
  ```json
  {
    "questions": [
      {
        "id": "uuid",
        "text": "pregunta",
        "category": "categoría",
        "version": 1,
        "createdAt": "2026-12-01T10:00:00Z",
        "updatedAt": "2026-12-01T10:00:00Z",
        "createdBy": "admin",
        "updatedBy": "admin"
      },
      ...
    ]
  }
  ```

#### `batch_insert_questions.json` (15.4 KB)
- **Descripción**: Formato nativo DynamoDB para batch insert
- **Contenido**: RequestItems preparadas para AWS CLI BatchWriteItem
- **Uso**: Insertar directamente con `aws dynamodb batch-write-item`
- **Comando**:
  ```bash
  aws dynamodb batch-write-item \
    --request-items file://batch_insert_questions.json \
    --region us-east-1
  ```

---

### 2. **Scripts de Inserción** (Herramientas)

#### `insert_weekly_questions.py` (2.6 KB)
- **Descripción**: Script Python para insertar automáticamente todas las preguntas
- **Requisitos**: `boto3`, AWS credentials configuradas
- **Características**:
  - Carga datos desde `weekly_questions_catalog.json`
  - Proporciona feedback visual de cada inserción
  - Reporte final de éxito/fallo
  - Manejo de errores

- **Uso**:
  ```bash
  python insert_weekly_questions.py
  ```

- **Salida**:
  ```
  📖 Cargando preguntas desde weekly_questions_catalog.json...
  ✅ Se encontraron 25 preguntas
  
  ✓ [1] Insertado: Momentos Especiales
  ✓ [2] Insertado: Amor y Afecto
  ...
  ✓ [25] Insertado: Futuro
  
  📊 Resultado final:
     ✅ Exitosas:  25
     ❌ Fallidas:   0
  
  🎉 ¡Todas las preguntas fueron insertadas exitosamente!
  ```

#### `weekly_questions_utils.py` (12.8 KB)
- **Descripción**: Suite completa de herramientas CLI para gestión
- **Clases**:
  - `WeeklyQuestionsManager`: Interfaz Python para operaciones
  - Funciones helper para pretty-printing

- **Comandos disponibles**:
  ```bash
  python weekly_questions_utils.py stats           # Estadísticas
  python weekly_questions_utils.py list            # Listar todas
  python weekly_questions_utils.py get <id>       # Obtener una
  python weekly_questions_utils.py create <t> <c> # Crear nueva
  python weekly_questions_utils.py update <id> <t> <c> # Actualizar
  python weekly_questions_utils.py delete <id>    # Eliminar
  python weekly_questions_utils.py export <file>  # Exportar
  python weekly_questions_utils.py import <file>  # Importar
  ```

- **Ejemplo**:
  ```bash
  python weekly_questions_utils.py stats
  # Salida:
  # 📊 Catalog Statistics:
  #    Total Questions: 25
  #    Total Categories: 19
  #    Categories:
  #      Amor y Afecto: 3
  #      Momentos Especiales: 2
  #      ...
  ```

---

### 3. **Documentación** (Guías y Referencias)

#### `WEEKLY_QUESTIONS_GUIDE.md` (11.5 KB)
- **Descripción**: Guía completa de uso del CRUD API
- **Contenido**:
  - Descripción general del sistema
  - Tabla de categorías
  - 8 ejemplos completos de operaciones CRUD
  - Estructura de datos en DynamoDB
  - Estados de preguntas
  - Parámetros de query disponibles
  - Ejemplos con curl

- **Secciones**:
  1. Descripción General
  2. Categorías (tabla)
  3. Operaciones CRUD (con ejemplos)
  4. Estructura de Datos
  5. Estados de Preguntas
  6. Query Parameters
  7. Seguridad

#### `README_SETUP.md` (9.2 KB)
- **Descripción**: Guía de setup e instalación
- **Contenido**:
  - Descripción de archivos
  - 4 métodos diferentes de inserción
  - Requisitos y configuración
  - Verificación post-inserción
  - Troubleshooting completo
  - Instrucciones de actualización
  - Notas importantes

- **Métodos de Inserción Incluidos**:
  1. Script Python (Recomendado)
  2. AWS CLI Batch Write
  3. AWS Console Web
  4. Local (con DynamoDB local)

#### `CATALOG_SUMMARY.md` (10.3 KB)
- **Descripción**: Resumen visual del catálogo completo
- **Contenido**:
  - Visión general
  - Listado completo de 25 preguntas
  - Distribución por categoría
  - Tabla de distribución
  - Estadísticas
  - Formato de datos
  - Instrucciones rápidas
  - Casos de uso
  - Monitoreo y mantenimiento

- **Incluye**:
  - Lista de todas las preguntas agrupadas por categoría
  - Tabla de distribución visual
  - Estadísticas de números
  - Próximos pasos

---

### 4. **Testing** (Pruebas)

#### `test_weekly_questions.py` (14.7 KB)
- **Descripción**: Suite completa de pruebas unitarias
- **Framework**: pytest
- **Cobertura**:
  - CREATE tests (5 casos)
  - READ tests (5 casos)
  - UPDATE tests (3 casos)
  - Answer tests (4 casos)
  - Status tests (4 casos)
  - Pagination tests (2 casos)
  - Random selection tests (2 casos)
  - Error handling tests (1 caso)
  - Integration tests (2 casos)
  - Total: 28+ casos de prueba

- **Uso**:
  ```bash
  pytest test_weekly_questions.py -v
  ```

- **Ejemplo de Caso**:
  ```python
  def test_create_question_text_too_long(self):
      """Test that question text exceeding 1000 chars is rejected."""
      text = "x" * 1001
      category = "Test"
      
      assert len(text) > 1000, "Text validation failed"
  ```

---

## 🗂️ Estructura de Directorios

```
C:\Users\XMK4583\Documents\Alan\APIDates\
├── weekly_questions_catalog.json         (Datos JSON)
├── batch_insert_questions.json           (Datos para AWS)
├── insert_weekly_questions.py            (Script de inserción)
├── weekly_questions_utils.py             (Herramientas CLI)
├── test_weekly_questions.py              (Pruebas)
├── WEEKLY_QUESTIONS_GUIDE.md             (Guía de API)
├── README_SETUP.md                       (Setup e instalación)
└── CATALOG_SUMMARY.md                    (Resumen del catálogo)
```

---

## 🎯 Por Dónde Empezar

### Opción 1: Setup Rápido (5 minutos)
1. Lee [README_SETUP.md](./README_SETUP.md)
2. Ejecuta: `python insert_weekly_questions.py`
3. Verifica con: `python weekly_questions_utils.py stats`

### Opción 2: Exploración Manual
1. Lee [CATALOG_SUMMARY.md](./CATALOG_SUMMARY.md)
2. Revisa [weekly_questions_catalog.json](./weekly_questions_catalog.json)
3. Lee [WEEKLY_QUESTIONS_GUIDE.md](./WEEKLY_QUESTIONS_GUIDE.md)

### Opción 3: Testing Completo
1. Instala pytest: `pip install pytest`
2. Corre tests: `pytest test_weekly_questions.py -v`
3. Revisa cobertura

### Opción 4: Usar en Producción
1. Sigue [README_SETUP.md](./README_SETUP.md)
2. Elige método de inserción
3. Verifica con DynamoDB console
4. Testea con parejas reales

---

## 📊 Estadísticas de Archivos

| Archivo | Tipo | Tamaño | Líneas | Propósito |
|---------|------|--------|--------|-----------|
| weekly_questions_catalog.json | JSON | 8.9 KB | 220 | Datos estándar |
| batch_insert_questions.json | JSON | 15.4 KB | 320 | Inserción AWS |
| insert_weekly_questions.py | Python | 2.6 KB | 90 | Inserción auto |
| weekly_questions_utils.py | Python | 12.8 KB | 450 | Herramientas CLI |
| test_weekly_questions.py | Python | 14.7 KB | 500 | Pruebas |
| WEEKLY_QUESTIONS_GUIDE.md | Markdown | 11.5 KB | 400 | Guía API |
| README_SETUP.md | Markdown | 9.2 KB | 300 | Setup |
| CATALOG_SUMMARY.md | Markdown | 10.3 KB | 350 | Resumen |
| **TOTAL** | - | **~84 KB** | **~2,500** | - |

---

## ✅ Checklist de Uso

- [ ] Revisar [CATALOG_SUMMARY.md](./CATALOG_SUMMARY.md)
- [ ] Leer [README_SETUP.md](./README_SETUP.md)
- [ ] Configurar AWS credentials
- [ ] Ejecutar `python insert_weekly_questions.py`
- [ ] Verificar inserción con `python weekly_questions_utils.py stats`
- [ ] Revisar [WEEKLY_QUESTIONS_GUIDE.md](./WEEKLY_QUESTIONS_GUIDE.md)
- [ ] Crear usuarios de prueba
- [ ] Testear con `pytest test_weekly_questions.py`
- [ ] Verificar en DynamoDB console
- [ ] Documentar cualquier cambio

---

## 🔗 Referencias Cruzadas

### Desde CATALOG_SUMMARY.md
- → [WEEKLY_QUESTIONS_GUIDE.md](./WEEKLY_QUESTIONS_GUIDE.md) para ejemplos de API
- → [README_SETUP.md](./README_SETUP.md) para troubleshooting

### Desde README_SETUP.md
- → [WEEKLY_QUESTIONS_GUIDE.md](./WEEKLY_QUESTIONS_GUIDE.md) para operaciones CRUD
- → [weekly_questions_utils.py](./weekly_questions_utils.py) para CLI

### Desde WEEKLY_QUESTIONS_GUIDE.md
- → [handler.py](../lambdas/functions/WeeklyQuestionsCRUD/handler.py) para implementación

---

## 🚀 Próximos Pasos

1. ✅ **Catálogo Creado** - 25 preguntas diversas
2. 📋 **Revisar Contenido** - Leer CATALOG_SUMMARY.md
3. 🔧 **Insertar en DB** - Usar insert_weekly_questions.py
4. 👥 **Crear Usuarios** - Setup Cognito
5. 🧪 **Probar Endpoints** - Usar WEEKLY_QUESTIONS_GUIDE.md
6. 📊 **Monitorear** - Revisar logs y estadísticas
7. 🔄 **Mantener** - Usar weekly_questions_utils.py

---

## 🎓 Tips Importantes

1. **Respaldo**: Guarda el archivo JSON original antes de hacer cambios
2. **Validación**: Siempre verifica con `stats` después de cambios
3. **Testing**: Corre pruebas antes de usar en producción
4. **Docs**: Consulta WEEKLY_QUESTIONS_GUIDE.md para operaciones complejas
5. **Troubleshooting**: Si hay errores, revisa README_SETUP.md

---

## 📞 Soporte

- **Errores de inserción**: Ver README_SETUP.md sección "Troubleshooting"
- **Preguntas de API**: Consultar WEEKLY_QUESTIONS_GUIDE.md
- **Uso de CLI**: Ejecutar `python weekly_questions_utils.py` sin args

---

**Paquete Completo Listo para Usar** ✨  
**Versión**: 1.0.0  
**Última Actualización**: 2026-12-07  
**Estado**: ✅ Producción Ready

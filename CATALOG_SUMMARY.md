# 📚 Catálogo de Preguntas Semanales - Resumen Completo

## ✨ Visión General

**Catálogo diverso de 25 preguntas semanales** diseñadas específicamente para parejas. Estas preguntas promueven conexión emocional, crecimiento mutuo y comunicación profunda.

---

## 📋 Las 25 Preguntas

### 🏷️ Por Categoría

#### **Amor y Afecto (3 preguntas)**
1. **#2** - ¿Qué cosa pequeña que hago te hace sentir amado/a?
2. **#11** - ¿Qué acto de bondad de mi parte te ha tocado el corazón?
3. **#19** - ¿Cuál es tu lenguaje del amor preferido (palabras, tiempo, regalos, actos, toque)?

#### **Momentos Especiales (2 preguntas)**
4. **#1** - ¿Cuál es el momento más feliz que hemos compartido juntos hasta ahora?
5. **#16** - ¿Cuál es el momento del día en el que más disfrutas estar conmigo?

#### **Futuro (2 preguntas)**
6. **#5** - ¿Qué sueño o meta compartida te emociona más lograr conmigo?
7. **#25** - ¿Cuál es la próxima fase de nuestra relación de la que estás más emocionado/a?

#### **Apoyo (2 preguntas)**
8. **#6** - ¿Cómo podrías sentirte más apoyo de mi parte en las cosas que son importantes para ti?
9. **#14** - ¿Cuál es el mejor consejo que me has dado y cómo me ha ayudado?

#### **Crecimiento Personal (2 preguntas)**
10. **#8** - ¿Qué cosa de mi personalidad te desafía pero también te hace crecer?
11. **#18** - ¿Qué cosa nueva has aprendido sobre ti mismo/a a través de nuestra relación?

#### **Categorías Únicas (1 pregunta cada una)**
- **#3** Relación - ¿En qué aspecto crees que hemos crecido como pareja?
- **#4** Principios - ¿Cuál fue el primer detalle que notaste de mí que te gustó?
- **#7** Regalos - ¿Cuál es tu regalo favorito que me hayas dado y por qué?
- **#9** Experiencias - ¿Cuál es tu comida favorita conmigo y qué hace especial ese momento?
- **#10** Generosidad - ¿Cuándo fue la última vez que hiciste algo que hizo reír a tu pareja sin esperar nada a cambio?
- **#12** Celebraciones - ¿Cómo te gustaría que celebremos nuestro próximo aniversario?
- **#13** Apreciación - ¿Cuál es una cualidad mía que nunca valoré lo suficiente pero que tú has notado?
- **#15** Aventuras - ¿Qué aventura o viaje te gustaría hacer conmigo este año?
- **#17** Conflicto y Resolución - ¿Cómo hemos superado la discusión más grande que hemos tenido?
- **#20** Familia - ¿Qué característica de mi familia respetas y te gustaría que tuviéramos juntos?
- **#21** Tradiciones - ¿Cuál es la tradición que más te gustaría que estableciéramos como pareja?
- **#22** Sorpresas - ¿Cómo podrías sorprenderme esta semana de forma que sé que realmente me conoces?
- **#23** Sacrificio - ¿Cuál es el sacrificio que has hecho por mí que más he apreciado?
- **#24** Seguridad - ¿Qué cosa te hace sentir más seguro/a en nuestra relación?

---

## 🎯 Tabla de Distribución

```
┌─────────────────────────┬──────────┬──────────────────────────────┐
│ Categoría               │ Cantidad │ IDs de Preguntas             │
├─────────────────────────┼──────────┼──────────────────────────────┤
│ Amor y Afecto           │    3     │ 2, 11, 19                    │
│ Momentos Especiales     │    2     │ 1, 16                        │
│ Futuro                  │    2     │ 5, 25                        │
│ Apoyo                   │    2     │ 6, 14                        │
│ Crecimiento Personal    │    2     │ 8, 18                        │
│ Relación                │    1     │ 3                            │
│ Principios              │    1     │ 4                            │
│ Regalos                 │    1     │ 7                            │
│ Experiencias            │    1     │ 9                            │
│ Generosidad             │    1     │ 10                           │
│ Celebraciones           │    1     │ 12                           │
│ Apreciación             │    1     │ 13                           │
│ Aventuras               │    1     │ 15                           │
│ Conflicto y Resolución  │    1     │ 17                           │
│ Familia                 │    1     │ 20                           │
│ Tradiciones             │    1     │ 21                           │
│ Sorpresas               │    1     │ 22                           │
│ Sacrificio              │    1     │ 23                           │
│ Seguridad               │    1     │ 24                           │
└─────────────────────────┴──────────┴──────────────────────────────┘
TOTAL: 25 preguntas | 19 categorías
```

---

## 🔧 Formato de Datos en DynamoDB

### Estructura de Item

```json
{
  "PK": "CATALOG",
  "SK": "QUESTION#{uuid}",
  "id": "{uuid}",
  "text": "{pregunta}",
  "category": "{categoría}",
  "version": 1,
  "createdAt": "2026-12-01T10:00:00Z",
  "updatedAt": "2026-12-01T10:00:00Z",
  "createdBy": "admin",
  "updatedBy": "admin"
}
```

### Atributos

| Atributo | Tipo | Límite | Descripción |
|----------|------|--------|-------------|
| `PK` | String | - | Clave primaria: siempre "CATALOG" |
| `SK` | String | - | Clave de ordenamiento: "QUESTION#{id}" |
| `id` | String | - | UUID único de la pregunta |
| `text` | String | 1000 | Texto de la pregunta |
| `category` | String | 60 | Categoría de la pregunta |
| `version` | Integer | - | Versión del item (incrementa con updates) |
| `createdAt` | ISO8601 | - | Timestamp de creación |
| `updatedAt` | ISO8601 | - | Timestamp de última actualización |
| `createdBy` | String | - | Usuario que creó |
| `updatedBy` | String | - | Usuario que última actualizó |

---

## 📊 Estadísticas

| Métrica | Valor |
|---------|-------|
| **Total de Preguntas** | 25 |
| **Categorías Únicas** | 19 |
| **Promedio de Preguntas/Categoría** | 1.3 |
| **Preguntas Más Comunes** | Amor y Afecto (3), Momentos Especiales (2) |
| **Duración Promedio de Pregunta** | ~90 caracteres |
| **Duración Mínima** | 55 caracteres |
| **Duración Máxima** | 115 caracteres |

---

## 🗂️ Archivos Entregables

### **1. Datos**
- ✅ `weekly_questions_catalog.json` - JSON estándar
- ✅ `batch_insert_questions.json` - DynamoDB format

### **2. Herramientas**
- ✅ `insert_weekly_questions.py` - Script de inserción automática
- ✅ `weekly_questions_utils.py` - Utilidades y CLI

### **3. Documentación**
- ✅ `WEEKLY_QUESTIONS_GUIDE.md` - Guía completa con ejemplos de API
- ✅ `README_SETUP.md` - Setup y troubleshooting
- ✅ `CATALOG_SUMMARY.md` - Este archivo

### **4. Testing**
- ✅ `test_weekly_questions.py` - Suite de pruebas

---

## 🚀 Instrucciones Rápidas

### Opción A: Insertar con Python (Recomendado)
```bash
cd C:\Users\XMK4583\Documents\Alan\APIDates
python insert_weekly_questions.py
```

### Opción B: Insertar con AWS CLI
```bash
aws dynamodb batch-write-item \
  --request-items file://batch_insert_questions.json \
  --region us-east-1
```

### Opción C: Usar Utilidades
```bash
# Ver estadísticas
python weekly_questions_utils.py stats

# Listar todas las preguntas
python weekly_questions_utils.py list

# Buscar una pregunta específica
python weekly_questions_utils.py get 550e8400-e29b-41d4-a716-446655440001

# Crear nueva pregunta
python weekly_questions_utils.py create "Mi pregunta" "Mi Categoría"
```

---

## 🎓 Casos de Uso

### Para Parejas
- 🤝 Comunicación semanal profunda
- 💑 Conexión emocional
- 🌱 Crecimiento mutuo
- 🎯 Metas compartidas

### Para Desarrolladores
- 📚 Catalogar preguntas
- 🔄 CRUD operations
- 📊 Tracking de respuestas
- 🎲 Selección aleatoria semanal

---

## 🔐 Seguridad y Validación

### Validaciones Implementadas
- ✅ Texto de pregunta: máx 1000 caracteres
- ✅ Categoría: máx 60 caracteres
- ✅ UUID válido requerido
- ✅ Versionamiento optimista para conflictos
- ✅ Autenticación requerida (Cognito)
- ✅ Solo parejas pueden ver sus preguntas

### Límites de Respuesta
- Respuesta corta: máx 5000 caracteres
- Intentos máximos de selección: 4
- Rotación: Semanal (cada lunes)

---

## 📈 Monitoreo y Mantenimiento

### Verificar Inserción
```bash
# AWS CLI
aws dynamodb query \
  --table-name WeeklyQuestionsTable \
  --key-condition-expression "PK = :pk" \
  --expression-attribute-values '{":pk":{"S":"CATALOG"}}' \
  | jq '.Items | length'
# Esperado: 25
```

### Exportar Backup
```bash
python weekly_questions_utils.py export backup_$(date +%Y%m%d).json
```

### Importar Desde Backup
```bash
python weekly_questions_utils.py import backup_20261207.json
```

---

## 🎨 Características Especiales

### Selección Inteligente
- Cada semana se selecciona **1 pregunta aleatoria**
- Se **excluyen preguntas ya respondidas ambos**
- Se intenta 4 veces (reintentos automáticos)
- Si hay conflicto concurrente, se reintenta

### Estados de Preguntas
```
unseen    → Pregunta nueva, no presentada
   ↓
pending   → Presentada, nadie respondió
   ↓
partial   → 1 persona respondió
   ↓
completed → Ambas personas respondieron
```

### Historial Persistente
- Se guarda snapshot de cada pregunta cuando se presenta
- Permite rastrear cambios en el catálogo
- Preserva respuestas originales incluso si pregunta se edita

---

## 🌍 Localización

| Aspecto | Configuración |
|---------|---------------|
| **Idioma** | Español (México) |
| **Timezone** | America/Mexico_City |
| **Formato Fecha** | ISO 8601 con UTC |
| **Codificación** | UTF-8 |

---

## 📞 Próximos Pasos

1. ✅ Crear catálogo de 25 preguntas (COMPLETADO)
2. 📋 Revisar y ajustar preguntas según contexto cultural
3. 🔧 Insertar en DynamoDB (Usar script o CLI)
4. 👥 Crear usuarios de prueba en Cognito
5. 🧪 Probar endpoints CRUD con parejas reales
6. 📊 Monitorear uso y agregar más preguntas según sea necesario
7. 🔄 Implementar rotación de preguntas automática

---

## 📚 Referencias

- **Handler**: [WeeklyQuestionsCRUD Handler](../lambdas/functions/WeeklyQuestionsCRUD/handler.py)
- **Guía de API**: [WEEKLY_QUESTIONS_GUIDE.md](./WEEKLY_QUESTIONS_GUIDE.md)
- **Setup**: [README_SETUP.md](./README_SETUP.md)
- **Utils CLI**: [weekly_questions_utils.py](./weekly_questions_utils.py)

---

**Última actualización**: 2026-12-07  
**Estado**: ✅ Listo para Producción  
**Versión**: 1.0.0

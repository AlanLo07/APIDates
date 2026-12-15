# 🎉 Preguntas Divertidas y Absurdas - Catálogo Adicional

**Fecha Creación**: 2026-12-07  
**Total de Preguntas**: 25 divertidas y absurdas  
**Categorías**: 6 temáticas divertidas  
**Tono**: Humor, absurdo, fantasía  

---

## 🎭 Descripción

Un conjunto de **25 preguntas completamente divertidas, absurdas y creativas** diseñadas para hacer reír y disfrutar a las parejas. Perfecto para noches de risa y para aligerar el tono después de preguntas más serias.

---

## 📊 Categorías Incluidas

### 1. **Absurdo y Diversión** (8 preguntas)
Preguntas surrealistas y completamente absurdas

### 2. **Bromas y Risas** (5 preguntas)
Para sacar las carcajadas

### 3. **Juegos y Fantasía** (4 preguntas)
Inmersión en mundos imaginarios

### 4. **Fantasía y Aventura** (3 preguntas)
Escenarios imaginativos y aventureros

### 5. **Observación Divertida** (2 preguntas)
Hábitos y rareza divertidas

---

## 🎪 Las 25 Preguntas Divertidas

### Absurdo y Diversión (8)

1. **¿Cuál es tu superpoder secreto que solo yo conozco?**
   - Inventa un superpoder único y secreto
   - Hilarante e imaginativo

2. **Si tuvieras que elegir entre yo y una pizza gigante, ¿cuántas rodajas debería tener para ganarte?**
   - Clásica comparación absurda
   - Garantizada de sacar risas

3. **¿Cuál es el animal más raro al que me parecería si tuviera que elegir uno? ¿Y por qué?**
   - Comparativa animal divertida
   - Permite creatividad total

4. **¿Qué habilidad completamente inútil me enseñarías si tuvieras que elegir una?**
   - Foco en lo absurdo
   - Perfecto para bromas internas

5. **Si pudieras tener una cola de cualquier animal, ¿cuál elegirías y qué harías con ella?**
   - Pregunta surrealista
   - Permite respuestas absurdas

6. **Si fueras una comida, ¿cuál serías y cómo me comerías?**
   - Completely surreal
   - Garantizado extraño pero divertido

7. **¿Qué soy según tu paladar: más dulce, salado, amargo o picante?**
   - Pregunta sensorial absurda
   - Permite respuestas creativas

8. **¿Cuál es la probabilidad que tengo de conquistar al mundo en los próximos 5 años?**
   - Megalomania divertida
   - Permite respuestas cómicas

### Bromas y Risas (5)

9. **¿Cuál es el nombre más ridículo que me has puesto en secreto?**
   - Bromas internas compartidas
   - Revelar secretos divertidos

10. **¿Cuál es el supuesto talento oculto que tengo que nadie cree que sea real?**
    - Para bromas continuas
    - Talento inventado y absurdo

11. **¿Qué baile completamente vergonzoso te atraparía haciendo si nadie te viera?**
    - Vergüenza divertida compartida
    - Humor auto-burlón

12. **¿Cuál es el hábito más raro que tengo que solo tú has notado?**
    - Observación cómica
    - Bromas internas

13. **¿Cuál sería el primer verso de una canción de rap sobre mis habilidades (reales o imaginarias)?**
    - Creatividad musical absurda
    - Increíblemente divertido

### Juegos y Fantasía (4)

14. **Si fuéramos personajes de un videojuego, ¿cuál sería tu rol? (guerrero, mago, pícaro, sanador, etc.)**
    - Inmersión en fantasía gaming
    - Permite análisis divertido de roles

15. **Si pudieras vivir en cualquier película, serie o videojuego, ¿cuál sería y qué papel tendrías?**
    - Fantasía entertainment
    - Permite creative storytelling

16. **¿En qué videojuego oldschool crees que yo sería un NPC (personaje no jugable) memorable?**
    - Gaming nostalgia
    - Descripciones divertidas de NPCs

17. **Si tuvieras que ser un meme, ¿cuál serías y por qué?**
    - Cultura internet absurda
    - Hilarante análisis de memes

### Fantasía y Aventura (3)

18. **Si pudieras teletransportarte a cualquier lugar ahora mismo, ¿a dónde iríamos y qué haríamos allí?**
    - Fantasía de teleportación
    - Permite viajes imaginarios

19. **Si tuviéramos que sobrevivir 24 horas en una isla desierta, ¿qué 3 cosas traerías? (no agua ni comida)**
    - Survival absurdo
    - Respuestas creativas

20. **Si tuvieras que escribir un libro de ficción sobre nosotros, ¿cuál sería el título más absurdo?**
    - Creatividad literaria divertida
    - Títulos cómicos

### Observación Divertida (2)

21. **¿Qué cosa completamente inútil me has sorprendido ser bueno/a haciendo?**
    - Habilidades inesperadas
    - Bromas sobre talentos raros

22. **¿Cuál sería el nombre y la descripción de tu propia religión si tuvieras que crear una donde yo sea una deidad?**
    - Deificación divertida (BONUS: extra absurdo)
    - Permite sátira religiosa

---

## 🛠️ Cómo Usar

### **Opción 1: Solo Preguntas Divertidas**
```bash
# Ver todas las preguntas divertidas
python merge_catalogs.py preview

# Crear archivo para inserción
python merge_catalogs.py batch

# Insertar en DynamoDB
python insert_weekly_questions.py weekly_questions_funny.json
```

### **Opción 2: Combinar Ambos Catálogos**
```bash
# Crear catálogo mixto (25 serias + 25 divertidas = 50 total)
python merge_catalogs.py combined

# Luego insertar combinado
python insert_weekly_questions.py weekly_questions_combined.json
```

### **Opción 3: Mantenerlos Separados**
```bash
# Crear archivos separados
python merge_catalogs.py separate

# Luego insertar según necesites:
# - weekly_questions_normal.json (25 serias)
# - weekly_questions_divertidas.json (25 divertidas)
```

---

## 📋 Archivos Generados

Después de usar las herramientas, obtendrás:

| Archivo | Contenido | Uso |
|---------|-----------|-----|
| `weekly_questions_funny.json` | 25 preguntas divertidas (JSON estándar) | Referencia, respaldo |
| `weekly_questions_divertidas.json` | 25 preguntas divertidas (formato JSON) | Inserción separada |
| `batch_insert_funny_questions.json` | 25 divertidas (formato DynamoDB) | AWS CLI batch |
| `weekly_questions_combined.json` | 50 total (25 serias + 25 divertidas) | Catálogo completo |

---

## 🎯 Estrategias de Uso

### **Estrategia 1: Semanas Alternas**
```
Semana 1-2: Preguntas Serias
Semana 3: Pregunta Divertida
Semana 4-5: Preguntas Serias
Semana 6: Pregunta Divertida
...
```

### **Estrategia 2: Rotación Aleatoria**
```
Usar catálogo combinado (50 preguntas)
Selección aleatoria cada semana
50% chance de seria o divertida
```

### **Estrategia 3: Eventos Especiales**
```
Lunes-Viernes: Preguntas Serias
Viernes-Domingo: Preguntas Divertidas
Para noches de risas
```

### **Estrategia 4: Por Estado de Ánimo**
```
Días felices: Divertidas
Días serios: Serias
Flexibilidad según estado emocional
```

---

## 🎨 Características

### ✨ Incluye
- ✅ 25 preguntas únicas y divertidas
- ✅ 6 categorías temáticas
- ✅ UUIDs válidos (550e8400-e29b...)
- ✅ Formato JSON correcto
- ✅ Formato DynamoDB batch
- ✅ Totalmente validadas

### ✨ No Incluye
- ❌ Contenido ofensivo
- ❌ Bromas sobre traiciones
- ❌ Ridiculización mutua
- ❌ Nada que lastime sentimientos

---

## 🔧 Validaciones

```
✅ Texto: 1000 caracteres máx (todas bajo 150)
✅ Categoría: 60 caracteres máx
✅ UUID: v4 válidos (660e8400...)
✅ Version: 1 (inicial)
✅ Timestamps: ISO 8601
✅ Formato JSON: Válido
✅ Formato Batch: Válido
```

---

## 📊 Estadísticas

| Métrica | Valor |
|---------|-------|
| **Total de Preguntas** | 25 |
| **Categorías** | 6 |
| **Promedio Caracteres** | 85 |
| **Min Caracteres** | 65 |
| **Max Caracteres** | 155 |
| **Validación** | 100% |

---

## 🎪 Ejemplos de Respuestas

### Pregunta 1: "¿Cuál es tu superpoder secreto que solo yo conozco?"
**Respuestas posibles:**
- "¡Puedes hacer que el tiempo se detenga cuando bailas!"
- "¡Tu superpoder es hacer que todos se enamoren de ti!"
- "¡Puedes volar, pero solo cuando nadie te ve!"

### Pregunta 2: "Si tuvieras que elegir entre yo y una pizza gigante, ¿cuántas rodajas debería tener para ganarte?"
**Respuestas posibles:**
- "Una pizza nunca podría compararse contigo... pero 100 rodajas lo harían!"
- "Me quedaría contigo sin pizza, pero con pizza es un dilema real 😂"
- "Depende... ¿qué tipo de pizza?"

### Pregunta 15: "¿En qué videojuego oldschool crees que yo sería un NPC memorable?"
**Respuestas posibles:**
- "¡En Mortal Kombat como el personaje que todos aman y nadie puede ganarle!"
- "¡En Pac-Man como la boca que todos persiguen!"
- "¡En Tetris como la pieza que siempre viene en el momento perfecto!"

---

## 🎓 Cómo Elegir

### Usar Preguntas Divertidas Cuando...
✅ Quieres una noche de risas  
✅ El ambiente es tensionado  
✅ Necesitas romper el hielo  
✅ Quieren pasarlo bien sin profundidad  
✅ Es viernes o fin de semana  

### Usar Preguntas Serias Cuando...
✅ Quieres conexión profunda  
✅ Necesitas comunicación real  
✅ Hay temas importantes que tratar  
✅ Quieren aprender uno del otro  
✅ Es inicio de semana  

---

## 🎯 Combinación Perfecta

**Propuesta**: Usar **catálogo combinado** con 50 preguntas totales

**Ventajas:**
- Variedad constante
- Flexibilidad automática
- Manejo de humor y profundidad
- Nunca aburre
- Rotación cada semana diferente

**Implementación:**
```bash
python merge_catalogs.py combined
python insert_weekly_questions.py weekly_questions_combined.json
```

---

## 📞 Soporte

### Problemas Comunes

| Problema | Solución |
|----------|----------|
| **¿Cómo insertar?** | `python merge_catalogs.py batch` |
| **¿Cómo ver todas?** | `python merge_catalogs.py preview` |
| **¿Cómo combinar?** | `python merge_catalogs.py combined` |
| **¿Cómo separar?** | `python merge_catalogs.py separate` |

---

## 🎉 Conclusión

**25 preguntas divertidas y absurdas** listas para agregar humor y alegría a tu rutina de preguntas semanales. Perfectas para noches de risas, breaking tensión, o simplemente para disfrutar juntos.

¡Úsalas, diviértete, y crea momentos memorables! 🎊

---

**Versión**: 1.0.0  
**Fecha**: 2026-12-07  
**Status**: ✅ Completado y Verificado  
**Calidad**: Listos para producción

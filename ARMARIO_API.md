# Nuestro armario

## Decisiones verificadas y contrato propuesto

Backend: Lambda Python 3.13, API Gateway HTTP con el mismo autorizador JWT
Cognito, DynamoDB y utilidades de la capa `common`. Se reutiliza
`common.couples.couple_context`: esta version admite **una sola pareja**,
formada por exactamente los dos usuarios registrados en el pool. No admite
invitaciones ni multiples parejas. Un tercer usuario bloquea el dominio con
503; un usuario sin identidad recibe 401 y uno ajeno recibe 403.

**Cambio de requisito aprobado:** las imagenes finales son publicas. La API
autoriza subidas, confirmaciones, CRUD y emision de URLs, pero cualquiera que
conozca una URL S3 final puede leer la imagen sin JWT, incluso despues de
expirar una URL firmada. No se garantiza privacidad ni revocacion de copias.
El bucket publico existente NO se reutiliza ni modifica; los originales
temporales del nuevo bucket no tienen lectura publica.

Rutas propuestas, que implementa esta entrega:

| Metodo | Ruta | Resultado |
| --- | --- | --- |
| GET | /armario/prendas | 200, pagina |
| GET | /armario/prendas/{id} | 200, prenda |
| POST | /armario/prendas | 201, prenda |
| PATCH | /armario/prendas/{id} | 200, prenda |
| DELETE | /armario/prendas/{id} | 200, confirmacion |
| POST | /armario/imagenes/subidas | 201, permiso temporal |
| POST | /armario/imagenes/subidas/{id}/confirmar | 200, imagen confirmada |
| GET | /armario/prendas/{id}/imagen | 200, URLs renovadas |

Todas las operaciones reales requieren `Authorization: Bearer <JWT Dates>`
en API Gateway. Todas las mutaciones requieren `Idempotency-Key` (texto
ASCII visible, 1-128 caracteres). PATCH y DELETE requieren `If-Match: "1"`
con la version leida. Nunca enviar el JWT a S3.

Se deriva wardrobeId del servidor; no hay selector de armario. Bodies con
userId, wardrobeId, id, fechas, version o claves S3 son rechazados.

## Flujo Flutter y JSON

1. POST /armario/imagenes/subidas, body:

```json
{"contentType":"image/jpeg","sizeBytes":120000}
```

Respuesta:

```json
{
  "id":"9c14a050-94c9-4cbd-a4f1-68d1449122b7",
  "uploadUrl":"https://S3-URL-FIRMADA",
  "method":"PUT",
  "headers":{"Content-Type":"image/jpeg","If-None-Match":"*"},
  "expiresIn":300
}
```

2. PUT directo con los bytes y **solo** esos headers. La firma incluye
If-None-Match; un segundo PUT al mismo objeto falla con 412. Mantener el
original hasta mucho despues del vencimiento de la firma evita recrearlo.
Si el permiso expiro sin subir, solicitar otro con una nueva clave idempotente.
El backend valida al confirmar: bytes exactos declarados, maximo 5 MiB,
JPEG/PNG/WebP reales, imagen decodificable no animada, maximo 16 millones
de pixeles. No se confia en extension ni Content-Type.

3. POST /armario/imagenes/subidas/{id}/confirmar con `{}`:

```json
{"id":"9c14a050-94c9-4cbd-a4f1-68d1449122b7","status":"CONFIRMED"}
```

Se reorienta la foto, elimina EXIF y todos los metadatos mediante
recodificacion JPEG y crea miniatura de hasta 320x320. Solo la Lambda
escribe los objetos finales inmutables. Pillow es la unica dependencia
nueva de produccion; no requiere otra infraestructura de procesamiento.

4. POST /armario/prendas:

```json
{
  "name":"Camisa blanca",
  "category":"upper",
  "clothingGender":"unisex",
  "sizeLabel":"M",
  "sizeSystem":"EU",
  "imageUploadId":"9c14a050-94c9-4cbd-a4f1-68d1449122b7"
}
```

Respuesta (GET y PATCH tienen la misma forma):

```json
{
  "id":"40bb7fbf-33a5-44dc-9b11-f703c344b5f3",
  "wardrobeId":"COUPLE#identificador-del-servidor",
  "name":"Camisa blanca",
  "category":"upper",
  "clothingGender":"unisex",
  "sizeLabel":"M",
  "sizeSystem":"EU",
  "imageObjectKey":"wardrobes/COUPLE#identificador-del-servidor/images/9c14a050-94c9-4cbd-a4f1-68d1449122b7.jpg",
  "createdAt":"2026-12-15T16:00:00Z",
  "updatedAt":"2026-12-15T16:00:00Z",
  "version":1
}
```

5. GET /armario/prendas/{id}/imagen:

```json
{"imageUrl":"https://S3-URL-FIRMADA","thumbnailUrl":"https://S3-URL-FIRMADA","expiresIn":300}
```

Se puede repetir para renovar. No persistir estas URLs en Flutter.
La API comprueba existencia de ambos objetos antes de firmar.

PATCH /armario/prendas/{id}, `If-Match: "1"`:

```json
{"name":"Camisa de lino","sizeSystem":null}
```

Para reemplazar imagen, confirmar otra subida y enviar su imageUploadId
en PATCH. Una imagen solo puede asociarse una vez y a una sola prenda.
DELETE devuelve `{"message":"Prenda eliminada","id":"..."}`.

## Validacion y paginas

name: texto no vacio 1-120 caracteres; sizeLabel: 1-40; sizeSystem:
opcional, null o texto no vacio 1-24. Se recortan espacios exteriores.
`unitalla` se acepta en cualquier categoria, sin inferir compatibilidad;
accessory tambien acepta tallas distintas. No se admiten caracteres de control.

category: upper, lower, footwear, one_piece, outerwear, accessory.
clothingGender: masculine, feminine, unisex. Son ejes independientes.

GET /armario/prendas?clothingGender=masculine,feminine&category=upper,lower&limit=20

Tambien admite parametros repetidos. Generos se unen con OR, categorias
con OR, y ambos grupos con AND. No se agrega unisex implicitamente.
limit: entero 1-100, por defecto 20. Orden estable ascendente por UUID del
servidor (no cronologico). `cursor` es opaco, acotado y validado contra la
pareja, los filtros y el limite; no concede permisos.

```json
{"items":[],"nextCursor":null}
```

Una pagina puede estar vacia y tener nextCursor por filtrado; continuar
hasta null. Cada consulta examina hasta limit filas, sin escanear otros
armarios. No es un snapshot: cambios concurrentes pueden afectar paginas.

Errores siempre `{"error":"mensaje"}`: 400 entrada invalida; 401 no
autenticado; 403 usuario ajeno; 404 recurso no encontrado (tambien IDs
ajenos); 409 version obsoleta, imagen no confirmada/ocupada o clave
idempotente reutilizada con otro contenido; 503 configuracion/dependencia
no disponible; 500 fallo inesperado sin excepciones internas.
Respuestas usan Cache-Control: no-store. No hay cache compartida.

## Consistencia y recuperacion

Registro idempotente persistente por pareja + ruta + clave hash, con hash
de solicitud y respuesta, escrito en la misma transaccion DynamoDB que
los cambios. Los reintentos devuelven la misma respuesta/status, excepto
el permiso de subida: conserva el id y renueva la URL mientras la sesion
siga PENDING y vigente (una hora). No se guardan URLs firmadas en DynamoDB.
Una sesion confirmada o vencida devuelve 409 al pedir ese permiso otra vez.
El registro idempotente no caduca
automaticamente: protege reintentos tardios. Una respuesta de creacion
repetida puede representar una prenda ya editada o eliminada; consultar
GET para su estado actual. Cambiar body o If-Match con la misma clave: 409.

Las prendas, versiones y estados de asociacion de imagen se actualizan
atomicamente en DynamoDB. Los objetos S3 se validan y escriben antes de
confirmar; una prenda nunca apunta a una subida pendiente. Los finales
usan claves deterministas de la sesion y escrituras condicionales;
reintentos recuperan objetos existentes verificando su hash.

No hay transaccion distribuida S3/DynamoDB. Si falla la confirmacion
despues de escribir S3, la sesion persistida permite reintentar o limpiar.
En reemplazo/eliminacion, la transaccion marca la imagen vieja RETIRED
antes de la limpieza; un fallo de borrado no revierte el CRUD confirmado.
El limpiador horario reclama condicionalmente sesiones PENDING vencidas,
CONFIRMED sin asociar durante 24 h y RETIRED; nunca ATTACHED. DELETING es
reintentable. Borra solo sus tres claves derivadas del id y pareja,
sin aceptar claves del cliente. Sigue el cursor del scan entre invocaciones
con un registro de mantenimiento, y conserva sesiones DELETED.
Lifecycle elimina originales temporales tras dos dias (no finales).
La reclamacion espera al menos diez minutos antes de borrar, mas que los
29 segundos maximos de una confirmacion en curso. Si la limpieza falla,
la invocacion programada falla explicitamente con un mensaje sanitizado;
EventBridge puede reintentar y la siguiente ejecucion horaria retoma el estado.

URLs publicas finales usan Cache-Control: no-store, pero terceros pueden
guardar copias; eliminarlas de S3 no revoca copias externas.

## Infraestructura y operacion (sin despliegue)

Ver `lambdas/template.yaml`: los recursos del armario se integran en la
plantilla SAM general y se gestionan en el mismo stack. Referencian
directamente CognitoUserPool y CognitoUserPoolClient; las Lambdas heredan
runtime Python 3.13, timeout de 29 segundos y CommonLayer de Globals,
sin duplicar la capa. Todas las rutas `/armario/*` usan `CitasApi`, la
misma API Gateway HTTP y el mismo autorizador Cognito que el resto de
servicios. No se crea una API Gateway adicional. La app usa la URL base
`ApiUrl` existente y agrega `/armario`; el output `WardrobeEndpoint` expone
esa misma base con el prefijo del dominio. No se introduce un servicio distinto,
framework ni motor de datos. DynamoDB actual es adecuado; tabla PK/SK
propia mantiene separado el dominio y sus sesiones, sin mezclar Finanzas.

Parametro nuevo: WardrobeAllowedOrigins (lista explicita, sin wildcard;
por defecto http://localhost:5173, configurar los dominios web que suben
fotos directamente a S3). La API reutiliza el CORS global existente de
CitasApi (actualmente permite cualquier origen) y agrega If-Match a los
headers permitidos para control de versiones; no se crea una config CORS
de API separada. No se requieren parametros adicionales de Cognito ni de
capa. Outputs: WardrobeEndpoint, WardrobeTableName y WardrobeBucketName.
Variables: WARDROBE_TABLE_NAME, WARDROBE_BUCKET_NAME,
COGNITO_USER_POOL_ID, WARDROBE_ALLOWED_ORIGINS.
IAM: GetItem/Query/Scan y escrituras transaccionales sobre la tabla del
dominio; ListUsers solo en el pool; GetObject/PutObject/DeleteObject solo
en wardrobes/* del bucket. La Lambda API tiene ListBucket solamente en
este bucket exclusivo: permite distinguir HEAD de objeto inexistente (404)
de falta de permisos (403); la API no ofrece listados S3.
Politica publica solo para images/* finales,
nunca staging. ACLs bloqueadas; politica publica habilitada por decision
del usuario. Cuenta/organizacion con BlockPublicPolicy puede impedirla:
no desactivar protecciones existentes automaticamente.

CORS API: el configurado globalmente por CitasApi (GET/POST/PUT/DELETE/
PATCH/OPTIONS; Content-Type, X-Api-Key, Authorization, Idempotency-Key,
If-Match). CORS S3: PUT/GET/HEAD; Content-Type,
If-None-Match; expone ETag. Preflight API sin JWT; operaciones reales
siempre con JWT. Logs solo requestId, estado y duracion, sin cuerpos,
IDs de prendas/usuarios, claves S3, tokens ni URLs.

No incluye IA, recomendaciones, sorteo backend, favoritos ni historial.
Pendiente validar despliegue real, IAM, CORS web, politicas de cuenta,
limpieza programada y binarios Pillow en Lambda. Las pruebas locales
usan mocks y no demuestran integracion con AWS real.

## Estado de validacion de esta entrega

Se prepararon 18 pruebas enfocadas en `tests/test_wardrobe_handler.py`.
**No se ejecutaron**: el usuario rechazo ejecucion de pruebas y validaciones
locales. No se instalaron dependencias, no se valido SAM mediante CLI,
no se hizo build ni se contacto AWS. Pylance no encontro errores de
sintaxis en la comprobacion inicial de los archivos Python, antes de los
ultimos ajustes; esto no demuestra comportamiento ni compatibilidad de AWS.

Cuando se autorice, usar el entorno virtual del proyecto con boto3 y
Pillow instalado desde los requisitos de la Lambda y ejecutar desde la raiz:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_wardrobe_handler.py
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_surprise_gifts_handler.py
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_weekly_questions_handler.py
sam validate --lint --template-file lambdas\template.yaml
sam build --use-container --template-file lambdas\template.yaml
```

Estos comandos son instrucciones pendientes, no resultados obtenidos.
El build con contenedor prepara los binarios Linux de Pillow para Lambda.
Ninguno de estos pasos autoriza un despliegue.

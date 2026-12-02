# Regalos sorpresa: API e integracion frontend

Contrato basado en [SurpriseGiftsCRUD](lambdas/functions/SurpriseGiftsCRUD/handler.py).
Los ejemplos son ilustrativos, no respuestas de un despliegue.
Las rutas requieren desplegar los recursos agregados a [template.yaml](lambdas/template.yaml).

## 1. Base URL, autenticacion y permisos

Base: `${ApiUrl}/regalos-sorpresa`.
`ApiUrl` es la URL base del backend, sin `/regalos-sorpresa`.
El output SAM `SurpriseGiftsEndpoint` ya incluye ese segmento.

Headers para todas las solicitudes:

```http
Authorization: Bearer <JWT de Cognito>
Content-Type: application/json
```

- Usa el JWT del mismo inicio de sesion que los demas CRUD protegidos.
- La pareja corresponde a exactamente dos usuarios con `sub` diferentes en el
  User Pool de Cognito. No son usuarios IAM.
- Ambos pueden crear, consultar, editar, eliminar y abrir cualquier regalo de
  la pareja. La apertura queda compartida.
- No envies `userId`, `coupleId`, `createdBy` ni `updatedBy`.
  El backend obtiene la identidad del JWT.
- Es un CRUD independiente de `/citas` y de las cuponeras.
  No envies `type: "carta"` ni `setBy`.
- Usa las rutas sin barra final. Los IDs son UUID canonicos en minusculas,
  obtenidos de las respuestas; no los generes al crear.

## 2. Endpoints y formatos de respuesta

| Metodo | Ruta completa | Body | Respuesta correcta |
|---|---|---|---|
| GET | `/regalos-sorpresa` | Ninguno | 200, array de regalos |
| POST | `/regalos-sorpresa` | Campos de creacion | 201, un regalo bloqueado |
| GET | `/regalos-sorpresa/{id}` | Ninguno | 200, un regalo |
| PUT | `/regalos-sorpresa/{id}` | Cambios + `version` | 200, un regalo actualizado |
| DELETE | `/regalos-sorpresa/{id}` | Ninguno | 200, `{ "message": "Regalo eliminado", "id": "..." }` |
| PATCH | `/regalos-sorpresa/{id}/abrir` | Ninguno o `{}` | 200, un regalo abierto |

El listado es un array directo, **no** `{ items: [...] }`.
Las respuestas individuales son objetos directos, **no** `{ item: ... }`.
El listado vacio es `[]`. Se ordena por fecha de apertura ascendente y luego ID.
No hay filtros, paginacion publica, busqueda ni endpoint de apertura masiva.

## 3. Reglas del bloqueo

`date` tiene formato exacto `dd-mm-yyyy`, por ejemplo `25-12-2026`.
La apertura se habilita a las **00:00 de America/Mexico_City** de ese dia.
No depende de la zona horaria del telefono ni admite una hora personalizada.

| Estado | `bloqueado` | `canOpen` | `abierta` | UI sugerida |
|---|---|---|---|---|
| La fecha aun no llega | `true` | `false` | `false` | Tarjeta con candado y fecha |
| La fecha llego, falta abrir | `true` | `true` | `false` | Boton "Abrir regalo" |
| Se abrio | `false` | `true` | `true` | Mostrar contenido |

- La llegada de la fecha **no revela el contenido automaticamente**:
  hay que llamar a `PATCH /{id}/abrir`.
- Con `bloqueado: true`, la API omite `description`, `imageUrl`, `song`,
  `giftUrl` e `instructions` de todas las respuestas, para ambos usuarios.
  No vienen como `null` ni como strings vacios: las claves no estan presentes.
- `title`, `giftType`, `hint` e `icon` son publicos para ambos.
  No pongas secretos en el titulo ni en la pista.
- El backend decide el estado. No intentes abrir cambiando `abierta`,
  `bloqueado`, `canOpen`, `openedAt` o `version`: no son campos editables.
  `version` solo se admite en PUT para verificar concurrencia.
- Crear requiere una fecha futura. Como se usa medianoche, **no se puede crear
  para hoy** si ya empezo ese dia en Ciudad de Mexico.
- Reprogramar un regalo cerrado exige una nueva fecha futura. No se puede
  cambiar la fecha de un regalo ya abierto.
- Un regalo cerrado puede editarse o eliminarse antes o despues de su fecha.
  Un regalo abierto tambien puede editarse o eliminarse, salvo cambiar su fecha.
- Abrir es idempotente: repetir PATCH devuelve el regalo abierto sin volver
  a cambiar `openedAt` ni incrementar `version`.

Para el frontend:

1. Usa `bloqueado` para decidir si se puede mostrar contenido.
2. Muestra el boton de apertura cuando `bloqueado && canOpen`.
3. Al volver a la pantalla o llegar la fecha, vuelve a consultar para obtener
   el estado del servidor; un contador local es solo decorativo.
4. Evita `new Date("25-12-2026")`: no es un formato estandar de JavaScript.
   Conserva `date` como fecha de calendario, sin convertirla mediante
   `toISOString()`, que podria cambiar el dia.
5. `createdAt`, `updatedAt` y `openedAt` si son timestamps ISO 8601 en UTC.

## 4. Campos de creacion y edicion

Los textos se recortan en los extremos y admiten Unicode.

| Campo | Tipo | Regla / valor predeterminado |
|---|---|---|
| `title` | string | Obligatorio, 1 a 200 caracteres |
| `date` | string | Obligatorio, fecha valida `dd-mm-yyyy` |
| `giftType` | string | `fisico`, `digital` o `aplicacion`; default `fisico` |
| `description` | string | Mensaje, frase o descripcion; hasta 5000; default `""` |
| `imageUrl` | string | URL HTTPS de una imagen; hasta 2048; default `""` |
| `song` | objeto o null | Cancion opcional; default `null` |
| `giftUrl` | string | URL HTTPS del regalo o compra; hasta 2048; default `""` |
| `instructions` | string | Instrucciones para encontrar o usar el regalo; hasta 2000; default `""` |
| `hint` | string | Pista publica; hasta 300; default `""` |
| `icon` | string | 1 a 80; default `card_giftcard` |

Al menos uno de `description`, `imageUrl`, `song`, `giftUrl` o `instructions`
debe tener contenido. `title` y `hint` no cuentan para esta validacion.
No es obligatorio incluirlos todos.

`giftType` clasifica el regalo, pero no obliga a enviar un enlace.
`giftUrl` puede apuntar a Amazon, Mercado Libre, una aplicacion o un regalo
digital. El backend solo guarda el enlace: no compra productos, no crea
codigos de regalo ni procesa envios o pagos.

`icon` es un identificador de texto, no una imagen ni un emoji obligatorio.
Mapealo al catalogo de iconos del frontend.

### Cancion

```json
{
  "title": "Nuestra cancion",
  "artista": "Nuestro artista favorito",
  "link": "https://open.spotify.com/track/ID"
}
```

- `title`: obligatorio, 1 a 200 caracteres.
- `artista`: opcional, hasta 200; en respuestas viene como `""` si se omitio.
- `link`: obligatorio, hasta 2048; URL HTTPS o URI `spotify:track:ID`.
  Tambien puede ser un enlace HTTPS de otro servicio musical.
- No se admiten otras claves dentro de `song`.
- El backend no consulta Spotify ni reproduce la cancion. Abre el enlace
  con el mecanismo del frontend.

Los enlaces no admiten HTTP, `javascript:`, `data:`, espacios interiores
ni credenciales embebidas. No se verifica que el destino exista.

## 5. Crear: POST `/regalos-sorpresa`

Ejemplo minimo:

```json
{
  "title": "Una sorpresa para ti",
  "date": "25-12-2026",
  "description": "Gracias por hacer especiales mis dias"
}
```

Ejemplo con todos los componentes:

```json
{
  "title": "Una sorpresa para ti",
  "date": "25-12-2026",
  "giftType": "fisico",
  "description": "Gracias por hacer especiales mis dias",
  "imageUrl": "https://example.com/regalo.jpg",
  "song": {
    "title": "Nuestra cancion",
    "artista": "Nuestro artista favorito",
    "link": "https://open.spotify.com/track/ID"
  },
  "giftUrl": "https://www.amazon.com/dp/PRODUCTO",
  "instructions": "Busca la caja junto al arbol",
  "hint": "Algo para nuestros momentos juntos",
  "icon": "card_giftcard"
}
```

Respuesta 201 para el segundo ejemplo:

```json
{
  "id": "00000000-0000-4000-8000-000000000001",
  "title": "Una sorpresa para ti",
  "date": "25-12-2026",
  "giftType": "fisico",
  "hint": "Algo para nuestros momentos juntos",
  "icon": "card_giftcard",
  "abierta": false,
  "openedAt": null,
  "createdAt": "2026-12-02T15:20:00+00:00",
  "updatedAt": "2026-12-02T15:20:00+00:00",
  "createdBy": "sub-integrante-1",
  "updatedBy": "sub-integrante-1",
  "version": 1,
  "bloqueado": true,
  "canOpen": false,
  "timeZone": "America/Mexico_City"
}
```

No incluyas `id`, `version` ni campos de estado al crear.
POST no tiene clave de idempotencia: repetirlo puede crear otro regalo.
Deshabilita el boton mientras se guarda. Si se corta la conexion, consulta
el listado antes de repetir una creacion cuyo resultado no conoces.

## 6. Consultar: GET

`GET /regalos-sorpresa/{id}` devuelve el mismo formato de objeto de la creacion,
con el estado y la version actuales.
`GET /regalos-sorpresa` devuelve un array de esos objetos. Puede contener
regalos bloqueados y abiertos juntos.

Al llegar la fecha, GET sigue omitiendo el contenido mientras `abierta` sea
`false`, pero devuelve `canOpen: true`.
Una vez abierto, GET incluye todos los campos de contenido del apartado 8.

## 7. Editar: PUT `/regalos-sorpresa/{id}`

Enviar solo los campos modificados y la `version` de la ultima consulta:

```json
{
  "version": 1,
  "description": "Un nuevo mensaje bonito",
  "hint": "La sorpresa esta cada vez mas cerca"
}
```

Devuelve 200 con el regalo actualizado y `version: 2`.
Si sigue bloqueado, el nuevo mensaje tampoco aparece en la respuesta.
Los campos omitidos se conservan. Enviar solo `version` devuelve 400.

### Formulario de edicion de un regalo bloqueado

**No rellenes el contenido ausente con `""` ni lo envies de vuelta.**
Ausente significa oculto, no eliminado.

- Deja los campos secretos sin precargar y muestra "Contenido guardado y oculto".
- Omitelos del PUT si el usuario no quiere reemplazarlos.
- Envia un campo secreto solo si el usuario lo modifica expresamente.
- Para borrar un texto o enlace opcional, envia `""`; para quitar `song`,
  envia `null`. Debe quedar al menos un componente con contenido.
- `song` se reemplaza completo, no se fusiona por subcampos. Al modificarlo,
  envia al menos `title` y `link`; si omites `artista`, quedara `""`.

Ejemplo para retirar una imagen y una cancion:

```json
{
  "version": 2,
  "imageUrl": "",
  "song": null
}
```

### Conflictos

Si el otro integrante edito, abrio o elimino el regalo durante la operacion,
puede devolver 409:

```json
{
  "error": "El regalo cambio; vuelve a consultarlo"
}
```

Vuelve a hacer GET, informa del cambio y deja que el usuario reconcilie su
edicion. No reenvies automaticamente el formulario con la nueva version.
Una apertura inicial tambien incrementa `version`.

## 8. Abrir: PATCH `/regalos-sorpresa/{id}/abrir`

No necesita `version`; envia body vacio o `{}`.
Antes de la fecha devuelve 403 y no cambia el regalo.
Desde medianoche de Mexico permite abrirlo y devuelve 200:

```json
{
  "id": "00000000-0000-4000-8000-000000000001",
  "title": "Una sorpresa para ti",
  "date": "25-12-2026",
  "giftType": "fisico",
  "hint": "Algo para nuestros momentos juntos",
  "icon": "card_giftcard",
  "abierta": true,
  "openedAt": "2026-12-25T06:00:00+00:00",
  "createdAt": "2026-12-02T15:20:00+00:00",
  "updatedAt": "2026-12-25T06:00:00+00:00",
  "createdBy": "sub-integrante-1",
  "updatedBy": "sub-integrante-2",
  "version": 2,
  "bloqueado": false,
  "canOpen": true,
  "timeZone": "America/Mexico_City",
  "description": "Gracias por hacer especiales mis dias",
  "imageUrl": "https://example.com/regalo.jpg",
  "song": {
    "title": "Nuestra cancion",
    "artista": "Nuestro artista favorito",
    "link": "https://open.spotify.com/track/ID"
  },
  "giftUrl": "https://www.amazon.com/dp/PRODUCTO",
  "instructions": "Busca la caja junto al arbol"
}
```

Sustituye la tarjeta y el detalle locales por el objeto recibido.
La otra persona vera el contenido al volver a consultar.
No hay push, WebSocket ni notificacion nueva implementada para esta funcion.
Omite en la UI los componentes cuyo valor sea `""` o `null`.

## 9. Eliminar: DELETE `/regalos-sorpresa/{id}`

No envia body ni exige version del cliente.
Se recomienda pedir confirmacion al usuario antes de llamar.

Respuesta 200:

```json
{
  "message": "Regalo eliminado",
  "id": "00000000-0000-4000-8000-000000000001"
}
```

Retira el regalo del estado local solo tras confirmar el exito.
No es una respuesta 204: tiene JSON.
Repetir DELETE sobre un regalo ya eliminado devuelve 404.
Puede devolver 409 si cambio mientras se eliminaba.
No hay restauracion ni borrado automatico de la imagen almacenada en S3.

## 10. Subir una imagen

El CRUD recibe una URL, no un archivo, base64 ni multipart.
Reutiliza el endpoint de imagenes existente:

1. `POST ${ApiUrl}/images/upload-url` con JWT y este JSON:

   ```json
   {
     "fileName": "regalo.jpg",
     "fileType": "image/jpeg"
   }
   ```

2. La respuesta 200 contiene `uploadUrl`, `key` y `finalUrl`.
3. Sube el archivo con PUT a `uploadUrl`, con el mismo `Content-Type`
   solicitado y el archivo binario como body.
   **No envies el JWT a S3**: la URL ya esta firmada.
4. Comprueba que el PUT termino correctamente.
5. Usa `finalUrl` como `imageUrl` al crear o editar el regalo.
   No guardes `uploadUrl`: es temporal y vence en una hora.

El bucket actual es publico. El bloqueo oculta la URL en las respuestas del
CRUD, **no protege un archivo o enlace que alguien ya conoce**. El usuario que
sube la imagen conoce su URL. No utilices este mecanismo para material
confidencial ni prometas privacidad del archivo.

## 11. Modelos TypeScript

Los tipos describen las respuestas; no sustituyen la validacion de JSON
recibido por red si el proyecto ya dispone de un validador.

```typescript
type GiftType = "fisico" | "digital" | "aplicacion";

interface GiftSong {
  title: string;
  artista: string;
  link: string;
}

interface GiftMetadata {
  id: string;
  title: string;
  date: string;
  giftType: GiftType;
  hint: string;
  icon: string;
  abierta: boolean;
  openedAt: string | null;
  createdAt: string;
  updatedAt: string;
  createdBy: string;
  updatedBy: string;
  version: number;
  canOpen: boolean;
  timeZone: "America/Mexico_City";
}

interface GiftContent {
  description: string;
  imageUrl: string;
  song: GiftSong | null;
  giftUrl: string;
  instructions: string;
}

type LockedGift = GiftMetadata & {
  bloqueado: true;
  description?: never;
  imageUrl?: never;
  song?: never;
  giftUrl?: never;
  instructions?: never;
};

type OpenedGift = GiftMetadata & GiftContent & {
  bloqueado: false;
  abierta: true;
  openedAt: string;
  canOpen: true;
};

type SurpriseGift = LockedGift | OpenedGift;

interface CreateGiftInput {
  title: string;
  date: string;
  giftType?: GiftType;
  description?: string;
  imageUrl?: string;
  song?: { title: string; artista?: string; link: string } | null;
  giftUrl?: string;
  instructions?: string;
  hint?: string;
  icon?: string;
}

type UpdateGiftInput = Partial<CreateGiftInput> & { version: number };
```

## 12. Cliente JavaScript con fetch

Ejemplo independiente de React, Vue u otro framework.
`getToken` debe devolver el JWT vigente usando la sesion existente.
Este cliente usa **ApiUrl**, no `SurpriseGiftsEndpoint`.
Los errores HTTP conservan su status; errores de red o JSON se propagan.

```javascript
export class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

export function createSurpriseGiftsClient(apiUrl, getToken) {
  const base = `${apiUrl.replace(/\/+$/, "")}/regalos-sorpresa`;

  async function request(path, method = "GET", body) {
    const token = await getToken();
    if (!token) {
      throw new ApiError(401, "Sesion no disponible");
    }
    const response = await fetch(`${base}${path}`, {
      method,
      cache: "no-store",
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json",
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const payload = await response.json();
    if (!response.ok) {
      const message =
        typeof payload?.error === "string" ? payload.error :
        typeof payload?.message === "string" ? payload.message :
        `Error HTTP ${response.status}`;
      throw new ApiError(response.status, message);
    }
    return payload;
  }

  const itemPath = (id) => `/${encodeURIComponent(id)}`;
  return {
    list: () => request(""),
    get: (id) => request(itemPath(id)),
    create: (input) => request("", "POST", input),
    update: (id, input) => request(itemPath(id), "PUT", input),
    remove: (id) => request(itemPath(id), "DELETE"),
    open: (id) => request(`${itemPath(id)}/abrir`, "PATCH", {}),
  };
}
```

El componente que llama debe mostrar el error al usuario y conservar su
formulario si falla la operacion. No registres mensajes, enlaces privados
ni JWT en consola o telemetria.

## 13. Errores y comportamiento recomendado

Los errores del CRUD tienen formato `{ "error": "mensaje" }`.
API Gateway puede responder con `{ "message": "..." }` antes de ejecutar la
Lambda, por ejemplo si el JWT no es valido.

| Status | Motivo | Accion frontend |
|---|---|---|
| 400 | Campos desconocidos, tipos incorrectos, limites, fecha/URL/UUID invalidos, falta version | Mostrar error y corregir formulario |
| 401 | Sin identidad autenticada o JWT rechazado | Usar el flujo existente de renovacion/login |
| 403 | Usuario fuera de la pareja o intento de abrir antes de la fecha | Mostrar aviso; no forzar apertura |
| 404 | Regalo inexistente, eliminado o fuera del alcance de la pareja; ruta inexistente | Actualizar listado y salir del detalle si corresponde |
| 405 | Metodo no permitido por el handler | Revisar la llamada; Gateway puede rechazar rutas no configuradas con 404 |
| 409 | Version desactualizada o escritura concurrente | Consultar de nuevo y reconciliar, sin sobrescritura automatica |
| 503 | Servicio AWS no disponible o User Pool mal configurado | Mostrar indisponibilidad; conservar formulario y permitir reintentar |

Otros fallos de infraestructura pueden devolver otros status 5xx.
Los errores de red no tienen status HTTP: no los trates como un guardado exitoso.
No reemplaces un error de listado por `[]`, porque se confundiria con una pareja
sin regalos.

Todas las respuestas del CRUD llevan `Cache-Control: no-store`.
No persistir contenido secreto en localStorage, caches de service worker
ni borradores compartidos. Tras cerrar sesion, limpia el estado del usuario.
Si el frontend guarda respuestas en una libreria de consultas, invalida o
actualiza listado y detalle despues de crear, editar, abrir o eliminar.

## 14. Checklist de integracion

- [ ] URL base correcta, sin duplicar `/regalos-sorpresa`.
- [ ] JWT vigente en cada llamada.
- [ ] Listado tratado como array; detalle como objeto directo.
- [ ] Formulario con titulo, fecha futura y al menos un componente.
- [ ] Fecha en `dd-mm-yyyy`, con regla de Ciudad de Mexico.
- [ ] Contenido no precargado ni borrado accidentalmente mientras esta oculto.
- [ ] PUT con ultima `version` y solo cambios deliberados.
- [ ] Boton abrir segun `bloqueado && canOpen`, usando PATCH.
- [ ] Estado reemplazado por la respuesta del servidor tras cada mutacion.
- [ ] Confirmacion antes de eliminar.
- [ ] Manejo visible de 400, 401, 403, 404, 409 y 503.
- [ ] Sin cache persistente de secretos ni JWT en logs.

Esta guia documenta el codigo actual. Las pruebas de runtime y el despliegue
AWS de la nueva funcion siguen pendientes; no se afirma disponibilidad de
los endpoints en un ambiente remoto.

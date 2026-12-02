# Schema drift en los datos abiertos de Ecobici (2023–2026)

Análisis de los 46 CSV mensuales de viajes (ene 2023 – oct 2026) antes de
construir la capa bronze en Spark. Objetivo: entender qué cambia entre
archivos y decidir dónde se maneja cada cambio.

## 1. Nombres de archivo

No hay un patrón único. La ruta de WordPress (`/uploads/AAAA/MM/`) indica la
fecha de **subida**, no el mes de los datos.

| Patrón | Ejemplo |
|---|---|
| `AAAA-MM.csv` | `2025-06.csv` |
| `ecobici_AAAA_MM.csv` | `ecobici_2023_01.csv` |
| `datosabiertos_AAAA_<mes>.csv` | `datosabiertos_2023_octubre.csv` |
| `public_data_web_AAAA-MM[_N].csv` | `public_data_web_2026-08_2.csv` |

**Decisión:** `parse_period()` extrae (año, mes) con dos regex (numérica y
mes en texto). Validado contra los 201 links del sitio: 0 sin reconocer.

## 2. Header (nombres de columnas)

Todos los archivos tienen las **mismas 9 columnas en el mismo orden**.
Solo cambia cómo se escriben:

| Periodo | Archivos | Formato |
|---|---|---|
| 2023-01 → 2024-07 (excepto 2024-04) | 18 | `"Fecha Arribo"` con espacio |
| 2024-08 → 2024-09 | 2 | Todos los campos entre comillas + CRLF |
| 2024-04, 2024-10 → 2026-05 | 21 | Formato base |
| 2026-06 → 2026-10 | 5 | Formato base + CRLF |

El cambio de 2026-06 coincide con el nuevo nombre `public_data_web_*`,
lo que sugiere un cambio en el sistema de exportación.

**Decisión:** renombrar columnas **por posición** a nombres canónicos en
snake_case. El nombre original de la columna deja de importar.

| Posición | Original | Canónico |
|---|---|---|
| 0 | Genero_Usuario | user_gender |
| 1 | Edad_Usuario | user_age |
| 2 | Bici | bike_id |
| 3 | Ciclo_Estacion_Retiro | start_station_id |
| 4 | Fecha_Retiro | start_date |
| 5 | Hora_Retiro | start_time |
| 6 | Ciclo_EstacionArribo | end_station_id |
| 7 | Fecha_Arribo / Fecha Arribo | end_date |
| 8 | Hora_Arribo | end_time |

## 3. Valores

| Hallazgo | Riesgo | Decisión |
|---|---|---|
| Edad `44` vs `30.0` (desde 2026-06) | Tipos incompatibles al unir archivos | Leer como string en bronze; castear en silver |
| IDs de estación con ceros (`011`) | Si se infiere `int`, `011` → `11` y el join con estaciones falla en silencio | Los IDs siempre son string |
| Fechas `dd/MM/yyyy` | El parseo por defecto asume ISO | `to_date(col, "dd/MM/yyyy")` en silver |
| CRLF en 7 archivos | `\r` pegado en la última columna | `trim` en bronze |
| Sin `trip_id` en el origen | No hay llave natural para deduplicar | Construir llave en silver |

## 4. Corte mensual por fecha de llegada

Cada archivo contiene los viajes que **terminaron** en ese mes. Ejemplo: el
archivo de junio 2023 empieza con viajes que salieron el 31/05 a las 23:17.

**Decisión:** la partición `year/month` de bronze refleja el **archivo de
origen**. Silver re-particiona por la fecha real del viaje (`start_date`).

## 5. Principios resultantes

1. **Landing** guarda los archivos tal cual, sin decidir nada.
2. **Bronze** lee todo como string, normaliza nombres por posición, agrega
   trazabilidad (`source_file`, `ingested_at`) y no interpreta tipos.
3. **Silver** castea tipos, parsea fechas, construye la llave y deduplica.



## 6. Reglas de calidad en silver

Reglas definidas a partir del profiling de silver con DuckDB:

| Regla | Evidencia | Decisión |
|---|---|---|
| Género `?` | 936,440 viajes en bronze; es el código de "no especificado" | `?` → `U`; el `NULL` real se mantiene |
| Género `NULL` | 271 viajes; todos también tienen la edad en null | Se conservan como `NULL`: viajes sin datos de usuario, posiblemente operativos |
| Edad fuera de rango | Máximo de 162 años; 2,414 viajes con más de 90 | Fuera de 16–90 → `user_age = null`; el viaje se conserva |
| Duración > 24 h | 1,997 viajes; mediana de 73 h, máximo de ~4 años | A cuarentena (`dq_reason = duracion_mayor_24h`) |
| Viajes < 1 min | 7,080, ninguno en la misma estación | Se conservan: Ecobici ya filtra los *false starts* |
| Fechas | 0 errores de parseo en 70M filas con `dd/MM/yyyy HH:mm:ss` | Formato consistente en todas las épocas |

**Reconciliación:** `bronze = silver + cuarentena + duplicados`
→ 70,032,679 = 70,030,682 + 1,997 + 0.

**Efecto del corte por fecha de llegada (sección 4), confirmado:** silver
tiene una partición `2022/12` con 22 viajes (salieron en Nochevieja y
llegaron en enero), y `2026/09` gana 20 viajes que llegaron en octubre.


## 7. Estaciones huérfanas

Cruce de los IDs de estación de silver (salidas + llegadas, 2023–2026)
contra `dim_stations` (catálogo GBFS actual):

- **15 IDs sin match**, 4,307 viajes (**0.003%**).
- **Temporales de eventos:** `Temporal 1–4`, `Temporal - 2da Sección Bosque
  Chapultepec`. Aparecen en un solo año.
- **IDs de sistema/prueba:** `4422222`, `1000`, `CE-642`, `CE-622`,
  `kiosco100-FallaRTC`.

**Decisión:** se conservan en silver. dbt los etiqueta con `station_type`
(`permanente` / `temporal` / `sistema`) y el mapa solo muestra `permanente`.

## 8. Deuda técnica

| Tema | Estado actual | Plan |
|---|---|---|
| Regla de viaje válido | P1: 1 min–3 h · P2: >0 y ≤24 h | Unificar en P3 |
| Llave del viaje | P1: MD5 de 3 columnas · P2: SHA-256 de 7 | Unificar en P3 |
| Dashboard sin tests | Un cambio de API en DuckDB lo rompió sin aviso | Smoke test en CI (P3/P4) |
| Bug de género en P1 | `?` → null; `accepted_values` no lo detectaba | ✅ Corregido: `?` → `U` + test `not_null` |
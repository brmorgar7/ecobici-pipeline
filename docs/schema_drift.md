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
"""Contrato de datos de un viaje Ecobici: la ÚNICA fuente de verdad de las reglas.

Aquí solo viven reglas de INTEGRIDAD: ¿el registro es físicamente posible?
Si no lo es, el viaje va a cuarentena con un dq_reason. No se borra.

Decisión (fase 3, verificada con profiling sobre 70M viajes):
  - No hay regla de "viaje típico" (1 min–3 h). Los viajes < 1 min son reales
    (estaciones vecinas a ~120 m) y los > 3 h son 0.04 %. Las métricas de
    duración usan la mediana, que es robusta a esos extremos.

Si cambias algo aquí, cambia también docs/data_contract.md.
"""

# ---------- Formato de origen ----------
TIMEZONE = "America/Mexico_City"   # horas del CSV = hora local, sin zona
TS_FORMAT = "dd/MM/yyyy HH:mm:ss"  # patrón de Spark (no de strftime)

# ---------- Integridad (cuarentena) ----------
MAX_DURATION_MIN = 24 * 60         # > 24 h: la bici no se devolvió, es un error

# ---------- Normalización de usuario ----------
VALID_GENDERS = ["M", "F", "O"]
UNKNOWN_GENDER_RAW = "?"
UNKNOWN_GENDER = "U"
MIN_AGE, MAX_AGE = 16, 90          # fuera de rango → null (no invalida el viaje)

# ---------- Llave del viaje ----------
# trip_id = SHA-256 de estas columnas CRUDAS (como vienen de bronze), unidas con "|".
# El orden importa: cambiarlo cambia todos los trip_id.
KEY_COLS = [
    "bike_id",
    "start_station_id",
    "start_date",
    "start_time",
    "end_station_id",
    "end_date",
    "end_time",
]
KEY_SEPARATOR = "|"

# ---------- Motivos de cuarentena (en orden de evaluación) ----------
DQ_FECHA_INVALIDA = "fecha_invalida"
DQ_ESTACION_NULA = "estacion_nula"
DQ_DURACION_NO_POSITIVA = "duracion_no_positiva"
DQ_DURACION_MAYOR_24H = "duracion_mayor_24h"



# ---------- Calidad: umbral de cuarentena (asset check en Dagster) ----------
# Profiling 2023–2026: peor mes 0.0056 % en cuarentena, promedio 0.0029 %.
# 0.1 % deja ~18x de margen: solo truena si algo cambia de verdad
# (por ejemplo, que el portal cambie el formato de fecha y medio mes caiga en cuarentena).
MAX_QUARANTINE_PCT = 0.1
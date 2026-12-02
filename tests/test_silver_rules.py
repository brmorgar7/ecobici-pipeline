"""Tests del contrato de datos aplicado en silver (jobs/silver_trips.py)."""
from datetime import datetime

import pytest

from ecobici import rules as R
from jobs.silver_trips import to_silver_schema, transform

pytestmark = pytest.mark.spark

# Esquema explícito, igual al de bronze: así Spark no tiene que adivinar tipos
# (con un None en una columna, adivinar falla)
BRONZE_SCHEMA = (
    "user_gender string, user_age string, bike_id string, "
    "start_station_id string, start_date string, start_time string, "
    "end_station_id string, end_date string, end_time string, "
    "source_file string, ingested_at timestamp"
)


def make_row(start_time="12:10:24", end_time="12:16:34", end_date="10/09/2026",
             gender="M", age="30", start_station="305", end_station="271"):
    """Un viaje crudo de bronze. Por defecto: válido, de 6 min 10 s."""
    return (gender, age, "7599129", start_station, "10/09/2026", start_time,
            end_station, end_date, end_time, "file.csv", datetime(2026, 10, 5, 9, 0))


def run(spark, *rows):
    df = spark.createDataFrame(list(rows), BRONZE_SCHEMA)
    return transform(df).collect()


# ---------- Integridad: cuarentena ----------

def test_viaje_normal_no_tiene_dq_reason(spark):
    (row,) = run(spark, make_row())
    assert row.dq_reason is None
    assert row.duration_min == pytest.approx(6 + 10 / 60)


@pytest.mark.parametrize(
    "kwargs, motivo",
    [
        ({"start_time": "25:99:00"}, R.DQ_FECHA_INVALIDA),
        ({"start_station": None}, R.DQ_ESTACION_NULA),
        ({"end_time": "12:10:24"}, R.DQ_DURACION_NO_POSITIVA),
        ({"end_date": "12/09/2026"}, R.DQ_DURACION_MAYOR_24H),
    ],
)
def test_motivos_de_cuarentena(spark, kwargs, motivo):
    (row,) = run(spark, make_row(**kwargs))
    assert row.dq_reason == motivo


# ---------- Normalización de usuario ----------

@pytest.mark.parametrize(
    "gender, age, gender_esperado, age_esperada",
    [
        ("f", "25", "F", 25),
        ("?", "30", R.UNKNOWN_GENDER, 30),
        ("X", "15", None, None),
        ("M", "91", "M", None),
        ("M", "40.0", "M", 40),
    ],
)
def test_normaliza_genero_y_edad(spark, gender, age, gender_esperado, age_esperada):
    (row,) = run(spark, make_row(gender=gender, age=age))
    assert row.user_gender == gender_esperado
    assert row.user_age == age_esperada


# ---------- Llave ----------

def test_trip_id_es_deterministico_y_sensible_a_columnas_crudas(spark):
    a, b, c = run(spark, make_row(), make_row(), make_row(end_time="12:16:35"))
    assert a.trip_id == b.trip_id
    assert a.trip_id != c.trip_id
    assert len(a.trip_id) == 64  # SHA-256 en hex


# ---------- Tiempo: el bug de las 6 horas (fase 3.2) ----------

def test_silver_guarda_hora_local_sin_zona(spark):
    """La hora del CSV (12:10 en CDMX) debe seguir siendo 12:10 al leerla con cualquier motor."""
    df = spark.createDataFrame([make_row()], BRONZE_SCHEMA)
    silver = to_silver_schema(transform(df))

    assert dict(silver.dtypes)["started_at"] == "timestamp_ntz"
    (row,) = silver.collect()
    assert row.started_at == datetime(2026, 9, 10, 12, 10, 24)
    assert (row.year, row.month) == (2026, 9)
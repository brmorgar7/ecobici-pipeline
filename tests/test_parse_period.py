from pathlib import Path

import pytest

from ingest.download_history import parse_period


@pytest.mark.parametrize(
    "url, esperado",
    [
        ("/wp-content/uploads/2022/08/2019-07.csv", (2019, 7)),
        ("/wp-content/uploads/2023/10/ecobici_2023_01.csv", (2023, 1)),
        ("/wp-content/uploads/2026/09/public_data_web_2026-08_2.csv", (2026, 8)),
        ("/wp-content/uploads/2023/11/datosabiertos_2023_octubre.csv", (2023, 10)),
        ("datos_abiertos_2022_diciembre.csv", (2022, 12)),
        ("2017-03-mar.csv", (2017, 3)),
        ("202105.csv", (2021, 5)),
        ("leeme.csv", None),
    ],
)
def test_parse_period(url, esperado):
    assert parse_period(url) == esperado


LINKS = Path("data/landing/_links.txt")


@pytest.mark.skipif(not LINKS.exists(), reason="no hay _links.txt descargado")
def test_todos_los_links_se_reconocen():
    urls = LINKS.read_text().splitlines()
    no_reconocidos = [u for u in urls if parse_period(u) is None]
    assert no_reconocidos == []
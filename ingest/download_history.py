"""Descarga el histórico de viajes de Ecobici a data/landing/."""
import argparse
import re
import time
from collections import defaultdict
from pathlib import Path
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

PAGE_URL = "https://ecobici.cdmx.gob.mx/datos-abiertos/"
LANDING = Path("data/landing")
HEADERS = {"User-Agent": "Mozilla/5.0 (ecobici-pipeline; proyecto personal)"}

MESES = {
    "enero": 1, "febrero": 2, "marzo": 3, "abril": 4,
    "mayo": 5, "junio": 6, "julio": 7, "agosto": 8,
    "septiembre": 9, "octubre": 10, "noviembre": 11, "diciembre": 12,
}

# Año (20XX) + separador opcional (- o _) + mes de 2 dígitos
RE_NUMERICO = re.compile(r"(20\d{2})[-_]?(\d{2})")
# Año (20XX) + guion bajo + mes en texto
RE_TEXTO = re.compile(r"(20\d{2})_([a-z]+)")


def parse_period(url: str) -> tuple[int, int] | None:
    """Extrae (año, mes) del nombre del archivo. Regresa None si no lo reconoce."""
    nombre = url.rsplit("/", 1)[-1].lower()

    m = RE_NUMERICO.search(nombre)
    if m:
        year, month = int(m.group(1)), int(m.group(2))
        if 1 <= month <= 12:
            return year, month

    m = RE_TEXTO.search(nombre)
    if m:
        year, texto = int(m.group(1)), m.group(2)
        if texto in MESES:
            return year, MESES[texto]

    return None



def list_csv_urls(page_url: str = PAGE_URL) -> list[str]:
    """Lee la página y regresa las URLs absolutas de todos los CSV."""
    resp = requests.get(page_url, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    urls = {
        urljoin(page_url, a["href"])
        for a in soup.find_all("a", href=True)
        if a["href"].lower().endswith(".csv")
    }
    return sorted(urls)


def download(url: str, dest: Path, retries: int = 3) -> bool:
    """Descarga en streaming. Regresa True si descargó, False si ya existía."""
    if dest.exists():
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")

    for intento in range(1, retries + 1):
        try:
            with requests.get(url, headers=HEADERS, stream=True, timeout=60) as r:
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
            tmp.rename(dest)
            return True
        except requests.RequestException as e:
            print(f"  intento {intento}/{retries} falló: {e}")
            time.sleep(2 ** intento)

    raise RuntimeError(f"No se pudo descargar {url}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Descarga histórico de Ecobici")
    parser.add_argument("--since", type=int, default=2023, help="año inicial")
    parser.add_argument("--dry-run", action="store_true", help="solo muestra el plan")
    args = parser.parse_args()

    urls = list_csv_urls()
    por_periodo: dict[tuple[int, int], list[str]] = defaultdict(list)
    no_reconocidos = []

    for url in urls:
        periodo = parse_period(url)
        if periodo is None:
            no_reconocidos.append(url)
        elif periodo[0] >= args.since:
            por_periodo[periodo].append(url)

    total = sum(len(v) for v in por_periodo.values())
    print(f"{len(urls)} links en la página · {total} archivos desde {args.since}")

    for url in no_reconocidos:
        print(f"⚠ no reconocido: {url}")
    for periodo, lista in sorted(por_periodo.items()):
        if len(lista) > 1:
            print(f"⚠ {periodo[0]}-{periodo[1]:02d} tiene {len(lista)} archivos")

    if args.dry_run:
        return

    for (year, month), lista in sorted(por_periodo.items()):
        for url in lista:
            nombre = url.rsplit("/", 1)[-1]
            dest = LANDING / f"year={year}" / f"month={month:02d}" / nombre
            if download(url, dest):
                print(f"✓ {dest}")
                time.sleep(1)
            else:
                print(f"· ya existe {dest}")


if __name__ == "__main__":
    main()
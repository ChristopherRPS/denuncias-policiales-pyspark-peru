"""
Perfila (y opcionalmente descarga) el dataset real de Denuncias Policiales
(PNP), publicado en la Plataforma Nacional de Datos Abiertos del Perú:

  - Denuncias Policiales (PNP) -- consolidado enero 2018 a julio 2026
    https://www.datosabiertos.gob.pe/dataset/denuncias-policiales

**Nota de transparencia:** el portal `datosabiertos.gob.pe` bloquea el acceso
de herramientas automatizadas (`robots.txt`), asi que la URL de descarga
directa del CSV no se pudo verificar/fijar de forma automatica desde el
entorno donde se construyo este proyecto. El flujo real que se uso para este
repo fue: abrir el dataset en el navegador, descargar el CSV manualmente, y
correr este script en modo `--profile-only` sobre lo ya descargado -- que es
exactamente lo que hace la funcion `profile_csv` de abajo, y lo que produjo
el esquema real documentado en `notebooks/silver/02_silver_limpieza.py`.

El archivo real viene en UTF-8, separado por comas, con todos los valores
entre comillas dobles -- `profile_csv` reporta el encoding/separador
detectado para confirmarlo antes de subir el archivo a Databricks.

Uso:
    python ingestion/download_pnp_dataset.py --profile-only
        # perfila los CSV que ya están en data/raw/ (o pásale --dir)

    python ingestion/download_pnp_dataset.py --profile-only --dir "/ruta/a/tu/carpeta"
        # perfila CSV en cualquier carpeta local, sin moverlos a data/raw/

    python ingestion/download_pnp_dataset.py --url NOMBRE=URL [--url ...]
        # descarga un archivo por URL directa a data/raw/ y lo perfila
"""
import argparse
import csv
import sys
from pathlib import Path

import requests

RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"

# Encoding real confirmado perfilando el CSV (UTF-8) -- se prueba primero,
# con fallback a Latin-1 por si una actualización futura del portal cambia el
# encoding (ya pasó con el dataset del Proyecto 2 original, ver docs/architecture.md).
CANDIDATE_ENCODINGS = ["utf-8", "latin-1"]


def download(name: str, url: str, out_dir: Path) -> Path:
    out_path = out_dir / name
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"Descargando {name} ...")
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(out_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
    size_mb = out_path.stat().st_size / (1024 * 1024)
    print(f"OK: {name} ({size_mb:.1f} MB) -> {out_path}")
    return out_path


def detect_encoding(path: Path) -> str:
    """Prueba UTF-8 primero (falla rápido con un decode estricto de una
    muestra); si falla, asume Latin-1 (que casi nunca falla al decodificar,
    por eso no sirve como primera prueba, solo como fallback)."""
    sample = path.read_bytes()[:65536]
    for enc in CANDIDATE_ENCODINGS:
        try:
            sample.decode(enc)
            return enc
        except UnicodeDecodeError:
            continue
    return "latin-1"


def profile_csv(path: Path) -> None:
    """Perfila un CSV sin cargarlo entero en memoria: encoding detectado,
    separador, columnas y conteo de filas. Esto es lo que se usó para
    confirmar el esquema real antes de escribir la lógica de silver/gold."""
    print(f"\n--- Perfil de {path.name} ---")
    encoding = detect_encoding(path)
    print(f"Encoding detectado: {encoding}")
    with open(path, encoding=encoding, errors="replace", newline="") as f:
        sample = f.read(4096)
        f.seek(0)
        try:
            dialect = csv.Sniffer().sniff(sample, delimiters=",;|\t")
        except csv.Error:
            dialect = csv.excel
            dialect.delimiter = ","
        reader = csv.reader(f, dialect)
        header = next(reader)
        print(f"Separador detectado: '{dialect.delimiter}'")
        print(f"Columnas ({len(header)}): {header}")
        row_count = 0
        first_rows = []
        for row in reader:
            row_count += 1
            if len(first_rows) < 3:
                first_rows.append(row)
        print(f"Filas de datos: {row_count:,}")
        print("Primeras filas de ejemplo:")
        for row in first_rows:
            print(f"  {row}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--profile-only",
        action="store_true",
        help="No descarga nada, solo perfila los CSV ya presentes en --dir (default: data/raw/)",
    )
    parser.add_argument(
        "--dir",
        type=str,
        default=None,
        help="Carpeta donde buscar/perfilar los CSV (default: data/raw/)",
    )
    parser.add_argument(
        "--url",
        action="append",
        default=[],
        metavar="NOMBRE=URL",
        help="Descarga un archivo por URL directa a data/raw/, formato NOMBRE=URL. Repetible.",
    )
    args = parser.parse_args()

    target_dir = Path(args.dir).expanduser() if args.dir else RAW_DIR

    if not args.profile_only:
        for item in args.url:
            if "=" not in item:
                print(f"ERROR: --url debe ser NOMBRE=URL, recibido: {item}", file=sys.stderr)
                continue
            name, url = item.split("=", 1)
            try:
                download(name, url, target_dir)
            except requests.RequestException as e:
                print(f"ERROR descargando {name}: {e}", file=sys.stderr)

    csvs = sorted(target_dir.glob("*.csv"))
    if not csvs:
        print(f"\nNo hay archivos CSV en {target_dir}.")
        print("Descarga el dataset manualmente desde el navegador (ver URL en el")
        print("docstring de este archivo) y colócalo ahí, o pasa --dir.")
        return

    for path in csvs:
        profile_csv(path)


if __name__ == "__main__":
    main()


import os
import shutil
from pathlib import Path

import morph_kgc
import pandas as pd

os.chdir(Path(__file__).resolve().parent)

TMP = Path("tmp_observaciones")
OUT = Path("rdf")
def generar_lote(csv_path: Path, mapping_path: Path, sufijo: str, columnas_req: list[str]) -> None:
    if not csv_path.exists():
        raise SystemExit(f"ERROR: no existe {csv_path}.")
    if not mapping_path.exists():
        raise SystemExit(f"ERROR: no existe {mapping_path}.")

    df = pd.read_csv(csv_path, dtype=str)

    for col in columnas_req:
        if col not in df.columns:
            raise SystemExit(
                f"ERROR: falta la columna '{col}' en {csv_path}. "
                "Aplica las operaciones correspondientes en OpenRefine."
            )
        vacias = df[col].isna() | (df[col].str.strip() == "")
        if vacias.any():
            raise SystemExit(
                f"ERROR: {vacias.sum()} filas con '{col}' vacío en {csv_path} "
                f"(primeras filas: {list(df.index[vacias][:5])})."
            )

    duplicadas = df.duplicated(subset=["EstacionId", "FechaHoraId"]).sum()
    if duplicadas:
        raise SystemExit(
            f"ERROR: {duplicadas} filas repiten estación y hora en {csv_path} "
            "(darían la misma URI)."
        )

    mapping_text = mapping_path.read_text(encoding="utf-8")
    origen = f'"./{csv_path.as_posix()}"'
    if origen not in mapping_text:
        raise SystemExit(f"ERROR: el mapping {mapping_path} no contiene rml:source {origen}.")

    TMP.mkdir(exist_ok=True)
    OUT.mkdir(exist_ok=True)
    filas_procesadas = 0

    try:
        for estacion, filas in df.groupby("EstacionId"):
            csv_estacion = TMP / f"{estacion}{sufijo}.csv"
            filas.to_csv(csv_estacion, index=False)

            mapping_estacion = TMP / f"{estacion}{sufijo}.rml"
            mapping_estacion.write_text(
                mapping_text.replace(origen, f'"./{csv_estacion.as_posix()}"'),
                encoding="utf-8",
            )

            config = f"""
[CONFIGURATION]
number_of_processes=1

[DataSource1]
mappings={mapping_estacion.as_posix()}
"""
            g = morph_kgc.materialize(config)
            destino = OUT / f"observaciones-{estacion}{sufijo}.nt"
            g.serialize(destination=str(destino), format="nt", encoding="utf-8")
            filas_procesadas += len(filas)
            mib = destino.stat().st_size / 2**20
            print(f"{destino}: {len(filas)} filas, {len(g)} triples, {mib:.1f} MiB")
    finally:
        shutil.rmtree(TMP, ignore_errors=True)

    if filas_procesadas != len(df):
        raise SystemExit(f"ERROR: se procesaron {filas_procesadas} filas de {len(df)}.")
    print(f"OK [{sufijo or 'HO4 base'}]: {filas_procesadas} filas procesadas, ninguna perdida.\n")


if __name__ == "__main__":
    generar_lote(
        csv_path=Path("csv/contaminacion-updated.csv"),
        mapping_path=Path("mappings/observaciones.rml"),
        sufijo="",
        columnas_req=["EstacionId", "FechaHoraId", "Estacion", "FechaHora"],
    )
    generar_lote(
        csv_path=Path("csv/contaminacion-updated-with-links.csv"),
        mapping_path=Path("mappings/observaciones-with-links.rml"),
        sufijo="-with-links",
        columnas_req=["EstacionId", "FechaHoraId", "Estacion", "FechaHora", "EstacionWikidataURI"],
    )

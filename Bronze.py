"""
Capa BRONZE - Pipeline C-MAPSS
================================
Objetivo: ingesta cruda de los archivos train_FD00X.txt, test_FD00X.txt
y RUL_FD00X.txt hacia tablas DuckDB, SIN transformar ni calcular nada.

Reglas de Bronze:
- No se calcula RUL aquí (eso es Silver).
- No se eliminan sensores ni se normaliza (eso es Silver).
- Solo se tipa, se nombra y se etiqueta con metadata (dataset_split, fd_subset).
"""

import re
from pathlib import Path

import duckdb
import pandas as pd

# -----------------------------------------------------------------------
# CONFIGURACIÓN
# -----------------------------------------------------------------------

RAW_DATA_DIR = Path("C:\\Users\\albei\\Desktop\\ETL+ML\\6.+Turbofan+Engine+Degradation+Simulation+Data+Set\\6. Turbofan Engine Degradation Simulation Data Set\\CMAPSSData")  # TODO: ajusta a tu carpeta descomprimida
DB_PATH = "bronze.duckdb"

# Empieza solo con FD001; agrega "FD002", "FD003", "FD004" cuando quieras escalar
FD_SUBSETS = ["FD001","FD002", "FD003", "FD004"]

# Nombres de columna según el formato oficial de NASA (26 columnas)
COLUMN_NAMES = (
    ["unit_number", "time_in_cycles", "setting_1", "setting_2", "setting_3"]
    + [f"sensor_{i}" for i in range(1, 22)]
)


# -----------------------------------------------------------------------
# FUNCIONES
# -----------------------------------------------------------------------

def load_train_or_test_file(filepath: Path, dataset_split: str, fd_subset: str) -> pd.DataFrame:

    DataFrame = pd.read_csv(filepath, sep=r"\s+", header=None)
    DataFrame.columns = COLUMN_NAMES
    DataFrame["dataset_split"] = dataset_split
    DataFrame["fd_subset"] = fd_subset

    return DataFrame

    raise NotImplementedError


def load_rul_file(filepath: Path, fd_subset: str) -> pd.DataFrame:
    """
    Lee el archivo RUL_FD00X.txt (una sola columna, sin header).

    TODO:
    1. Leer el archivo (una columna, sin nombre).
    2. Renombrar la columna a algo como 'rul_true'.
    3. Ojo: no trae unit_number explícito. El número de fila (empezando
       en 1) corresponde al unit_number del test set. Tienes que
       generarlo tú (pista: usa el índice del DataFrame + 1).
    4. Agregar columna de metadata fd_subset.
    5. Retornar el DataFrame.
    """
    DataFrame_RUL = pd.read_csv(filepath, sep=r"\s+", header=None)
    DataFrame_RUL.columns = ["rul_true"]
    DataFrame_RUL["unit_number"] = DataFrame_RUL.index + 1
    DataFrame_RUL["fd_subset"] = fd_subset

    return DataFrame_RUL
   


def write_to_bronze(df: pd.DataFrame, table_name: str, con: duckdb.DuckDBPyConnection) -> None:
    """
    Escribe (o agrega, si ya existe) un DataFrame a una tabla DuckDB.
    """
    existing_tables = con.execute("SHOW TABLES").df()["name"].tolist()

    if table_name not in existing_tables:
        con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM df")
    else:
        con.execute(f"INSERT INTO {table_name} SELECT * FROM df")
    


def run_bronze_pipeline() -> None:
    con = duckdb.connect(DB_PATH)

    con.execute("DROP TABLE IF EXISTS bronze_train")
    con.execute("DROP TABLE IF EXISTS bronze_test")
    con.execute("DROP TABLE IF EXISTS bronze_rul")

    for fd_subset in FD_SUBSETS:
        train_path = RAW_DATA_DIR / f"train_{fd_subset}.txt"
        test_path = RAW_DATA_DIR / f"test_{fd_subset}.txt"
        rul_path = RAW_DATA_DIR / f"RUL_{fd_subset}.txt"

        train_df = load_train_or_test_file(train_path, "train", fd_subset)
        test_df = load_train_or_test_file(test_path, "test", fd_subset)
        rul_df = load_rul_file(rul_path, fd_subset)

        write_to_bronze(train_df, "bronze_train", con)
        write_to_bronze(test_df, "bronze_test", con)
        write_to_bronze(rul_df, "bronze_rul", con)

        print(f"[Bronze] {fd_subset} procesado.")

    print(con.execute("SELECT * FROM bronze_train").df())
    #print(con.execute("SELECT fd_subset, COUNT(*) FROM bronze_train GROUP BY fd_subset").df())
    #print(con.execute("SELECT fd_subset, COUNT(*) FROM bronze_test GROUP BY fd_subset").df())
    #print(con.execute("SELECT fd_subset, COUNT(*) FROM bronze_rul GROUP BY fd_subset").df())
    con.close()




if __name__ == "__main__":
    run_bronze_pipeline()
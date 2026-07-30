import duckdb

DB_PATH = r"C:\Users\albei\Desktop\ETL+ML\bronze.duckdb"
con = duckdb.connect(DB_PATH)   # se abre UNA sola vez

# --- Silver: train ---
con.execute("DROP TABLE IF EXISTS silver_train")
con.execute("""
    CREATE TABLE silver_train AS
    SELECT
        *,
        MAX(time_in_cycles) OVER (PARTITION BY fd_subset, unit_number) AS max_time,
        MAX(time_in_cycles) OVER (PARTITION BY fd_subset, unit_number) - time_in_cycles AS rul
    FROM bronze_train
""")

# --- Silver: test ---
con.execute("DROP TABLE IF EXISTS silver_test")
con.execute("""
    CREATE TABLE silver_test AS
    SELECT
        bronze_test.*,
        rul_true,
        MAX(time_in_cycles) OVER (PARTITION BY fd_subset, unit_number) AS max_time,
        (MAX(time_in_cycles) OVER (PARTITION BY fd_subset, unit_number)) - time_in_cycles + rul_true AS rul
    FROM bronze_test
    JOIN bronze_rul USING (fd_subset, unit_number)
""")

# --- Verificaciones ---
print(con.execute("""
    SELECT unit_number, fd_subset, time_in_cycles, max_time, rul
    FROM silver_train
    WHERE fd_subset = 'FD001' AND unit_number = 1
    ORDER BY time_in_cycles
""").df())

print(con.execute("""
    SELECT *
    FROM silver_test
    WHERE fd_subset = 'FD001' AND unit_number = 1
    ORDER BY time_in_cycles
""").df())

"""

sensor_cols = [f"sensor_{i}" for i in range(1, 22)]

stddev_exprs = ", ".join([f"STDDEV({col}) AS std_{col}" for col in sensor_cols])

query = f"SELECT {stddev_exprs} FROM silver_train"

result = con.execute(query).df()
print(result.T)  # .T (transponer) para que se vea como una columna larga en vez de 21 columnas anchas
"""

sensor_cols = [f"sensor_{i}" for i in range(1, 22)]
stddev_exprs = ", ".join([f"STDDEV({col}) AS std_{col}" for col in sensor_cols])

query = f"""
    SELECT fd_subset, {stddev_exprs}
    FROM silver_train
    GROUP BY fd_subset
"""

result = con.execute(query).df()
print(result.set_index("fd_subset").T)

con.close()   # se cierra UNA sola vez, al final de todo
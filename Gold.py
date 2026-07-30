import duckdb

DB_PATH = r"C:\Users\albei\Desktop\ETL+ML\bronze.duckdb"
con = duckdb.connect(DB_PATH)

con.execute("DROP TABLE IF EXISTS gold_train")
con.execute("""
    CREATE TABLE gold_train AS
    SELECT unit_number, fd_subset, time_in_cycles, rul, setting_1, setting_2, setting_3,
           sensor_1, sensor_2, sensor_3, sensor_4, sensor_5, sensor_6, sensor_7, sensor_8,
           sensor_9, sensor_10, sensor_11, sensor_12, sensor_13, sensor_14, sensor_15,
           sensor_17, sensor_18, sensor_19, sensor_20, sensor_21
    FROM silver_train
""")

con.execute("DROP TABLE IF EXISTS gold_test")
con.execute("""
    CREATE TABLE gold_test AS
    SELECT unit_number, fd_subset, time_in_cycles, rul, setting_1, setting_2, setting_3,
           sensor_1, sensor_2, sensor_3, sensor_4, sensor_5, sensor_6, sensor_7, sensor_8,
           sensor_9, sensor_10, sensor_11, sensor_12, sensor_13, sensor_14, sensor_15,
           sensor_17, sensor_18, sensor_19, sensor_20, sensor_21
    FROM silver_test
""")




print(con.execute("""
SELECT *
FROM gold_train;
""").df())


print(con.execute("""
SELECT *
FROM gold_test;
""").df())


con.close()
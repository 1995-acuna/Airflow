from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook # para conectar a postgres
from datetime import datetime
import pandas as pd
import os # esto es para manejar rutas de archivos
import io # esto es para manejar buffers de memoria,es decir archivos en memoria


RAW_PATH = "/tmp/owid_covid_raw.csv" # ruta temporal para datos sin procesar
CLEAN_PATH = "/tmp/owid_covid_clean.csv" # ruta temporal para datos limpios

@dag(
    dag_id="etl_covid_pipeline",
    schedule="@once",
    start_date=datetime(2025, 10, 1),
    catchup=False
)
def etl_covid_pipeline():  # aca comiemza la definicion del dag
 
    #primera tarea: extraer datos😎
    @task
    def extract_data():
        URL = "https://raw.githubusercontent.com/owid/covid-19-data/master/public/data/owid-covid-data.csv"
        df = pd.read_csv(URL) # leer datos desde la url
        df.to_csv(RAW_PATH, index=False) # guardar datos sin procesar en archivo temporal, sin indice
        print(f"✅ Datos descargados: {len(df)} filas en {RAW_PATH}") # len es para contar filas


    #segunda tarea: transformar datos😎
    @task
    def transform_data():
        df = pd.read_csv(RAW_PATH) # leer datos sin procesar del archivo ya creado en la primera tarea
        df_clean = df[df["continent"].notna()][
            ["iso_code", "continent", "location", "date", "total_cases", "total_deaths", "population"]
        ] # filtrar solo filas con continente no nulo y seleccionar columnas relevantes

        df_clean = df_clean.replace("", pd.NA) # reemplazar cadenas vacias por NA
        df_clean["total_cases"] = pd.to_numeric(df_clean["total_cases"], errors="coerce") # convertir a numerico, forzar errores a NA
        df_clean["total_deaths"] = pd.to_numeric(df_clean["total_deaths"], errors="coerce")
        df_clean["population"] = pd.to_numeric(df_clean["population"], errors="coerce")

        df_clean.to_csv(CLEAN_PATH, index=False) # guardar datos limpios en archivo temporal, sin indice
        print(f"✅ Datos limpios guardados en {CLEAN_PATH}")


    #tercera tarea: cargar datos en postgres😎
    @task
    def load_to_postgres():
        hook = PostgresHook(postgres_conn_id="postgres") # conectar a postgres usando el hook de airflow
        conn = hook.get_conn() # obtener conexion
        cursor = conn.cursor() # obtener cursor para ejecutar comandos SQL

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS covid_data (
                iso_code TEXT,
                continent TEXT,
                location TEXT,
                date DATE,
                total_cases FLOAT,
                total_deaths FLOAT,
                population FLOAT
            )
        """)
        conn.commit() # confirmar la creacion de la tabla

        df = pd.read_csv(CLEAN_PATH)   # leer datos limpios desde el archivo temporal
         
        df = df.where(pd.notnull(df), None)  # Reemplazar NaN con None para que PostgreSQL pueda manejar los valores nulos

        buffer = io.StringIO() # crear un buffer en memoria
        df.to_csv(buffer, index=False, header=False) # escribir datos del dataframe al buffer sin indice y sin encabezado
        buffer.seek(0)  # mover el cursor del buffer al inicio

        cursor.copy_expert(
            """
            COPY covid_data (iso_code, continent, location, date, total_cases, total_deaths, population)
            FROM STDIN WITH (FORMAT CSV)
            """,
            buffer
        )

        conn.commit()
        cursor.close()
        conn.close()
        print("✅ Datos cargados en PostgreSQL con COPY")

    extract = extract_data()
    transform = transform_data()
    load = load_to_postgres()

    extract >> transform >> load

etl_covid_pipeline()



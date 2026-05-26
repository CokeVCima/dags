from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.suite.hooks.sheets import GSheetsHook
from gspread_formatting import *
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build
from sqlalchemy import text
from datetime import datetime
import pandas as pd
import logging
import gspread
from datetime import datetime
import os
from datetime import datetime
from helpers.conn import get_sql_engine


# =========================
# CONFIG
# =========================
SPREADSHEET_ID = "1_m_TgwySb1SwnaeO3zTLxyMwi6kHEOx9NNws-5VzIFY"
SHEET_NAMES = ["5512", "5580", "INGEBORG", "PGC", "AME"]
SHEET_RANGE = "A:D"
SQL_CONN_ID = "sql-conn-dev"
SCHEMA_DESTINO = "dbo"
TABLE_DESTINO = "facturas_conta"

TABLA_FQN = f"[{SCHEMA_DESTINO}].[{TABLE_DESTINO}]"
def extract_sheets(**context):
    hook = GSheetsHook(gcp_conn_id="google_sheets_default")
    temp = []
    for sheet in SHEET_NAMES:
        values = hook.get_values(spreadsheet_id=SPREADSHEET_ID, range_=f"{sheet}!{SHEET_RANGE}")
        temp.append(values)
        
    context['ti'].xcom_push(key="data", value=temp)


def prepare_table(**context):
    engine = get_sql_engine(SQL_CONN_ID)
    create_table_sql = f"""
    IF OBJECT_ID('{TABLA_FQN}', 'U') IS NULL
    BEGIN
        CREATE TABLE {TABLA_FQN} (
            UUID VARCHAR(255) NOT NULL,
            USO_CFDI VARCHAR(20) NULL,
            CONCEPTO VARCHAR(MAX) NULL,
            MONTO DECIMAL(18, 2) NULL
        )
    END
    """
    truncate_sql = f"TRUNCATE TABLE {TABLA_FQN}"
    with engine.begin() as conn:
        conn.execute(text(create_table_sql))
    with engine.begin() as conn:    
        conn.execute(text(truncate_sql))


     
 
def load_data(**context):
    engine = get_sql_engine(SQL_CONN_ID)
    data = context['ti'].xcom_pull(key="data", task_ids="extract_sheets")
    #data es una lista de listas(una por cada hoja)
    dfs = []
    expected_columns = ("UUID", "USO_CFDI", "CONCEPTO", "MONTO")
    #validacion por si la hoja esta vacia
    for values in data:
        if not values: 
            continue 
        df = pd.DataFrame(values[1:], columns=values[0])
        df = df.reindex(columns=expected_columns)
        dfs.append(df)
    
    final_df = pd.concat(dfs, ignore_index=True)
    final_df.columns = ("UUID", "USO_CFDI", "CONCEPTO", "MONTO") 
    final_df["MONTO"] = (
    final_df["MONTO"]
    .astype(str)
    .str.replace("$", "", regex=False)
    .str.replace(",", "", regex=False)
    .str.strip()
    )

    final_df["MONTO"] = pd.to_numeric(
        final_df["MONTO"],
        errors="coerce"
    )
    final_df.to_sql(TABLE_DESTINO, con=engine, schema=SCHEMA_DESTINO, if_exists="append", index=False)


def generate_report(**context):
    engine = get_sql_engine(SQL_CONN_ID)

    queryI = """
    SELECT DISTINCT JrnlEntryCntrySpecificRef1_1 as "UUID"
	,f.USO_CFDI
	,c.AccountingDocument as "ASIENTO CONTABLE"
	,c.GLAccount as "CUENTA"
	,c.FiscalYear as "AÑO FISCAL"
	,c.CompanyCode AS "COMPAÑIA"
	,f.CONCEPTO
    ,f.MONTO
  FROM DEV.dbo.[facturas_conta] f
  JOIN [DBBI_SAP].[dbo].[SAP_Conta]  c
  on c.JrnlEntryCntrySpecificRef1_1 = f.UUID
  where c.GLAccount like '1600%'
  AND f.USO_CFDI like 'i%'
  AND ( 
  f.CONCEPTO like '% antici%'
  or f.CONCEPTO like 'antici%'
  or f.CONCEPTO like '% finiq%'
  or f.CONCEPTO like 'finiq%'
  )
    """
    queryG = """
     SELECT DISTINCT c.JrnlEntryCntrySpecificRef1_1 AS "UUID"
	,f.USO_CFDI as "USO DE CFDI"
    ,c.AccountingDocument AS "ASIENTO CONTABLE"
	,c.GLAccount AS "CUENTA"
	,c.FiscalYear AS "AÑO FISCAL" 
	,c.CompanyCode AS "COMPAÑIA"
    ,f.CONCEPTO
    ,f.MONTO
  FROM DEV.dbo.[facturas_conta] f
  JOIN [DBBI_SAP].[dbo].[SAP_Conta]  c
  on c.JrnlEntryCntrySpecificRef1_1 = f.UUID
  where c.GLAccount like '1600%'
  and f.USO_CFDI like 'g%'
    """
    #GENERO DATAFRAMES DE LAS QUERYS

    dfi = pd.read_sql_query(queryI, con=engine)
    dfg = pd.read_sql_query(queryG, con=engine)

    datos_i = [dfi.columns.tolist()] + dfi.values.tolist() if not dfi.empty else []
    datos_g = [dfg.columns.tolist()] + dfg.values.tolist() if not dfg.empty else []

    data = context['ti'].xcom_push(key="data", value={"datos_i": datos_i, "datos_g": datos_g})

def format_report_sheet(worksheet, num_rows):
    # 1. Formato para el ENCABEZADO (Fila 1)
    # Fondo azul oscuro, texto blanco, negrita y centrado
    header_fmt = cellFormat(
        backgroundColor=color(0.1, 0.2, 0.4),  # Azul corporativo elegante
        textFormat=textFormat(bold=True, foregroundColor=color(1, 1, 1), fontSize=11),
        horizontalAlignment='CENTER'
    )
    format_cell_range(worksheet, '1:1', header_fmt)

    # 2. Congelar la primera fila para mantener los títulos visibles al hacer scroll
    set_frozen(worksheet, rows=1)

    # 3. Zebra Striping (Filas alternas grises para leer mejor)
    if num_rows > 1:
        rule = ConditionalFormatRule(
            ranges=[GridRange.from_a1_range(f'A2:Z{num_rows}', worksheet)],
            booleanRule=BooleanRule(
                condition=BooleanCondition('CUSTOM_FORMULA', ['=ISODD(ROW())']),
                format=cellFormat(backgroundColor=color(0.96, 0.96, 0.96)) # Gris muy claro
            )
        )
        rules = get_conditional_format_rules(worksheet)
        rules.append(rule)
        rules.save()

    # 4. Ajustar el ancho de las columnas por defecto para que no se corte el texto
    set_column_width(worksheet, 'A:Z', 145)
    set_column_width(worksheet, 'A', 300)
    set_column_width(worksheet, 'G', 380)


def Create_Spreadsheet(**context):

    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive"
    ]

    creds = Credentials.from_service_account_file(
        "/home/marcoromero/airflow/dags/authgoogle/authproject.json",
        scopes=scopes
    )

    drive_service = build(
        "drive",
        "v3",
        credentials=creds
    )

    fecha = datetime.now().strftime("%d-%m-%Y")

    file_metadata = {
        "name": f"Reporte Anticipos {fecha}",
        "mimeType": "application/vnd.google-apps.spreadsheet",
        "parents": ["1Hr8pkm6GJW0KQ80HuzpcHrdk0t8T_tOn"]
    }

    file = drive_service.files().create(
        body=file_metadata,
        supportsAllDrives=True,
        fields="id, webViewLink",
    ).execute()

    client = gspread.authorize(creds)
    spreadsheet = client.open_by_key(file["id"])

    data = context['ti'].xcom_pull(key="data", task_ids="generate_report")
    datos_i = data["datos_i"]
    datos_g = data["datos_g"]

    if datos_i:
        hoja_i = spreadsheet.add_worksheet(title="Reporte I", rows="1000", cols="8")
        hoja_i.update(range_name="A1", values=datos_i)
        format_report_sheet(hoja_i, len(datos_i))
    
    if datos_g:
        hoja_g = spreadsheet.add_worksheet(title="Reporte G", rows="1000", cols="8")
        hoja_g.update(range_name="A1", values=datos_g)
        format_report_sheet(hoja_g, len(datos_g))
    
    if datos_i or datos_g:
        spreadsheet.del_worksheet(spreadsheet.sheet1)

    logging.info(file["webViewLink"])


 #def upload_drive(**context):

with DAG(
    dag_id="conta_dag_v3",
    start_date=datetime(2024, 6, 1),
    #schedule="@monthly",
    catchup=False
) as dag:

    t1 = PythonOperator(
        task_id="extract_sheets",
        python_callable=extract_sheets,
    )

    t2 = PythonOperator(
        task_id="prepare_table",
        python_callable=prepare_table,
    )

    t3 = PythonOperator(
        task_id="load_data",
        python_callable=load_data,
    )
    t4 = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )
    t5 = PythonOperator(
        task_id="create_spreadsheet",
        python_callable=Create_Spreadsheet,
    )

    t1 >> t2 >> t3 >> t4 >> t5

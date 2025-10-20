import os
import time
import pandas as pd
import sqlalchemy as sa
import boto3
import redshift_connector
import logging
from typing import Optional, Tuple
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

try:
    DB_SOURCE_CONN_STR: str = os.environ.get('DB_SOURCE_CONN_STR', "postgresql://user:password@db:5432/lionparcel")
    AWS_REGION: str = os.environ['AWS_REGION']
    S3_BUCKET: str = os.environ['S3_BUCKET_NAME']
    IAM_ROLE_ARN: str = os.environ['REDSHIFT_IAM_ROLE_ARN']
    REDSHIFT_HOST: str = os.environ['REDSHIFT_HOST']
    REDSHIFT_DB: str = os.environ['REDSHIFT_DB']
    REDSHIFT_USER: str = os.environ['REDSHIFT_USER']
    REDSHIFT_PASSWORD: str = os.environ['REDSHIFT_PASSWORD']
except KeyError as e:
    logging.error(f"FATAL: Environment variable {e} not set. Check .env file.")
    exit(1)

TARGET_SCHEMA: str = "public"
TARGET_TABLE: str = "dwh_retail_transactions"
STAGING_TABLE: str = f"temp_stg_{TARGET_TABLE}_{time.strftime('%Y%m%d%H%M%S')}" 
LAST_RUN_FILE: str = "/app/last_run_main.txt"
DEFAULT_HWM: str = "1970-01-01 00:00:00"

CREATE_TARGET_SQL = f"""
CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.{TARGET_TABLE} (
    id BIGINT NOT NULL, 
    customer_id INT, 
    last_status VARCHAR(50), 
    pos_origin VARCHAR(100),
    pos_destination VARCHAR(100), 
    created_at TIMESTAMP, 
    updated_at TIMESTAMP, 
    deleted_at TIMESTAMP,
    PRIMARY KEY(id)
)
DISTKEY(id) 
SORTKEY (updated_at);
"""

INCREMENTAL_EXTRACT_SQL = """
SELECT id, customer_id, last_status, pos_origin, pos_destination, created_at, updated_at, deleted_at
FROM retail_transactions
WHERE updated_at > :last_run_ts
ORDER BY updated_at ASC
"""

DELETE_MERGE_SQL = f"""
DELETE FROM {TARGET_SCHEMA}.{TARGET_TABLE}
USING {STAGING_TABLE}
WHERE {TARGET_SCHEMA}.{TARGET_TABLE}.id = {STAGING_TABLE}.id;
"""

INSERT_MERGE_SQL = f"INSERT INTO {TARGET_SCHEMA}.{TARGET_TABLE} SELECT * FROM {STAGING_TABLE};"


def get_last_run_timestamp(filepath: str) -> str:
    try:
        with open(filepath, "r") as f:
            timestamp = f.read().strip()
            logging.info(f"Read HWM: {timestamp}")
            return timestamp
    except FileNotFoundError:
        logging.warning(f"HWM file not found. Using default '{DEFAULT_HWM}'.")
        return DEFAULT_HWM

def save_last_run_timestamp(filepath: str, ts: pd.Timestamp):
    try:
        ts_str = ts.strftime("%Y-%m-%d %H:%M:%S.%f") 
        with open(filepath, "w") as f:
            f.write(ts_str)
        logging.info(f"Saved new HWM: {ts_str}")
    except Exception as e:
        logging.error(f"Failed to save HWM: {e}")

def delete_s3_file(bucket: str, s3_key: str, region: str):
    try:
        s3_client = boto3.client('s3', region_name=region)
        s3_client.delete_object(Bucket=bucket, Key=s3_key)
        logging.info(f"Deleted S3 staging file: s3://{bucket}/{s3_key}")
    except ClientError as e:
        logging.error(f"Failed to delete S3 object {s3_key}: {e}")


def extract_data(connection_string: str, last_timestamp: str) -> Optional[pd.DataFrame]:
    engine = None
    try:
        engine = sa.create_engine(connection_string)
        query = sa.text(INCREMENTAL_EXTRACT_SQL)
        logging.info(f"Extracting data updated after: {last_timestamp}")
        df = pd.read_sql(query, engine, params={'last_run_ts': last_timestamp})
        logging.info(f"Extracted {len(df)} rows.")
        return df
    except Exception as e:
        logging.error(f"Error during EXTRACT from PostgreSQL: {e}")
        return None
    finally:
        if engine:
            engine.dispose()

def transform_data(df: pd.DataFrame) -> Tuple[Optional[pd.DataFrame], Optional[pd.Timestamp]]:
    if df is None or df.empty:
        logging.info("No data to transform.")
        return None, None
    try:
        for col in ['created_at', 'updated_at']:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors='coerce')
                
                if df[col].dt.tz is not None:
                    df[col] = df[col].dt.tz_localize(None)
                
        # Perbaikan Kritis untuk Soft Delete (deleted_at)
        if 'deleted_at' in df.columns:
            df['deleted_at'] = pd.to_datetime(df['deleted_at'], errors='coerce')
            if df['deleted_at'].dt.tz is not None:
                 df['deleted_at'] = df['deleted_at'].dt.tz_localize(None)
            # Konversi kolom datetime yang dapat berisi NULL (NaT) menjadi tipe object (datetime.datetime or None)
            df['deleted_at'] = df['deleted_at'].apply(lambda x: x if pd.notna(x) else None)
        
        if 'id' in df.columns:
            df['id'] = df['id'].astype('Int64')
        if 'customer_id' in df.columns:
            df['customer_id'] = df['customer_id'].astype('Int32')

        max_updated_at = df['updated_at'].max() if not df.empty else None
        logging.info("TRANSFORM completed.")
        return df, max_updated_at
    except Exception as e:
        logging.error(f"Error during TRANSFORM: {e}")
        return None, None

def stage_to_s3(df: pd.DataFrame, bucket: str, region: str) -> Tuple[Optional[str], Optional[str]]:
    if df is None or df.empty:
        logging.info("No data to stage to S3.")
        return None, None

    local_parquet_path = "/tmp/main_data.parquet"
    s3_uri = None
    s3_key = None
    try:
        df.to_parquet(local_parquet_path, index=False, engine='pyarrow')

        s3_client = boto3.client('s3', region_name=region)
        now = pd.Timestamp.now()
        s3_key = f"staging/retail_transactions/{now.strftime('%Y/%m/%d/%H%M%S')}_data.parquet"
        s3_uri = f"s3://{bucket}/{s3_key}"

        s3_client.upload_file(local_parquet_path, bucket, s3_key)
        logging.info(f"Data uploaded to {s3_uri}")
        return s3_uri, s3_key
    except Exception as e:
        logging.error(f"Error staging data to S3: {e}")
        return None, None
    finally:
        if os.path.exists(local_parquet_path):
            os.remove(local_parquet_path)

def load_to_redshift(s3_uri: str) -> Tuple[bool, int, int]:
    conn = None
    cursor = None
    success = False
    deleted_rows = 0
    inserted_rows = 0
    try:
        conn = redshift_connector.connect(
            host=REDSHIFT_HOST, database=REDSHIFT_DB, user=REDSHIFT_USER, password=REDSHIFT_PASSWORD
        )
        conn.autocommit = False
        cursor = conn.cursor()
        logging.info("Connected to Redshift.")

        cursor.execute(CREATE_TARGET_SQL)
        create_staging_sql = f"CREATE TEMPORARY TABLE {STAGING_TABLE} (LIKE {TARGET_SCHEMA}.{TARGET_TABLE});"
        cursor.execute(create_staging_sql)
        logging.info(f"Ensured target table exists, created temporary staging table.")

        cursor.execute("BEGIN;")

        copy_sql = f"""COPY {STAGING_TABLE} FROM '{s3_uri}'
                       IAM_ROLE '{IAM_ROLE_ARN}' FORMAT AS PARQUET;"""
        cursor.execute(copy_sql)
        
        cursor.execute(DELETE_MERGE_SQL)
        deleted_rows = cursor.rowcount
        logging.info(f"MERGE DELETE: {deleted_rows} rows affected.")

        cursor.execute(INSERT_MERGE_SQL)
        inserted_rows = cursor.rowcount
        logging.info(f"MERGE INSERT: {inserted_rows} rows affected.")

        cursor.execute(f"DROP TABLE {STAGING_TABLE};")
        cursor.execute("COMMIT;")
        logging.info("Redshift transaction committed.")
        success = True

    except Exception as e:
        logging.error(f"Error during Redshift LOAD: {e}")
        if conn:
            conn.rollback()
            logging.warning("Redshift transaction rolled back.")
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
            logging.info("Closed Redshift connection.")
    return success, deleted_rows, inserted_rows

def run_main_etl_pipeline():
    logging.info("Starting MAIN ETL Pipeline...")

    last_ts_str = get_last_run_timestamp(LAST_RUN_FILE)
    extracted_df = extract_data(DB_SOURCE_CONN_STR, last_ts_str)

    if extracted_df is None or extracted_df.empty:
        logging.info("Pipeline finished: No new data.")
        return

    transformed_df, max_update_ts = transform_data(extracted_df)

    if transformed_df is None or max_update_ts is None:
        logging.error("Pipeline failed during transformation.")
        return

    staged_s3_uri, s3_key = stage_to_s3(transformed_df, S3_BUCKET, AWS_REGION)

    if staged_s3_uri is None or s3_key is None:
        logging.error("Pipeline failed during S3 staging.")
        return
        
    load_success, deleted_rows, inserted_rows = load_to_redshift(staged_s3_uri)

    if load_success:
        save_last_run_timestamp(LAST_RUN_FILE, max_update_ts)
        delete_s3_file(S3_BUCKET, s3_key, AWS_REGION)
        logging.info(f"SUMMARY: Deleted/Updated={deleted_rows}, Inserted={inserted_rows}. Pipeline finished successfully.")
    else:
        logging.error("Pipeline failed during Redshift load.")

if __name__ == "__main__":
    run_main_etl_pipeline()

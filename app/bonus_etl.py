import os
import json
import pandas as pd
import boto3
import redshift_connector
import logging
from typing import Optional, List, Dict, Any, Tuple
from botocore.exceptions import ClientError


logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

try:
    JSON_SOURCE_DIR: str = "/app/data_json"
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
TARGET_TABLE: str = "dwh_json_summary"


CREATE_TARGET_SQL = f"""
CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.{TARGET_TABLE} (
    id VARCHAR(10) NOT NULL, 
    runtime_date DATE, 
    load_time FLOAT, 
    message VARCHAR(256),
    PRIMARY KEY(id)
)
DISTKEY(id)
SORTKEY (runtime_date);
"""

# --- Fungsi Utilitas ---

def delete_s3_file(bucket: str, s3_key: str, region: str):
    try:
        s3_client = boto3.client('s3', region_name=region)
        s3_client.delete_object(Bucket=bucket, Key=s3_key)
        logging.info(f"Deleted S3 staging file: s3://{bucket}/{s3_key}")
    except ClientError as e:
        logging.error(f"Failed to delete S3 object {s3_key}: {e}")

# --- Tahap Pipeline (E, T, L) ---

def parse_metric_entry(metric: Dict[str, Any], filename: str) -> Optional[Dict[str, Any]]:
    metric_id = metric.get("Id")
    timestamps = metric.get("Timestamps", [])
    values = metric.get("Values", [])

    if not timestamps or not values:
        logging.warning(f"Timestamps or Values empty for ID {metric_id} in {filename}.")
        return None
    
    try:
        valid_timestamps = pd.to_datetime(timestamps, errors='coerce').dropna()
        if valid_timestamps.empty:
            logging.warning(f"No valid timestamps found for ID {metric_id} in {filename}.")
            return None
            
        runtime_date = valid_timestamps.max().date()
        
        avg_value_ms = sum(values) / len(values)
        # Konversi ms ke menit: (ms / 1000) / 60
        avg_load_time_minutes = (avg_value_ms / 1000) / 60

        return {
            "id": metric_id,
            "runtime_date": str(runtime_date),
            "load_time": avg_load_time_minutes,
        }

    except Exception as calc_e:
        logging.warning(f"Calculation error for ID {metric_id} in {filename}: {calc_e}")
        return None

def process_json_directory(directory: str) -> Optional[pd.DataFrame]:
    all_processed_data: List[Dict[str, Any]] = []

    try:
        files = [f for f in os.listdir(directory) if f.endswith('.json')]
    except FileNotFoundError:
        logging.error(f"Directory not found: {directory}.")
        return None

    logging.info(f"Found {len(files)} JSON files to process.")

    for filename in files:
        filepath = os.path.join(directory, filename)
        try:
            with open(filepath, 'r') as f:
                data = json.load(f)

            messages = data.get("Messages", [])
            message_desc = messages[0].get("Description") if messages else None

            for metric in data.get("MetricDataResults", []):
                parsed_entry = parse_metric_entry(metric, filename)
                if parsed_entry:
                    parsed_entry["message"] = message_desc
                    all_processed_data.append(parsed_entry)

        except json.JSONDecodeError:
            logging.warning(f"JSON parsing failed for: {filename}. Skipping.")
        except Exception as e:
            logging.error(f"Error reading/processing file {filename}: {e}.")

    if not all_processed_data:
        logging.warning("No data successfully processed from JSON files.")
        return None
    
    df = pd.DataFrame(all_processed_data)
    
    # Final data type cleanup for staging
    df['id'] = df['id'].astype(str).fillna('')
    df['runtime_date'] = pd.to_datetime(df['runtime_date'], errors='coerce').replace({pd.NaT: None})
    df['load_time'] = pd.to_numeric(df['load_time'], errors='coerce')
    df['message'] = df['message'].astype(str).fillna('')

    logging.info(f"Successfully processed {len(df)} records.")
    return df

def stage_bonus_to_s3(df: pd.DataFrame, bucket: str, region: str) -> Tuple[Optional[str], Optional[str]]:
    if df is None or df.empty:
        return None, None

    local_parquet_path = "/tmp/bonus_data.parquet"
    s3_uri = None
    s3_key = None
    try:
        df.to_parquet(local_parquet_path, index=False)

        s3_client = boto3.client('s3', region_name=region)
        now = pd.Timestamp.now()
        s3_key = f"staging/json_summary/{now.strftime('%Y%m%d')}_summary.parquet"
        s3_uri = f"s3://{bucket}/{s3_key}"

        s3_client.upload_file(local_parquet_path, bucket, s3_key)
        logging.info(f"Bonus data uploaded to {s3_uri}")
        return s3_uri, s3_key

    except Exception as e:
        logging.error(f"Error staging bonus data to S3: {e}")
        return None, None
    finally:
        if os.path.exists(local_parquet_path):
            os.remove(local_parquet_path)

def load_bonus_to_redshift(s3_uri: str) -> bool:
    conn = None
    cursor = None
    success = False
    try:
        conn = redshift_connector.connect(
            host=REDSHIFT_HOST, database=REDSHIFT_DB, user=REDSHIFT_USER, password=REDSHIFT_PASSWORD
        )
        conn.autocommit = False
        cursor = conn.cursor()
        logging.info("Connected to Redshift for bonus data load.")

        cursor.execute(CREATE_TARGET_SQL)
        logging.info(f"Ensured table '{TARGET_TABLE}' exists.")

        cursor.execute("BEGIN;")

        cursor.execute(f"TRUNCATE {TARGET_SCHEMA}.{TARGET_TABLE};")
        logging.info(f"Truncated target table '{TARGET_TABLE}' (Replace Strategy).")

        copy_sql = f"""COPY {TARGET_SCHEMA}.{TARGET_TABLE} FROM '{s3_uri}'
                         IAM_ROLE '{IAM_ROLE_ARN}' FORMAT AS PARQUET;"""
        cursor.execute(copy_sql)
        
        cursor.execute("COMMIT;")
        logging.info("Redshift transaction committed.")
        success = True

    except Exception as e:
        logging.error(f"Error during Redshift LOAD for bonus data: {e}")
        if conn:
            conn.rollback()
            logging.warning("Redshift transaction rolled back.")
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
            logging.info("Closed Redshift connection.")
    return success

# --- Orchestration Utama ---

def run_bonus_etl_pipeline():
    logging.info("Starting BONUS ETL Pipeline...")

    processed_df = process_json_directory(JSON_SOURCE_DIR)

    if processed_df is None or processed_df.empty:
        logging.info("Pipeline finished: No data processed from JSON.")
        return

    staged_s3_uri, s3_key = stage_bonus_to_s3(processed_df, S3_BUCKET, AWS_REGION)

    if staged_s3_uri is None or s3_key is None:
        logging.error("Pipeline failed during S3 staging.")
        return

    load_success = load_bonus_to_redshift(staged_s3_uri)

    if load_success and s3_key:
        delete_s3_file(S3_BUCKET, s3_key, AWS_REGION)
        logging.info("BONUS ETL Pipeline finished successfully.")
    else:
        logging.error("BONUS ETL Pipeline failed during Redshift load.")

if __name__ == "__main__":
    run_bonus_etl_pipeline()

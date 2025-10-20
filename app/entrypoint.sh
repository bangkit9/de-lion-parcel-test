#!/bin/bash
# Exit immediately if a command exits with a non-zero status.
set -e

POSTGRES_WAIT_SECONDS=30
RETAIL_CYCLE_SECONDS=60
HWM_DIR="/app"

echo "[$(date '+%Y-%m-%d %H:%M:%S')] Waiting ${POSTGRES_WAIT_SECONDS} seconds for PostgreSQL to initialize..."
sleep ${POSTGRES_WAIT_SECONDS}
echo "[$(date '+%Y-%m-%d %H:%M:%S')] PostgreSQL should be ready. Starting ETL cycles."

# Initialize flag for the previous month
touch ${HWM_DIR}/bonus_ran_$(date +%Y-%m --date='-1 month')

while true
do
  # 1. RUN HOURLY INCREMENTAL LOAD (RETAIL)
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Running main ETL pipeline (Retail Transactions)..."
  # Mengganti Python import dengan eksekusi script langsung
  python /app/main_etl.py 
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Main ETL pipeline finished successfully."

  # 2. RUN MONTHLY FULL LOAD (BONUS JSON)
  if [ $(date +%d) -eq 1 ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Today is the 1st. Checking for bonus ETL run..."
    CURRENT_MONTH_FLAG="${HWM_DIR}/bonus_ran_$(date +%Y-%m)"

    if [ ! -f "$CURRENT_MONTH_FLAG" ]; then
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] Bonus ETL flag for $(date +%Y-%m) not found. Running bonus ETL pipeline..."
      # Mengganti Python import dengan eksekusi script langsung
      python /app/bonus_etl.py
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] Bonus ETL pipeline finished successfully."
      touch "$CURRENT_MONTH_FLAG"
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] Created bonus ETL flag: $CURRENT_MONTH_FLAG"
    else
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] Bonus ETL already ran for $(date +%Y-%m). Skipping."
    fi
  else
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Not the 1st of the month, skipping bonus ETL check."
  fi

  # 3. SLEEP
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Cycle complete. Sleeping for ${RETAIL_CYCLE_SECONDS} seconds..."
  sleep ${RETAIL_CYCLE_SECONDS}
done
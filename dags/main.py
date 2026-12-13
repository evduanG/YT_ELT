from airflow import DAG
import pendulum
from datetime import datetime, timedelta

from api.video_stats import (
    get_playlist_id,
    get_video_ids,
    extract_video_data,
    save_to_json,
)

from datawarehouse.dwh import staging_table, core_table

# Define the local timezone
local_tz = pendulum.timezone("Asia/Jerusalem")

# Default Args
default_args = {
    "owner": "dataengineers",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "data@engineers.com",
    # 'retries': 1,
    # 'retry_delay': timedelta(minutes=5),
    "max_active_runs": 1,
    "dagrun_timeout": timedelta(hours=1),
    "start_date": datetime(2025, 1, 1, tzinfo=local_tz),
    # 'end_date': datetime(2030, 12, 31, tzinfo=local_tz),
}


with DAG(
    dag_id="produce_json",
    default_args=default_args,
    description="DAG to produce JSON file with raw data",
    schedule="0 14 * * *",
    catchup=False,
) as dag_produce:
    # Define task
    playlist_id = get_playlist_id()   
    videos_ids = get_video_ids(playlist_id)
    extract_data = extract_video_data(videos_ids)
    save_json = save_to_json(extract_data)

    # Define dependencies
    playlist_id >>  videos_ids >> extract_data >> save_json


with DAG(
    dag_id="updata_db",
    default_args=default_args,
    description="DAG to process JSON and Insert/Updata/Delete into staging and core schema",
    schedule="0 15 * * *",
    catchup=False,
) as dag_update_db:
    # Define task
    update_staging =  staging_table(),
    update_core = core_table()
    
    # Define dependencies
    update_staging >> update_core
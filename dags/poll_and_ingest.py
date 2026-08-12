from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import subprocess
import os

DOWNLOAD_DIR = "/opt/airflow/data/downloads"

@dag(
    dag_id="poll_and_ingest",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
)
def poll_and_ingest():

    @task
    def get_pending_episodes() -> list[dict]:
        hook = PostgresHook(postgres_conn_id="tv_queue_pg")
        rows = hook.get_records(
            "SELECT id, source_url FROM episodes WHERE status = 'pending' LIMIT 10;"
        )
        return [{"id": r[0], "source_url": r[1]} for r in rows]

    @task
    def download_video(episode: dict):
        hook = PostgresHook(postgres_conn_id="tv_queue_pg")
        episode_id = episode["id"]
        url = episode["source_url"]

        hook.run(
            "UPDATE episodes SET status = 'downloading', updated_at = now() WHERE id = %s;",
            parameters=(episode_id,),
        )

        os.makedirs(DOWNLOAD_DIR, exist_ok=True)
        output_template = f"{DOWNLOAD_DIR}/{episode_id}.%(ext)s"

        result = subprocess.run(
            ["yt-dlp", "-f", "best", "-o", output_template, url],
            capture_output=True, text=True, timeout=600,
        )

        if result.returncode == 0:
            files = [f for f in os.listdir(DOWNLOAD_DIR) if f.startswith(f"{episode_id}.")]
            local_path = f"{DOWNLOAD_DIR}/{files[0]}" if files else None
            hook.run(
                "UPDATE episodes SET status = 'downloaded', local_path = %s, updated_at = now() WHERE id = %s;",
                parameters=(local_path, episode_id),
            )
        else:
            hook.run(
                "UPDATE episodes SET status = 'failed', error_message = %s, updated_at = now() WHERE id = %s;",
                parameters=(result.stderr[:1000], episode_id),
            )

    episodes = get_pending_episodes()
    download_video.expand(episode=episodes)


poll_and_ingest()

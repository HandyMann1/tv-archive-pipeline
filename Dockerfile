FROM apache/airflow:3.3.0

USER root
RUN apt-get update && apt-get install -y ffmpeg curl unzip && apt-get clean
RUN curl -fsSL https://deno.land/install.sh | DENO_INSTALL=/usr/local sh
USER airflow
RUN pip install --no-cache-dir yt-dlp python-telegram-bot

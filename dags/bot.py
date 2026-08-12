import os
import psycopg2
from telegram import Update
from telegram.ext import ApplicationBuilder, MessageHandler, ContextTypes, filters

DB_CONN = {
    "host": "postgres",
    "port": 5432,
    "dbname": "tv_queue",
    "user": "airflow",
    "password": os.environ["POSTGRES_PASSWORD"],
}

async def handle_link(update: Update, context: ContextTypes.DEFAULT_TYPE):
    url = update.message.text.strip()
    if not url.startswith("http"):
        await update.message.reply_text("Пришли ссылку на видео")
        return

    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("INSERT INTO episodes (source_url, status) VALUES (%s, 'pending');", (url,))
    conn.commit()
    cur.close()
    conn.close()

    await update.message.reply_text("Добавлено в очередь")

app = ApplicationBuilder().token(os.environ["TELEGRAM_BOT_TOKEN"]).build()
app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_link))
app.run_polling()

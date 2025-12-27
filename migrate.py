import sqlite3

# <-- подставь сюда значение DB_PATH из твоего проекта
DB_PATH = r"By14_tradingbot.sqlite"

conn = sqlite3.connect(DB_PATH)
cur = conn.cursor()

try:
    cur.execute(
        "ALTER TABLE users ADD COLUMN auto_news INTEGER NOT NULL DEFAULT 0;")
    print("Колонка auto_news успешно добавлена!")
except Exception as e:
    print("Ошибка:", e)

conn.commit()
conn.close()

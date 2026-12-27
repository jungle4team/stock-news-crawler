import os

import psycopg


def database():
    url = os.getenv("NEWS_DATABASE_URL", "postgresql://localhost:5432/stock")
    db = psycopg.connect(url, autocommit=True)
    db.execute("SET TIME ZONE 'Asia/Seoul'")
    return db

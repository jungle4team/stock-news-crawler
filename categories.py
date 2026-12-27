from news.classification.categories import backfill
from news.database import database


if __name__ == "__main__":
    with database() as db:
        print("Updated", backfill(db))

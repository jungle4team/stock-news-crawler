"""Naver supplies candidate links only. No Naver article is created here."""

def link_candidates(db):
    # Require one unambiguous article for the same outlet and normalized headline.
    with db.transaction():
        result = db.execute("""
            WITH options AS (
              SELECT c.external_id,c.market,c.symbol,min(q.article_id) AS article_id
              FROM news.naver_candidates c
              JOIN news.publisher_queue q ON q.publisher=c.publisher
                AND q.title_key=c.title_key
                AND q.published_at BETWEEN c.published_at-interval '1 hour'
                                       AND c.published_at+interval '1 hour'
              WHERE length(c.title_key)>=8
              GROUP BY c.external_id,c.market,c.symbol
              HAVING count(*)=1 AND min(q.article_id) IS NOT NULL
            )
            INSERT INTO news.news_article_stocks(article_id,market,symbol,mapping_source)
            SELECT article_id,market,symbol,'NAVER' FROM options
            ON CONFLICT DO NOTHING""")
    print("linked candidates", result.rowcount, flush=True)

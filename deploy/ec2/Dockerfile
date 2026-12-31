FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=Asia/Seoul PYTHONPATH=/srv/jay
WORKDIR /srv/jay
COPY requirements*.txt ./
RUN set -eu; set -- -r requirements.txt -r requirements-publisher.txt; \
    if [ -f requirements-s3.txt ]; then set -- "$@" -r requirements-s3.txt; fi; \
    pip install --no-cache-dir "$@" tzdata && pip check \
    && useradd --uid 17001 --create-home jay && install -d -o jay -g jay -m 700 data
COPY --chown=jay:jay news/ news/
COPY --chown=jay:jay macro/ macro/
COPY --chown=jay:jay disclosure/ disclosure/
COPY --chown=jay:jay pipeline/ pipeline/
COPY --chown=jay:jay crawler.py continue_history.py history.py categories.py monitor.py monitor.html schema.sql history.sql ./
COPY --chown=jay:jay deploy/ec2/run.py deploy/ec2/smoke.py deploy/ec2/
USER jay
RUN python -c "import crawler, continue_history, disclosure.daily, disclosure.intraday, macro.incremental, monitor, pipeline.archive, pipeline.publisher, pipeline.backfill"
ENTRYPOINT ["python", "-m", "deploy.ec2.run"]
CMD ["check"]

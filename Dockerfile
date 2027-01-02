FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
# Without an init process, a stop signal that arrives while Python is still starting is ignored.
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY worker worker
RUN useradd --system --uid 10001 app
USER 10001
# exec form, so the stop signal reaches Python and the current job can finish
ENTRYPOINT ["tini", "--"]
CMD ["python", "-m", "worker.main"]

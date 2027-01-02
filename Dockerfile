FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY worker worker
RUN useradd --system --uid 10001 app
USER 10001
# exec form, so the stop signal reaches Python and the current job can finish
CMD ["python", "-m", "worker.main"]

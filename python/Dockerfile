FROM python:3.13-slim-bookworm
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    POLARS_MAX_THREADS=1 \
    MPLCONFIGDIR=/tmp/matplotlib
WORKDIR /app
COPY python/requirements.txt ./python/requirements.txt
RUN pip install --no-cache-dir -r python/requirements.txt && pip check
COPY python ./python
CMD ["sh", "-c", "python -m python.analyzer && python -m python.benchmark && exec python -m python.charts"]

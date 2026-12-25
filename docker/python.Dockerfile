FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY docker/requirements-python.txt .
RUN pip install --no-cache-dir -r requirements-python.txt
COPY .streamlit ./.streamlit
COPY pharmatrack ./pharmatrack
COPY benchmarks ./benchmarks
RUN useradd --create-home app && mkdir /data && chown app /data
USER app

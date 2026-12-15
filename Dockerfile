FROM python:3.11.14-slim-bookworm@sha256:65a93d69fa75478d554f4ad27c85c1e69fa184956261b4301ebaf6dbb0a3543d
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OPENBLAS_NUM_THREADS=1
COPY requirements.txt .
RUN python -m pip install --timeout 180 --retries 5 --no-cache-dir --only-binary=:all: -r requirements.txt && python -m pip check
COPY configs/dev.toml configs/
COPY configs/week.toml configs/morocco.toml configs/
COPY src/ src/
COPY tests/ tests/
CMD ["python", "-m", "unittest", "discover", "-s", "tests", "-v"]

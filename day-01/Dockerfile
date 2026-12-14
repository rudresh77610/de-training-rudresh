# Container for the Day 1 file ETL. Build (from this folder):
#   docker build -t retailco-etl:latest .
# Run one day (data and output are folders from your computer):
#   docker run --rm -v "$PWD/data:/app/data" -v "$PWD/output:/app/output" retailco-etl:latest --date 2026-12-08
FROM python:3.12-slim

WORKDIR /app

# packages first, so Docker reuses this layer when only the code changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# the code (the .dockerignore keeps data and output out of the image)
COPY . .

# "docker run ... --date 2026-12-08" becomes "python -m pipeline --date 2026-12-08"
ENTRYPOINT ["python", "-m", "pipeline"]

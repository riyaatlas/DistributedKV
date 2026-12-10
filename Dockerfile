FROM python:3.13-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY pyproject.toml README.md ./
COPY kvstore/ ./kvstore/
RUN pip install --no-cache-dir .

ENTRYPOINT ["python", "-m", "kvstore"]
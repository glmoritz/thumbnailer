FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN printf 'Package: python3.1[3-9]*\nPin: release *\nPin-Priority: -1\n' \
        > /etc/apt/preferences.d/block-newer-python \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        imagemagick \
        exiftool \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -g 1000 appuser \
    && useradd -u 1000 -g 1000 -m -s /bin/bash appuser

WORKDIR /app

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=1000:1000 app /app/app

ENV PYTHONPATH=/app

USER 1000:1000

CMD ["python", "-m", "app.producer"]

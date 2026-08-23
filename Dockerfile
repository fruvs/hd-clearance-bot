# Python 3.12 is the supported runtime, and the pin is deliberate:
#   - uvloop 0.21 does not import on 3.14 (asyncio.events.BaseDefaultEventLoopPolicy)
#   - undetected-chromedriver 3.5.5 needs distutils, gone from the stdlib in 3.12+,
#     which is why setuptools is an explicit runtime dependency
#   - nodriver >=0.48 raises SyntaxError on 3.13+
FROM python:3.12-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# curl is used directly by the scanner (subprocess), not just for healthchecks.
# Chromium backs the browser fallback path used when the direct API is blocked.
# xvfb is not optional here: nodriver runs Chrome headed on purpose, because
# headless Chrome announces itself in the User-Agent and Akamai reads the
# headless signal. A container has no display, so we supply a virtual one.
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
        ca-certificates \
        chromium \
        chromium-driver \
        xvfb \
        tini \
    && rm -rf /var/lib/apt/lists/*

ENV CHROME_BIN=/usr/bin/chromium \
    CHROMEDRIVER_PATH=/usr/bin/chromedriver

WORKDIR /app

# Dependencies first so image layers cache across code changes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Run unprivileged. The writable paths are created and chowned explicitly so the
# container does not need a writable /app.
RUN useradd --create-home --shell /usr/sbin/nologin appuser \
    && mkdir -p /app/logs /app/output_files /app/uploads /app/.runtime_tmp \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 5000

# The app exposes a real readiness endpoint; use it rather than a port probe.
HEALTHCHECK --interval=30s --timeout=10s --start-period=90s --retries=3 \
    CMD curl -fsS http://127.0.0.1:${PORT:-5000}/ready || exit 1

# tini reaps the browser subprocesses; the entrypoint script brings up the
# virtual display before handing over, so every command run in this image --
# the app, or a one-off scan -- gets a browser that can actually start.
ENTRYPOINT ["/usr/bin/tini", "--", "/app/docker-entrypoint.sh"]
CMD ["python", "main.py"]

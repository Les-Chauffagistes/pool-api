# Squelette commun aux services Python (variante sans Prisma) : seuls le port et la liste
# des fichiers copiés changent d'un service à l'autre.
ARG PYTHON_VERSION=3.13

FROM python:${PYTHON_VERSION}-slim AS builder

WORKDIR /app

# Dépendances dans un venv : le runtime ne copie que lui, sans chemin dépendant de la version de Python
ENV VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH
# --without-pip : pip reste celui de l'image de base, le venv runtime n'embarque que les dépendances
RUN python -m venv --without-pip /opt/venv

# --only-binary :all: interdit toute compilation depuis un sdist : aucune toolchain (gcc, libpq-dev) n'est nécessaire.
# chauff-cmn vient de l'index privé, fourni via le build secret "pipindex" (jamais écrit dans une couche).
COPY requirements.txt .
RUN --mount=type=secret,id=pipindex \
    PIP_EXTRA_INDEX_URL="$(cat /run/secrets/pipindex 2>/dev/null || true)" \
    pip --python /opt/venv/bin/python install --no-cache-dir --require-hashes --only-binary :all: --trusted-host 172.16.0.1 -r requirements.txt


FROM python:${PYTHON_VERSION}-slim AS runtime

# PYTHONUNBUFFERED : sinon les logs restent coincés sous Swarm (pas de TTY).
# PYTHONPATH : le code est en layout src/ (pool_api/ et settings.py) et n'est pas installé comme package.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/app/src \
    SERVER_PORT=8000

# curl : healthcheck
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && addgroup --system app \
    && adduser --system --ingroup app --home /home/app app \
    && install -d -o app -g app /app

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv

COPY --chown=app:app --chmod=755 docker-entrypoint.sh ./
# config.json est lu en chemin relatif (cwd) par PingMonitor
COPY --chown=app:app config.json ./
COPY --chown=app:app src ./src

USER app

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fs "http://localhost:${SERVER_PORT}/health" || exit 1

# L'entrypoint lit les secrets puis exec la CMD : uvicorn reste PID 1 et reçoit SIGTERM.
# Pas d'access log uvicorn : RequestLoggingMiddleware logge déjà chaque requête.
ENTRYPOINT ["./docker-entrypoint.sh"]
CMD ["sh", "-c", "exec uvicorn pool_api.main:app --no-access-log --host 0.0.0.0 --port \"$SERVER_PORT\""]

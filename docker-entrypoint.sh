#!/bin/sh
# Entrypoint commun aux services Python : lit les secrets Swarm (/run/secrets), construit
# les variables d'environnement dérivées, puis remplace le shell par la commande (CMD)
# pour que l'application soit PID 1 et reçoive le SIGTERM de `docker stop`.
set -eu

DB_PASSWORD=$(cat /run/secrets/db_password)
export DATABASE_URL="postgresql://${DB_USER}:${DB_PASSWORD}@${DB_HOST}:5432/${DB_NAME}"
API_KEY=$(cat /run/secrets/pool_api_password)
export API_KEY

HISTORY_DB_PASSWORD=$(cat /run/secrets/history_db_password)
export HISTORY_DATABASE_URL="postgresql://${HISTORY_DB_USER}:${HISTORY_DB_PASSWORD}@${HISTORY_DB_HOST}:5432/${HISTORY_DB_NAME}"

exec "$@"

#!/bin/sh
set -eu

if [ "$#" -ne 2 ]; then
    printf '%s\n' 'Использование: sh /scripts/restore.sh /backups/файл.dump новая_база' >&2
    exit 2
fi
archive=$1
target=$2
# Проверяем имя целевой базы и исключаем стандартные базы из списка назначения.
case "$target" in
    ""|*[!a-z0-9_]*|[0-9]*|telemetry|postgres|template0|template1)
        printf '%s\n' 'Укажите новое имя базы в нижнем регистре' >&2
        exit 2 ;;
esac
if [ "${#target}" -gt 63 ]; then
    printf '%s\n' 'Имя базы должно содержать не более 63 символов' >&2
    exit 2
fi
# Для SQL-архива используем psql, для дампа PostgreSQL используем pg_restore.
case "$archive" in
    *.sql.gz)
        plain=$(mktemp)
        trap 'rm -f -- "$plain"' EXIT
        gzip -dc -- "$archive" >"$plain"
        ;;
    *)
        pg_restore --list "$archive" >/dev/null
        ;;
esac
restore() {
    if [ -n "${plain:-}" ]; then
        psql -X -v ON_ERROR_STOP=1 -d "$target" -f "$plain"
    else
        pg_restore --exit-on-error --no-owner --no-acl -d "$target" "$archive"
    fi
}
# Восстанавливаем архив в отдельную базу, чтобы сохранить рабочие данные.
createdb -- "$target"
psql -X -v ON_ERROR_STOP=1 -d "$target" -c 'CREATE EXTENSION IF NOT EXISTS timescaledb' -c 'SELECT timescaledb_pre_restore()'
# Обработчики TimescaleDB переключают новую базу в режим восстановления и обратно.
if ! restore; then
    psql -X -v ON_ERROR_STOP=1 -d "$target" -c 'SELECT timescaledb_post_restore()'
    printf '%s\n' 'Восстановление прервано. Проверьте неполную копию перед повтором.' >&2
    exit 1
fi
psql -X -v ON_ERROR_STOP=1 -d "$target" -c 'SELECT timescaledb_post_restore()'
printf 'Восстановлена отдельная база: %s\n' "$target"

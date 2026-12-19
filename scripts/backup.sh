#!/bin/sh
set -eu

backup() (
    mkdir -p /backups
    stamp=$(date -u +%Y%m%dT%H%M%SZ)
    target="/backups/telemetry_$(printf '%s' "$PGDATABASE")_$stamp.dump"
    # Временный файл убирается при сбое, чтобы не оставить под именем архива неполный дамп.
    tmp=$(mktemp /backups/.telemetry.XXXXXX)
    trap 'rm -f -- "$tmp"' EXIT
    # Публикуем архив после успешного копирования и проверки его оглавления.
    timeout 1800 pg_dump -Fc -f "$tmp" && pg_restore --list "$tmp" >/dev/null || exit 1
    mv -- "$tmp" "$target"
    find /backups -maxdepth 1 -type f -name 'telemetry_*.dump' -mtime +7 -exec rm -- {} +
    printf 'Резервная копия: %s\n' "$target"
)

# Флаг --schedule запускает цикл копирования, а запуск без флага делает один архив.
if [ "${1:-}" = --schedule ]; then
    while :; do
        if backup; then
            sleep 82800  # Следующий запуск через 23 часа.
        else
            printf '%s\n' 'Копирование не удалось. Повтор через минуту.' >&2
            sleep 60
        fi
    done
else
    backup
fi

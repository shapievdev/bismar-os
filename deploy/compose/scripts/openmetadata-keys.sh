#!/bin/sh
# Генерирует RSA-пару для подписи JWT ботов OpenMetadata.
#
# Зачем своя пара, а не та, что лежит в образе: ключи в образе взяты
# из публичного репозитория проекта и известны всем. Токен бота,
# подписанный ими, может выписать кто угодно, кто скачал тот же образ.
# Локально это не атака, но генерация занимает секунду, а «ключ
# по умолчанию» — именно та деталь, которая переезжает в прод.
#
# Формат DER (PKCS#8 для приватного, SubjectPublicKeyInfo для
# публичного) — OpenMetadata читает только его, PEM она не понимает.
set -eu

KEYS_DIR=/keys

if [ -f "${KEYS_DIR}/private_key.der" ] && [ -f "${KEYS_DIR}/public_key.der" ]; then
    echo "openmetadata-keys: ключи уже есть, оставляю как есть"
    # Перегенерация инвалидировала бы уже выданные токены ботов,
    # которые лежат в базе метаданных.
    exit 0
fi

echo "openmetadata-keys: генерирую RSA-2048"
openssl genrsa -out "${KEYS_DIR}/private_key.pem" 2048

openssl pkcs8 -topk8 -inform PEM -outform DER \
    -in "${KEYS_DIR}/private_key.pem" \
    -out "${KEYS_DIR}/private_key.der" -nocrypt

openssl rsa -in "${KEYS_DIR}/private_key.pem" -pubout -outform DER \
    -out "${KEYS_DIR}/public_key.der"

# PEM больше не нужен: оставлять приватный ключ в двух форматах —
# это удвоить число мест, откуда он может утечь.
rm -f "${KEYS_DIR}/private_key.pem"

chmod 600 "${KEYS_DIR}/private_key.der"
chmod 644 "${KEYS_DIR}/public_key.der"

echo "openmetadata-keys: готово"
ls -l "${KEYS_DIR}"

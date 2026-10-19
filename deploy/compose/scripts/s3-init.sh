#!/bin/sh
# Создаёт бакеты в SeaweedFS. Идемпотентно: существующий бакет не ошибка.
set -eu

: "${S3_BUCKETS:?S3_BUCKETS is required}"

echo "s3-init: ждём filer"
i=0
while [ "$i" -lt 60 ]; do
    if echo "fs.ls /" | weed shell -master=seaweedfs:9333 >/dev/null 2>&1; then
        break
    fi
    i=$((i + 1))
    sleep 2
done

for bucket in $S3_BUCKETS; do
    echo "s3-init: создаю бакет ${bucket}"
    echo "s3.bucket.create -name ${bucket}" \
        | weed shell -master=seaweedfs:9333 2>&1 \
        | grep -v 'already exists' || true
done

echo "s3-init: список бакетов"
echo "s3.bucket.list" | weed shell -master=seaweedfs:9333 || true
echo "s3-init: готово"

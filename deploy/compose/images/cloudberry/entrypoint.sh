#!/usr/bin/env bash
# Инициализация и запуск single-node кластера Cloudberry.
#
# Инициализация выполняется один раз: наличие MASTER_DATA_DIRECTORY
# означает, что кластер уже создан, и повторный gpinitsystem его сломает.
set -euo pipefail

: "${CLOUDBERRY_USER:=gpadmin}"
: "${CLOUDBERRY_DB:=bismar_dwh}"
: "${CLOUDBERRY_PASSWORD:?нужен CLOUDBERRY_PASSWORD}"

export GPHOME=/usr/local/cloudberry
export MASTER_DATA_DIRECTORY=/data/master/gpseg-1
export PATH="$GPHOME/bin:$PATH"
export LD_LIBRARY_PATH="$GPHOME/lib"

# SSH нужен утилитам gpinitsystem и gpstart даже для localhost.
/usr/sbin/sshd

if [[ ! -d "$MASTER_DATA_DIRECTORY" ]]; then
    echo "cloudberry: инициализирую кластер (это занимает несколько минут)"

    su - gpadmin -c '
      set -eu
      export GPHOME=/usr/local/cloudberry
      export PATH="$GPHOME/bin:$PATH"
      export LD_LIBRARY_PATH="$GPHOME/lib"

      # Ключ без пароля для ssh на localhost: иначе gpinitsystem
      # зависнет на запросе пароля.
      if [ ! -f ~/.ssh/id_rsa ]; then
        ssh-keygen -t rsa -N "" -f ~/.ssh/id_rsa
        cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
        chmod 600 ~/.ssh/authorized_keys
      fi
      echo "cloudberry" > ~/hostfile
      ssh-keyscan -H cloudberry localhost >> ~/.ssh/known_hosts 2>/dev/null || true

      gpinitsystem -a -c ~/gpinitsystem_config -h ~/hostfile
    '

    echo "cloudberry: создаю БД ${CLOUDBERRY_DB} и пользователя"
    su - gpadmin -c "
      set -eu
      export GPHOME=/usr/local/cloudberry
      export MASTER_DATA_DIRECTORY=/data/master/gpseg-1
      export PATH=\"\$GPHOME/bin:\$PATH\"
      export LD_LIBRARY_PATH=\"\$GPHOME/lib\"

      createdb '${CLOUDBERRY_DB}'
      psql -d '${CLOUDBERRY_DB}' -c \"ALTER USER gpadmin PASSWORD '${CLOUDBERRY_PASSWORD}'\"

      # Доступ из докер-сети: по умолчанию pg_hba разрешает только локальные
      # подключения, и Spark с хоста не подключится.
      echo 'host all all 0.0.0.0/0 md5' >> /data/master/gpseg-1/pg_hba.conf
      echo \"listen_addresses='*'\" >> /data/master/gpseg-1/postgresql.conf
      gpstop -u
    "
else
    echo "cloudberry: кластер уже инициализирован, запускаю"
    su - gpadmin -c '
      export GPHOME=/usr/local/cloudberry
      export MASTER_DATA_DIRECTORY=/data/master/gpseg-1
      export PATH="$GPHOME/bin:$PATH"
      export LD_LIBRARY_PATH="$GPHOME/lib"
      gpstart -a
    '
fi

echo "cloudberry: готов, слушает 5432"

# Держим контейнер живым и корректно останавливаем кластер по сигналу:
# гибкая остановка Greenplum обязательна, иначе при следующем старте
# потребуется recovery сегментов.
trap 'echo "cloudberry: останавливаю кластер"; su - gpadmin -c "
  export GPHOME=/usr/local/cloudberry
  export MASTER_DATA_DIRECTORY=/data/master/gpseg-1
  export PATH=\"\$GPHOME/bin:\$PATH\"
  gpstop -a -M fast"; exit 0' SIGTERM SIGINT

sleep infinity &
wait

#!/bin/bash
# Одноразовый стенд для живой проверки архиватора: Mattermost 11.10.1 + PostgreSQL в Docker;
# демон и бот — процессами из копии этой папки (их запускает tests/live_run.py), Толк и шлюз
# ASR/LLM — поддельные (поднимает тоже live_run.py). Рабочие .env и база не используются,
# настоящий Толк и шлюз не вызываются.
#   tests/live_stand.sh up    — поднять сервер, пользователей и двух ботов, собрать копию кода
#   tests/live_stand.sh down  — удалить всё, что создал up
# BOT_SRC — откуда взять код (по умолчанию эта папка); прежняя версия:
#   git archive HEAD | tar -x -C <папка>; BOT_SRC=<папка> tests/live_stand.sh up
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SRC=${BOT_SRC:-$ROOT}
DIR=${LIVE_DIR:-${TMPDIR:-/tmp}/archiver_live}
MM=archiver-live-mm PG=archiver-live-pg NET=archiver-live
IMAGE=${MM_IMAGE:-mattermost/mattermost-team-edition:11.10.1}
MM_PORT=8072 TALK_PORT=18072 GW_PORT=18073 BOT_PORT=18074

down() {
  docker rm -f -v $MM $PG >/dev/null 2>&1 || true
  docker network rm $NET >/dev/null 2>&1 || true
  rm -rf "$DIR"
}

up() {
  down
  mkdir -p "$DIR/app"
  PASSWORD="Aa1!$(openssl rand -hex 12)"
  docker network create $NET >/dev/null
  docker run -d --name $PG --network $NET -e POSTGRES_USER=mm -e POSTGRES_PASSWORD=mm -e POSTGRES_DB=mm \
    postgres:16-alpine >/dev/null
  docker run -d --platform linux/amd64 --name $MM --network $NET -p 127.0.0.1:$MM_PORT:8065 \
    -e MM_SQLSETTINGS_DRIVERNAME=postgres \
    -e "MM_SQLSETTINGS_DATASOURCE=postgres://mm:mm@$PG:5432/mm?sslmode=disable" \
    -e MM_SERVICESETTINGS_SITEURL=http://localhost:$MM_PORT -e MM_SERVICESETTINGS_ENABLELOCALMODE=true \
    -e MM_SERVICESETTINGS_ENABLEBOTACCOUNTCREATION=true -e MM_SERVICESETTINGS_ENABLEUSERACCESSTOKENS=true \
    -e MM_SERVICESETTINGS_ALLOWEDUNTRUSTEDINTERNALCONNECTIONS=host.docker.internal \
    -e MM_RATELIMITSETTINGS_ENABLE=false $IMAGE >/dev/null
  for _ in $(seq 90); do curl -sf http://localhost:$MM_PORT/api/v4/system/ping >/dev/null && break; sleep 2; done
  ctl() { docker exec $MM mmctl --local "$@"; }
  ctl team create --name test --display-name Test >/dev/null
  ctl user create --email tester@test.io --username tester --firstname Тест --password "$PASSWORD" >/dev/null
  ctl user create --email stranger@test.io --username stranger --password "$PASSWORD" >/dev/null
  ctl user create --email boss@test.io --username boss --password "$PASSWORD" >/dev/null
  # тёзка участника из другого домена: ник тот же, почта другая
  ctl user create --email petrov@other.io --username petrov --password "$PASSWORD" >/dev/null
  ctl user create --email root@test.io --username root --password "$PASSWORD" --system-admin >/dev/null
  ctl team users add test tester stranger boss petrov root >/dev/null
  TOKENS=$(PASSWORD="$PASSWORD" API="http://localhost:$MM_PORT/api/v4" python3 - <<'PY'
import json, os, urllib.request as r
api, head = os.environ["API"], {"Content-Type": "application/json"}
def call(path, body):
    resp = r.urlopen(r.Request(api + path, json.dumps(body).encode(), head))
    return resp.headers, json.loads(resp.read())
h, _ = call("/users/login", {"login_id": "root", "password": os.environ["PASSWORD"]})
head["Authorization"] = "Bearer " + h["Token"]
out = []
for name, title in (("archiver", "Архиватор"), ("archiveradmin", "Архиватор: админ")):
    bot = call("/bots", {"username": name, "display_name": title})[1]["user_id"]
    out.append(call(f"/users/{bot}/tokens", {"description": "live"})[1]["token"])
print(" ".join(out))
PY
)
  BOT_TOKEN=${TOKENS% *} ADMIN_TOKEN=${TOKENS#* }
  ctl team users add test archiver archiveradmin >/dev/null
  tar -C "$SRC" --exclude .git --exclude .venv --exclude .env --exclude data --exclude Transcripts \
    --exclude logs --exclude materials --exclude archive --exclude '*.db' --exclude __pycache__ \
    -cf - . | tar -C "$DIR/app" -xf -
  umask 077
  cat > "$DIR/app/.env" <<ENV
TALK_BASE_URL=http://127.0.0.1:$TALK_PORT
TALK_API_TOKEN=talk-token
TALK_VERIFY_SSL=0
MAGNITGPT_API_KEY=asr-key
MAGNITGPT_BASE_URL=http://127.0.0.1:$GW_PORT/v1
MAGNITGPT_MODEL=asr
MAGNITGPT_LLM_API_KEY=llm-key
MAGNITGPT_LLM_MODEL=llm
MAGNITGPT_LLM_BASE_URL=http://127.0.0.1:$GW_PORT/v1
ASR_LLM_RPM=100000
TIME_START_ASR=00:00
TIME_END_ASR=00:00
TIME_START_LLM=00:00
TIME_END_LLM=00:00
RECORD_WORKERS=2
DISK_MAX_USED_PCT=0
RAM_ALERT_PCT=0
DELETE_VIDEO_AGE_DAYS=365
MIN_DURATION=60
REAL_DELETE=1
DELETE_AFTER_NOTIFICATION=3600
SEND_TO_TAG=1
SEND_TO_MAIL=0
DB_PATH=$DIR/app/data/recordings.db
URL=localhost
SCHEME=http
PORT=$MM_PORT
MM_VERIFY_SSL=0
BOT_TOKEN=$BOT_TOKEN
ADMIN_BOT_TOKEN=$ADMIN_TOKEN
BOT_PUBLIC_URL=http://host.docker.internal:$BOT_PORT
BUTTON_PORT=$BOT_PORT
BUTTON_SECRET=$(openssl rand -hex 24)
ADMIN_USERNAME=boss
TALK_DELETE_INTERVAL_SEC=1
TAG_SEND_INTERVAL_MS=300
PROGRESS_UPDATE_SEC=10
ENV
  printf '{"url": "http://localhost:%s", "password": "%s", "talk_port": %s, "gw_port": %s, "bot_port": %s}' \
    $MM_PORT "$PASSWORD" $TALK_PORT $GW_PORT $BOT_PORT > "$DIR/live.json"
  echo "Стенд готов: $DIR. Дальше: LIVE_DIR=$DIR .venv/bin/python tests/live_run.py"
}
"${1:?up или down}"

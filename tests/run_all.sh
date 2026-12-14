#!/bin/bash
# Все тесты архиватора на КОПИИ кода во временной папке: без .env, базы, Transcripts и логов
# рабочей папки (код пишет Transcripts/ и logs/ рядом с собой). PYTHON — чем запускать
# (по умолчанию .venv проекта). SRC — откуда брать код (по умолчанию эта папка).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SRC=${SRC:-$ROOT}
PYTHON=${PYTHON:-$ROOT/.venv/bin/python}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/archiver_tests.XXXXXX")
trap 'rm -rf "$WORK"' EXIT
tar -C "$SRC" --exclude .git --exclude .venv --exclude .env --exclude data --exclude Transcripts \
  --exclude logs --exclude materials --exclude archive --exclude '*.db' --exclude __pycache__ \
  -cf - . | tar -C "$WORK" -xf -
cp -R "$ROOT/tests" "$WORK/" 2>/dev/null || true
cd "$WORK/tests"
# без аргументов — все наборы: ревью и подготовка к проду
[ $# -gt 0 ] || set -- test_review test_prod
"$PYTHON" -m unittest "$@" 2>&1

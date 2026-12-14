#!/usr/bin/env python3
"""
talk_probe.py — тестовый зонд к API записей Контур.Толка.

Задача зонда: НЕ трогая данные (только GET-запросы, кроме явной команды delete),
на реальном пространстве понять, как устроены записи конференций. В частности —
как выглядит запись встречи с несколькими участниками и периодической
демонстрацией экрана: это ОДНА запись (единый склеенный видеофайл) или НЕСКОЛЬКО
записей на одну конференцию.

Документация: https://developer.kontur.ru/doc/talk.public.api
Авторизация: заголовок X-Auth-Token со значением API-ключа пространства.

Конфигурация через окружение (.env):
    TALK_BASE_URL   базовый URL пространства Толка, напр. https://<space>.kontur.ru
    TALK_API_TOKEN  API-ключ (X-Auth-Token)
    TALK_VERIFY_SSL 1/0 — проверять ли TLS-сертификат (по умолчанию 0 для корп-хоста)

Примеры:
    python talk_probe.py list --older-than 30 --top 50
    python talk_probe.py list --query "Планёрка"          # найти все записи одной встречи
    python talk_probe.py get <recordingKey>               # полный дамп + участники + транскрипт/саммари
    python talk_probe.py qualities <recordingKey>         # какие качества реально скачиваются
    python talk_probe.py download <recordingKey> 900p     # скачать файл на диск
    python talk_probe.py raw /api/Domain/recordings/v2    # произвольный GET для разведки
"""

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import requests

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

BASE_URL = (os.getenv("TALK_BASE_URL") or "").rstrip("/")
API_TOKEN = os.getenv("TALK_API_TOKEN") or ""
VERIFY_SSL = os.getenv("TALK_VERIFY_SSL", "0") not in ("0", "false", "False", "")

# Набор имён качества, которые пробуем при скачивании (в API нет метода listing'а
# качеств через API-ключ, поэтому перебираем типичные значения).
QUALITY_CANDIDATES = ["1080p", "900p", "720p", "480p", "360p", "240p"]


def _require_config():
    missing = []
    if not BASE_URL:
        missing.append("TALK_BASE_URL")
    if not API_TOKEN:
        missing.append("TALK_API_TOKEN")
    if missing:
        sys.exit(f"[!] Не заданы переменные окружения: {', '.join(missing)}")


def _session():
    s = requests.Session()
    s.headers.update({"X-Auth-Token": API_TOKEN, "Accept": "application/json"})
    s.verify = VERIFY_SSL
    if not VERIFY_SSL:
        # корп-хост часто с самоподписанным сертификатом — глушим предупреждение
        requests.packages.urllib3.disable_warnings()  # type: ignore[attr-defined]
    return s


def _get(s, path, params=None, stream=False):
    url = path if path.startswith("http") else f"{BASE_URL}{path}"
    r = s.get(url, params=params, stream=stream, timeout=60)
    return r


def _print_json(obj):
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def _try_json(r):
    try:
        return r.json()
    except Exception:
        return r.text[:2000]


# ---------------------------------------------------------------------------
# Команды
# ---------------------------------------------------------------------------

def cmd_list(s, args):
    params = {
        "top": args.top,
        "orderMode": args.order,
        "maxParticipantCount": 10,
    }
    if args.older_than is not None:
        cutoff = datetime.now(timezone.utc) - timedelta(days=args.older_than)
        params["startTo"] = cutoff.isoformat()
        print(f"[i] Фильтр: записи старше {args.older_than} дн. (startTo={params['startTo']})")
    if args.query:
        params["query"] = args.query
    if args.page_token:
        params["pageTokenString"] = args.page_token

    r = _get(s, "/api/Domain/recordings/v2", params=params)
    print(f"[i] GET /api/Domain/recordings/v2 -> HTTP {r.status_code}")
    if r.status_code != 200:
        _print_json(_try_json(r))
        return
    page = r.json()
    items = (page.get("entities") or page.get("items")
             or page.get("recordings") or page.get("data") or [])
    print(f"[i] Получено записей: {len(items)}; ключи страницы: {list(page.keys())}")
    print("-" * 100)
    print(f"{'createdDate':<26} {'size(MB)':>9} {'dur(s)':>7} {'ppl':>4} {'imm':>4}  room / title / key")
    print("-" * 100)
    for it in items:
        size_mb = (it.get("size") or 0) / (1024 * 1024)
        print(
            f"{str(it.get('createdDate','')):<26} "
            f"{size_mb:>9.1f} "
            f"{str(it.get('duration','')):>7} "
            f"{str(it.get('participantsCount','')):>4} "
            f"{str(it.get('immutable','')):>4}  "
            f"{it.get('roomName','')!r} / {it.get('title','')!r} / {it.get('key') or it.get('id')}"
        )
    if items:
        print("-" * 100)
        print("[i] Полный JSON первого элемента (все поля, которые отдаёт список):")
        _print_json(items[0])
    if page.get("nextPageToken"):
        print(f"[i] Есть следующая страница. Повтори с --page-token {page['nextPageToken']!r}")


def cmd_get(s, args):
    key = args.key
    r = _get(s, f"/api/Domain/recordings/{key}", params={"maxParticipantCount": 10})
    print(f"[i] GET /api/Domain/recordings/{key} -> HTTP {r.status_code}")
    _print_json(_try_json(r))

    rp = _get(s, f"/api/Domain/recordings/{key}/participants")
    print(f"\n[i] GET .../participants -> HTTP {rp.status_code}")
    if rp.status_code == 200:
        parts = rp.json()
        print(f"    участников: {len(parts) if isinstance(parts, list) else '?'}")
        _print_json(parts)

    # Транскрипт/саммари платформы — нам они не нужны для расшифровки (используем
    # свою нейросеть), но их наличие/статус — важный сигнал о структуре записи.
    for label, path in (
        ("transcript", f"/api/recordings/{key}/transcript"),
        ("summary v2", f"/api/recordings/v2/{key}/summary"),
    ):
        rt = _get(s, path)
        print(f"\n[i] GET {path} -> HTTP {rt.status_code} ({label})")
        body = _try_json(rt)
        if isinstance(body, dict):
            # печатаем «скелет»: статус + число дорожек, без гигантского текста
            skeleton = {k: (f"<{len(v)} items>" if isinstance(v, list) else v)
                        for k, v in body.items()}
            _print_json(skeleton)
            tracks = body.get("tracks")
            if isinstance(tracks, list):
                speakers = {(t.get("speaker") or {}).get("id") for t in tracks}
                print(f"    дорожек: {len(tracks)}, уникальных спикеров: {len(speakers)}")
        else:
            print(f"    (не JSON): {str(body)[:300]}")


def cmd_qualities(s, args):
    """Пробуем скачать «голову» файла в разных качествах — чтобы увидеть, какие
    реально существуют и являются ли они одним видео в разных разрешениях."""
    key = args.key
    print(f"[i] Проверяю доступные качества для записи {key}:")
    for q in QUALITY_CANDIDATES:
        r = _get(s, f"/api/Recordings/{key}/file/{q}", params={"qualityName": q}, stream=True)
        ct = r.headers.get("Content-Type", "")
        cl = r.headers.get("Content-Length", "")
        size_mb = (int(cl) / (1024 * 1024)) if cl.isdigit() else None
        mark = "OK " if r.status_code == 200 else "-- "
        print(f"  {mark} {q:<7} HTTP {r.status_code:<3} type={ct:<24} "
              f"size={f'{size_mb:.1f} MB' if size_mb is not None else cl or '?'}")
        r.close()


def cmd_download(s, args):
    key, quality = args.key, args.quality
    r = _get(s, f"/api/Recordings/{key}/file/{quality}",
             params={"qualityName": quality}, stream=True)
    print(f"[i] GET .../file/{quality} -> HTTP {r.status_code} "
          f"type={r.headers.get('Content-Type')} len={r.headers.get('Content-Length')}")
    if r.status_code != 200:
        print(_try_json(r))
        return
    out = args.out or f"{key}_{quality}.mp4"
    total = 0
    with open(out, "wb") as f:
        for chunk in r.iter_content(chunk_size=1 << 20):
            f.write(chunk)
            total += len(chunk)
    print(f"[✓] Сохранено {out} ({total / (1024*1024):.1f} MB)")


def cmd_audio(s, args):
    """Скачать аудио записи. Непубличный эндпоинт отдаёт ZIP-архив:
       audio.m4a (сведённый звук) + channels/*.webm (по дорожке на спикера) + info.json."""
    import io
    import json
    import zipfile

    key = args.key
    r = _get(s, f"/api/recordings/{key}/audio", stream=True)
    print(f"[i] GET /api/recordings/{key}/audio -> HTTP {r.status_code} "
          f"type={r.headers.get('Content-Type')} len={r.headers.get('Content-Length')}")
    if r.status_code != 200:
        print(_try_json(r))
        return
    data = r.content
    out = args.out or f"{key}_audio.zip"
    with open(out, "wb") as f:
        f.write(data)
    print(f"[✓] Архив сохранён: {out} ({len(data)/1024/1024:.1f} MB)")

    try:
        z = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        print("[!] Ответ не ZIP (первые байты):", data[:40])
        return

    print("\n=== содержимое архива ===")
    for i in z.infolist():
        print(f"  {i.filename:44} {i.file_size:>10} байт")

    if "info.json" in z.namelist():
        info = json.loads(z.read("info.json"))
        print("\n=== спикеры (channels) — разделение по говорящим ===")
        for ch in info.get("channels", []):
            files = ", ".join(f"{f['path']} (с {f.get('startAt', 0)}с)"
                              for f in ch.get("files", []))
            print(f"  • {ch.get('name','?'):24} id={ch.get('id','?')}")
            print(f"    {files}")

    if args.extract:
        z.extractall(args.extract)
        print(f"\n[✓] Распаковано в {args.extract}/")


def cmd_raw(s, args):
    r = _get(s, args.path)
    print(f"[i] GET {args.path} -> HTTP {r.status_code}")
    _print_json(_try_json(r))


def main():
    p = argparse.ArgumentParser(description="Зонд к API записей Контур.Толка")
    sub = p.add_subparsers(dest="cmd")

    pl = sub.add_parser("list", help="список записей пространства")
    pl.add_argument("--older-than", type=int, default=None, help="только записи старше N дней")
    pl.add_argument("--top", type=int, default=30, help="сколько записей (макс 1000)")
    pl.add_argument("--order", default="byTimeOldFirst",
                    choices=["byTimeOldFirst", "byTimeNewFirst", "byTitle",
                             "bySizeBigFirst", "bySizeSmallFirst"])
    pl.add_argument("--query", default=None, help="фильтр по названию/комнате/автору")
    pl.add_argument("--page-token", default=None, help="токен следующей страницы (nextPageToken)")

    pg = sub.add_parser("get", help="полная информация о записи + участники + транскрипт")
    pg.add_argument("key")

    pq = sub.add_parser("qualities", help="какие качества файла реально доступны")
    pq.add_argument("key")

    pd = sub.add_parser("download", help="скачать файл записи на диск")
    pd.add_argument("key")
    pd.add_argument("quality", nargs="?", default="900p")
    pd.add_argument("--out", default=None)

    pa = sub.add_parser("audio", help="скачать аудио (ZIP: сведённый m4a + дорожки спикеров)")
    pa.add_argument("key")
    pa.add_argument("--out", default=None, help="имя ZIP-файла")
    pa.add_argument("--extract", default=None, help="распаковать в указанную папку")

    pr = sub.add_parser("raw", help="произвольный GET-запрос к API")
    pr.add_argument("path")

    args = p.parse_args()
    if not args.cmd:
        p.print_help()
        return
    _require_config()
    s = _session()

    {
        "list": cmd_list,
        "get": cmd_get,
        "qualities": cmd_qualities,
        "download": cmd_download,
        "audio": cmd_audio,
        "raw": cmd_raw,
    }[args.cmd](s, args)


if __name__ == "__main__":
    main()

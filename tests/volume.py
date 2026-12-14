"""Объёмный прогон: база на 150 тыс. записей и 50 тыс. пользователей — замеры выборок
диспетчера, пометки волны удаления, запросов рассылки. Ничего не шлёт, сеть не нужна.

Запуск из папки проекта: .venv/bin/python tests/volume.py   (база — во временной папке;
N_REC и N_USERS в окружении — другой объём)
"""
import os
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

SRC = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, SRC)
os.environ.setdefault("TALK_BASE_URL", "http://127.0.0.1:1")

import db  # noqa: E402

N_REC = int(os.environ.get("N_REC", 150_000))
N_USERS = int(os.environ.get("N_USERS", 50_000))

work = tempfile.mkdtemp()
path = os.path.join(work, "recordings.db")
conn = db.connect(path)
now = datetime.now(timezone.utc)


def t(label, fn, repeat=1):
    start = time.perf_counter()
    for _ in range(repeat):
        out = fn()
    ms = (time.perf_counter() - start) / repeat * 1000
    print(f"{label:<62} {ms:9.1f} мс" + (f"  -> {out}" if isinstance(out, (int, str)) else
                                          f"  -> {len(out)} строк" if isinstance(out, list) else ""))
    return out


# записи: старые сохранённые (бэклог), часть — ждёт ASR, часть LLM, часть свежие
rows = []
for i in range(N_REC):
    created = (now - timedelta(days=400 + i % 1000, minutes=i)).isoformat()
    kind = i % 100
    tr, sv = (0, 0) if kind < 2 else (1, 0) if kind < 4 else (1, 1)
    rows.append((f"k{i:07d}", created, "/x", f"Встреча {i}", 1800, 1, "SAVED", tr, tr, tr, sv,
                 1 if sv else 0, None, now.isoformat()))
start = time.perf_counter()
conn.executemany(
    "INSERT INTO recordings (recording_key, created_date, rec_dir, title, duration_sec, "
    "can_be_removed, status, transcribed, improved, summarized, saved_to_db, done, next_due_at, "
    "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
conn.commit()
print(f"вставка {N_REC} записей: {(time.perf_counter() - start):.1f} с")
conn.executemany("INSERT INTO users (login, email, created_at, updated_at) VALUES (?,?,?,?)",
                 [(f"user{i}", f"user{i}@corp.ru", now.isoformat(), now.isoformat())
                  for i in range(N_USERS)])
conn.commit()

t("повторный connect (миграции, индексы)", lambda: db.connect(path) and "ok")
iso_now = now.isoformat()
print("\n— до рассылки (бэклог «припаркован», done=1) —")
for ph in db.PHASES:
    t(f"due_records({ph}, limit=20)", lambda ph=ph: db.due_records(conn, iso_now, 20, ph), 5)
t("backlog_pending_count", lambda: db.backlog_pending_count(conn, (now - timedelta(days=90)).isoformat()))
t("users_count(need_tag)", lambda: db.users_count(conn, need_tag=True, need_mail=False), 5)
t("users_after(порция 500)", lambda: db.users_after(conn, 25_000, 500), 5)
t("users_retry_stats", lambda: str(db.users_retry_stats(conn, 4, need_tag=True, need_mail=False)), 5)
cid = db.campaign_create(conn, "old_records_mail", "running", total=N_USERS)
t("campaign_user_result (одна отметка)",
  lambda: db.campaign_user_result(conn, cid, "user1", user={"notified_of_old_records_tag": 1},
                                  counters={"ok": 1, "people": 1}, cursor=1) or "ok", 200)

print("\n— конец рассылки: волна удаления —")
wave = db.campaign_create(conn, "backlog_delete", "waiting")
past = (now - timedelta(minutes=1)).isoformat()
n = t("mark_backlog_for_deletion (пачки по 1000)",
      lambda: db.mark_backlog_for_deletion(conn, (now - timedelta(days=90)).isoformat(), past, wave=wave))
t("wave_stats", lambda: str(db.wave_stats(conn, wave)), 3)
t("wave_sample", lambda: db.wave_sample(conn, wave), 3)

print("\n— срок наступил, кампания ещё не запущена (все видео волны «пора», но ждут) —")
for ph in db.PHASES:
    t(f"due_records({ph}, limit=20)", lambda ph=ph: db.due_records(conn, iso_now, 20, ph), 5)
for ph in ("notify", "delete"):
    t(f"phase_count({ph})", lambda ph=ph: db.phase_count(conn, iso_now, ph), 3)

print("\n— кампания удаления идёт —")
db.campaign_update(conn, wave, state="running")
for ph in db.PHASES:
    t(f"due_records({ph}, limit=20)", lambda ph=ph: db.due_records(conn, iso_now, 20, ph), 5)
t("wave_due(limit=20)", lambda: db.wave_due(conn, iso_now, 20), 5)
t("deleted_since (суточный предел)", lambda: db.deleted_since(conn, past), 5)
conn.execute("UPDATE recordings SET deleted=1, deleted_by='auto', deleted_at=?, done=0, "
             "next_due_at=? WHERE wave=? AND rowid IN (SELECT rowid FROM recordings WHERE wave=? "
             "ORDER BY created_date LIMIT 100000)",
             (past, (now + timedelta(days=1825)).isoformat(), wave, wave))
conn.commit()
print("\n— удалено 100 тыс. из волны —")
t("wave_due(limit=20)", lambda: db.wave_due(conn, iso_now, 20), 5)
for ph in db.PHASES:
    t(f"due_records({ph}, limit=20)", lambda ph=ph: db.due_records(conn, iso_now, 20, ph), 5)
t("wave_stats", lambda: str(db.wave_stats(conn, wave)), 3)
t("deleted_since (суточный предел)", lambda: db.deleted_since(conn, past), 5)
print(f"\nразмер базы: {os.path.getsize(path) / 1e6:.0f} МБ")

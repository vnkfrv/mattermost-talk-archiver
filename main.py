#!/usr/bin/env python3
"""
main.py — АВТОНОМНЫЙ ДЕМОН архивации записей Толка.

Каждый проход:
  1. ПОДХВАТ (когда открыто ASR-окно): заводим новые записи — все вплоть до конца
     прошлого дня (от старых к новым). Подхват создаёт только СТРОКУ в БД.
  2. ОБРАБОТКА: берём из БД записи, которым ПОРА (due_records по индексу), и обрабатываем
     их ПАРАЛЛЕЛЬНО четырьмя независимыми пулами (у каждого воркера своя запись):
     RECORD_WORKERS_ASR — транскрибация (ASR-окно), RECORD_WORKERS_LLM — правка, выжимка и
     сохранение (LLM-окно), NOTIFY_WORKERS — уведомления участникам (окно рассылки),
     DELETE_WORKERS — удаление видео и очистка текстов (окно удаления). Окна рассылки и
     удаления не заданы — LLM-окно. Окно проверяется ПЕРЕД стартом записи; начатую доводим
     до конца.
  3. МАССОВЫЕ ДЕЙСТВИЯ (свои потоки, campaigns.py): единоразовая рассылка о старых записях и
     волна удаления старых видео — по кнопке суперадмина, с ограниченной скоростью.

Отдельным потоком — суточная сводка админам (ADMIN_REPORT_TIME, по умолчанию 9:00) о
записях, которые за сутки встали «до решения админа»; если таких нет — молчим.
  4. Спим до ближайшей смены фазы/открытия окна.

Раздельные окна (env): ASR (TIME_START_ASR–TIME_END_ASR) обычно шире, LLM
(TIME_START_LLM–TIME_END_LLM) уже. ASR готовит расшифровки (статус TRANSCRIBED), LLM
позже обрабатывает подготовленное. Планирование целиком в БД (done/next_due_at).

    python main.py            # демон (бесконечно)
    python main.py --once     # один проход и выход
    python main.py --record <key>   # обработать одну запись по ключу и выйти
"""

import argparse
import json
import logging
import os
import shutil
import signal
import sqlite3
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import config
import db
import instance
import logsetup
import statuses
import store
import pipeline
import campaigns
import resources
import texts
import throttle
from pipeline import Ctx
from config import load_cfg
from talk_api import TalkClient
from asr import get_asr
from llm import get_llm
from util import err as _err, parse_dt as _parse_dt

LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")

log = logging.getLogger("daemon")


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _start_of_today_utc():
    """Локальная полночь текущих суток в UTC — граница «весь прошлый день»."""
    local_midnight = (
        datetime.now().astimezone().replace(hour=0, minute=0, second=0, microsecond=0)
    )
    return local_midnight.astimezone(timezone.utc)


def _local_now():
    return datetime.now().astimezone()


def _phase_windows(cfg):
    """Окно каждой фазы (пула воркеров): asr, llm, notify (рассылка), delete (удаление видео)."""
    return {"asr": cfg.asr_window, "llm": cfg.llm_window, "notify": cfg.notify_window,
            "delete": cfg.delete_window}


def _phase_workers(cfg):
    """Сколько воркеров у каждой фазы — пулы независимы."""
    return {"asr": cfg.record_workers_asr, "llm": cfg.record_workers_llm,
            "notify": cfg.notify_workers, "delete": cfg.delete_workers}


def _windows(cfg):
    return [w for w in _phase_windows(cfg).values() if w]


def _any_open(cfg, now):
    """Открыто ли хоть одно окно — расшифровки, LLM, рассылки или удаления (или окон нет
    вовсе -> всегда активны)."""
    if not _windows(cfg):
        return True
    return any(config.in_window(now, w) for w in _windows(cfg))


def _next_boundary_secs(cfg):
    """Секунд до ближайшей границы любого окна (открытие/закрытие) — чтобы проснуться,
    когда фаза сменится. None, если окон нет."""
    now = _local_now()
    edges = []
    for w in _windows(cfg):
        for hh, mm in w:
            t = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if t <= now:
                t += timedelta(days=1)
            edges.append(t)
    return max(1.0, (min(edges) - now).total_seconds()) if edges else None


def _sleep_secs(cfg):
    """Сколько спать до следующей проверки. Темп всегда задаётся окнами (они обязательны)."""
    now = _local_now()
    if _any_open(cfg, now):
        b = _next_boundary_secs(cfg)  # спим до смены фазы, но не дольше 5 мин
        return min(b, 300.0) if b else 300.0
    # все окна закрыты — спим до ближайшего открытия
    opens = [config.next_open_local(now, w) for w in _windows(cfg)]
    opens = [o for o in opens if o]
    return max(1.0, (min(opens) - now).total_seconds()) if opens else 300.0


def _enroll(ctx, key, meta):
    """Завести запись в БД (папку не создаём — появится при записи файлов)."""
    cd = meta.get("createdDate")
    db.enroll(
        ctx.db,
        key,
        created_date=cd,
        rec_dir=store.rec_dir(ctx.cfg.out_dir, key, cd),
        title=meta.get("title"),
        duration_sec=meta.get("duration"),
        can_be_removed=bool(meta.get("canBeRemoved")),
    )


# Поля строки БД, сбрасывающие отсчёт повторов удаления короткой записи.
_SHORT_OK = {"last_error": None, "error_since": None, "fail_stage": None, "fail_count": 0,
             "next_due_at": None}


def _delete_short(ctx, key, blocked=False):
    """Удалить из Толка слишком короткую запись. Возвращает (поля её строки в БД, что
    произошло — для лога). blocked — Толк запрещает удалять это видео, а FORCE_DELETE
    выключен: не трогаем его вовсе. Сбой удаления — исключение (решает вызывающий)."""
    cfg = ctx.cfg
    if cfg.simulate_delete:                     # test — только лог
        return {"delete_simulated": 1}, "удаление ИМИТАЦИЯ (REAL_DELETE=0)"
    if blocked:
        return {"kept_forever": 1}, "Толк запрещает её удалять — остаётся в Толке"
    # тот же путь, что у удалений по графику: очередь канала Толка, проверка ответа, суточный
    # предел и стоп-кран (тогда — pipeline.DeletionsHeld, см. _short_held)
    by = pipeline.delete_in_talk(ctx, key, by="short", wait=False)   # главный поток: очередь не ждём
    what = "удалена из Толка" if by == "short" else "в Толке её уже нет"
    return {"deleted": 1, "deleted_at": _now_iso(), "deleted_by": by}, what


def _short_held(key, held):
    """Удаление короткой записи отложено стоп-краном или суточным пределом — не сбой: попытки
    не тратим, вернёмся к ней в срок (её подберёт _retry_short)."""
    retry_at = datetime.now(timezone.utc) + timedelta(seconds=held.wait)
    log.info("короткая запись %s: удаление отложено — %s", key, held)
    return {"fail_stage": "delete", "last_error": f"удаление отложено: {held}",
            "next_due_at": retry_at.isoformat()}


def _short_failed(ctx, key, ex, since, attempt):
    """Удалить короткую запись не удалось: поля строки БД с ошибкой и сроком следующей
    попытки — по той же лестнице, что у стадий пайплайна (от первой ошибки since)."""
    now = datetime.now(timezone.utc)
    retry_in = pipeline.retry_delay(ctx.cfg.retry_delays_sec, since, now)
    retry_at = now + timedelta(seconds=retry_in) if retry_in is not None else None
    log.warning("короткая запись %s: удалить из Толка не удалось (попытка %d): %s — %s",
                key, attempt, _err(ex),
                "повтор в " + retry_at.astimezone().strftime("%d.%m %H:%M") if retry_at
                else "повторы исчерпаны, видео осталось в Толке (можно удалить из админ-панели)")
    return {"last_error": _err(ex), "error_since": since.isoformat(), "fail_stage": "delete",
            "fail_count": attempt, "next_due_at": retry_at.isoformat() if retry_at else None}


def _handle_short(ctx, key, meta, dur):
    """Слишком короткая запись: не транскрибируем, УДАЛЯЕМ (prod — реально, test —
    заглушка в лог) и ставим «надгробие» в БД (done=1), чтобы не наткнуться повторно
    и чтобы водяной знак прошёл дальше. Удалить не удалось — надгробие хранит ошибку и
    срок повтора (см. _retry_short)."""
    cfg = ctx.cfg
    cd = meta.get("createdDate")
    blocked = meta.get("canBeRemoved") is False and not cfg.force_delete
    try:
        extra, what = _delete_short(ctx, key, blocked)
        log.info("короткая запись %s (%sс < %d) — %s", key, dur, cfg.min_duration, what)
    except pipeline.DeletionsHeld as held:
        extra = _short_held(key, held)
    except Exception as ex:
        extra = _short_failed(ctx, key, ex, datetime.now(timezone.utc), 1)
    db.enroll(ctx.db, key, created_date=cd, rec_dir=store.rec_dir(cfg.out_dir, key, cd),
              title=meta.get("title"), duration_sec=dur, can_be_removed=bool(meta.get("canBeRemoved")))
    db.update(ctx.db, key, **{"status": statuses.TOO_SHORT, "done": 1, "next_due_at": None, **extra})


def _retry_short(ctx):
    """Повторить удаление коротких записей, не удавшееся при подхвате (Толк моргнул или
    ограничил частоту запросов на «горе» записей). Лестница пройдена — видео остаётся в
    Толке: ошибка видна в карточке записи, удалить его можно из админ-панели."""
    for row in db.short_retries(ctx.db, _now_iso()):
        _beat()
        key = row["recording_key"]
        try:
            fields, what = _delete_short(ctx, key)
            fields.update(_SHORT_OK)
            log.info("короткая запись %s — %s (с повторной попытки)", key, what)
        except pipeline.DeletionsHeld as held:
            db.update(ctx.db, key, **_short_held(key, held))
            break                                    # остальные отложены так же
        except Exception as ex:
            since = _parse_dt(row.get("error_since")) or datetime.now(timezone.utc)
            fields = _short_failed(ctx, key, ex, since, (row.get("fail_count") or 0) + 1)
            if pipeline._http_status(ex) is None:
                # Толк не ответил вовсе (сеть, таймаут) — остальные сейчас не трогаем: не
                # ждать же таймаут на каждой; их срок никуда не делся, вернёмся на след. проходе
                db.update(ctx.db, key, **fields)
                break
        db.update(ctx.db, key, **fields)


# Подхват смотрит назад от водяного знака: запись появляется в списке Толка, когда готова, а
# дата у неё — начала встречи. Встреча 23:00–00:30 появится позже короткой 23:10–23:20, и без
# запаса водяной знак (23:10) уже ушёл бы дальше неё — она не была бы подхвачена никогда. Так
# же повторно подхватывается запись, пропущенная из-за ошибки. Известные пропускаются по БД.
DISCOVER_LOOKBACK = timedelta(days=3)


def _discover_since(watermark):
    """Начало подхвата: водяной знак минус DISCOVER_LOOKBACK — в том же виде, в каком Толк
    отдаёт даты (Z или смещение), чтобы фильтр startFrom понимался как прежде."""
    dt = _parse_dt(watermark)
    if dt is None:
        return watermark
    if dt.tzinfo is None:
        return (dt - DISCOVER_LOOKBACK).isoformat()
    back = (dt - DISCOVER_LOOKBACK).isoformat()
    return back[:-6] + "Z" if str(watermark).endswith("Z") and back.endswith("+00:00") else back


def _discover(ctx):
    """Подхватить ВСЕ записи вплоть до конца прошлого дня (от старых к новым) — одинаково
    для test и prod. Водяной знак — MAX(created_date) из БД (без state-файла), с запасом
    назад (DISCOVER_LOOKBACK). Короче MIN_DURATION -> сразу удаляем (не транскрибируем)."""
    cfg = ctx.cfg
    cutoff = _start_of_today_utc()
    since = db.max_created(ctx.db)
    since = _discover_since(since) if since else None
    discovered = shortdel = 0
    for meta in ctx.client.list(since=since, order="byTimeOldFirst"):
        _beat()
        try:
            dt = _parse_dt(meta.get("createdDate"))
            if dt is None:
                continue
            if dt >= cutoff:  # дошли до записей текущего дня — стоп
                break
            key = meta.get("key")
            if not key or db.exists(ctx.db, key):
                continue
            dur = meta.get("duration")
            if dur is not None and dur < cfg.min_duration:   # слишком короткая -> удалить
                _handle_short(ctx, key, meta, dur)
                shortdel += 1
                continue
            # В элементе списка v2 уже есть title/duration/canBeRemoved/createdDate —
            # отдельный recording_detail на КАЖДУЮ запись не нужен (критично на «горе»).
            _enroll(ctx, key, meta)
            discovered += 1
        except sqlite3.Error:
            # Сбой БД — не «битая запись»: прерываем подхват. Пропусти мы её, следующие
            # записи увели бы водяной знак (MAX(created_date)) дальше, и эта запись не была
            # бы подхвачена уже никогда. Следующий проход начнёт с неё же.
            raise
        except Exception as ex:      # один битый элемент не должен рвать весь подхват
            log.warning("подхват записи %s пропущен: %s", meta.get("key"), _err(ex))
            continue
    if shortdel:
        log.info("подхват: коротких (< %dс) удалено/помечено: %d", cfg.min_duration, shortdel)
    return discovered


# У каждого потока-воркера свой TalkClient: общий requests.Session не рассчитан на
# конкурентное использование (скачивание аудио/видео, участники, удаление).
_tls = threading.local()


def _worker_client():
    c = getattr(_tls, "client", None)
    if c is None:
        c = _tls.client = TalkClient()
    return c


def _process_one(base_ctx, key, stages):
    """Обработать одну запись в отдельном потоке (свой TalkClient; лимитер и БД — общие).
    stages — стадии фазы пула (pipeline.PHASE_STAGES), фиксированы диспетчером; начатые
    стадии доводятся до конца.
    set_record — чтобы все логи этой записи (в т.ч. из asr/llm/enrich) шли с её ключом.
    """
    logsetup.set_record(key)
    try:
        ctx = replace(base_ctx, client=_worker_client())
        return pipeline.process(ctx, key, stages)
    finally:
        logsetup.clear_record()


# Записи, обработка которых сорвалась целиком (а не на стадии): ключ -> монотонное время,
# раньше которого запись не берём. Отсрочку в БД (next_due_at) при этом тоже ставим, но
# сорваться обработка могла как раз из-за БД — память страхует от повторов по кругу.
_cooldown = {}


# --- СТОРОЖЕВОЙ ТАЙМЕР ------------------------------------------------------------
# Главный цикл отмечается (_beat) на каждом шаге и внутри всех долгих циклов. Не отмечался
# WATCHDOG_SEC — значит, завис (сетевые вызовы и БД ограничены таймаутами, так что это не
# «долгая работа»): фоновый поток сообщает суперадмину и завершает процесс, Docker поднимает
# демон заново — дальше всё продолжается с того места, что записано в БД.
WATCHDOG_SEC = 2 * 3600
_beat_at = time.monotonic()


def _beat_if_worker():
    """Отметка сторожевому таймеру из ожидания очереди канала — только воркерам диспетчера
    (главный цикл ждёт их): поток рассылки, ожидающий паузу канала, не должен скрывать
    зависший главный цикл."""
    if threading.current_thread().name.startswith("rec"):
        _beat()


def _beat():
    global _beat_at
    _beat_at = time.monotonic()


def _watchdog(ctx):
    stale = time.monotonic() - _beat_at
    if stale < WATCHDOG_SEC:
        return
    text = texts.ADMIN_WATCHDOG.format(mins=round(stale / 60))
    try:
        _notify_admins(ctx, text, only_super=True)      # синхронно: процесс сейчас завершится
    finally:
        logging.shutdown()
        os._exit(1)


# --- КОНТРОЛЬ ДИСКА И ОЗУ -------------------------------------------------------
# Скачанный для расшифровки звук лежит на диске до конца попытки; забитый диск роняет все
# попытки разом (Errno 28), и записи за сутки проходят всю лестницу повторов впустую. ОЗУ
# съедают в основном расшифровки (ffmpeg, куски звука) — при нехватке ВМ встаёт целиком.
_TMP_PREFIXES = resources.TMP_PREFIXES
_TMP_STALE_SEC = 6 * 3600          # на утренней проверке: временная папка старше — точно остаток
_DISK_RESUME_GAP = 2                # продолжаем, когда занятость диска ниже порога на столько %
_RAM_RESUME_GAP = 5                 # тревога ОЗУ снимается ниже порога на столько %
_ALERT_EVERY = 6 * 3600             # одна и та же тревога — не чаще (сек), если «мигает»
_res_lock = threading.Lock()        # состояние ниже меняют диспетчер и фоновый поток
_disk_paused = False                # новые расшифровки сейчас на паузе из-за диска
_ram_high = False                   # ОЗУ сейчас выше порога тревоги
_alert_at = {}                      # вид тревоги -> монотонное время последней отправки
STATE_META = "daemon_state"         # meta: снимок состояния для кнопки «Память» в боте


def _disk_used_pct(cfg):
    return resources.disk(cfg)[0]


def _alert_super(ctx, kind, text, every=None):
    """Тревога суперадмину — в фоне (сеть Tag не должна задерживать раздачу записей) и не
    чаще раза в every (по умолчанию _ALERT_EVERY) на вид; чаще — только в лог."""
    now = time.monotonic()
    every = _ALERT_EVERY if every is None else every
    if kind in _alert_at and now - _alert_at[kind] < every:
        log.error(text)
        return
    _alert_at[kind] = now
    threading.Thread(target=_notify_admins, kwargs=dict(ctx=ctx, text=text, only_super=True),
                     name="alert", daemon=True).start()


def _channel_event(ctx, kind, info):
    """Тревога суперадмину о канале массовых действий (throttle): «на паузе» и «снова работает»
    — каждый раз (их и так одна пара на эпизод), «замедлился» — не чаще раза в _ALERT_EVERY."""
    _alert_super(ctx, f"channel_{kind}_{info['channel']}", throttle.event_text(kind, info),
                 every=None if kind == "slow" else 0)


def _asr_allowed(ctx):
    """Можно ли начинать новые расшифровки: диск занят меньше DISK_MAX_USED_PCT. Начатые
    доводим, LLM и пост-стадии идут как обычно. Пауза снимается, когда занятость опустится
    ниже порога на _DISK_RESUME_GAP (чтобы не «мигать» на границе). О паузе — суперадмину."""
    global _disk_paused
    limit = ctx.cfg.disk_max_used_pct
    if not limit:
        return True
    pct = _disk_used_pct(ctx.cfg)
    resume = max(0, limit - _DISK_RESUME_GAP)
    with _res_lock:
        if not _disk_paused and pct >= limit:
            _disk_paused = True
            _alert_super(ctx, "disk", texts.ADMIN_DISK_FULL.format(
                pct=round(pct), limit=limit, resume=resume))
        elif _disk_paused and pct < resume:
            _disk_paused = False
            log.warning("диск занят на %d%% (ниже %d%%) — новые расшифровки возобновлены",
                        round(pct), resume)
        return not _disk_paused


def _ram_check(ctx):
    """Тревога суперадмину, когда ОЗУ ВМ занята от RAM_ALERT_PCT; снимается ниже порога на
    _RAM_RESUME_GAP. Возвращает текущие цифры ОЗУ (или None, если узнать нельзя)."""
    global _ram_high
    r = resources.ram()
    limit = ctx.cfg.ram_alert_pct
    if not (r and limit):
        return r
    with _res_lock:
        if not _ram_high and r["used_pct"] >= limit:
            _ram_high = True
            _alert_super(ctx, "ram", texts.ADMIN_RAM_HIGH.format(
                pct=round(r["used_pct"]), limit=limit, used=resources.gb(r["total"] - r["available"]),
                total=resources.gb(r["total"]), swap=resources.gb(r["swap_used"]),
                workers=ctx.cfg.record_workers_asr))
        elif _ram_high and r["used_pct"] < limit - _RAM_RESUME_GAP:
            _ram_high = False
            log.warning("ОЗУ занята на %d%% — ниже порога тревоги", round(r["used_pct"]))
    return r


def _monitor(ctx):
    """Раз в минуту (фоновый поток): диск и ОЗУ — с тревогами суперадмину, и снимок состояния
    в meta для кнопки «Память» (бот в своём контейнере не видит временную папку демона)."""
    _watchdog(ctx)
    paused = not _asr_allowed(ctx)
    r = _ram_check(ctx)
    db.set_meta(ctx.db, STATE_META, json.dumps({
        "at": _now_iso(), "asr_paused": paused, "tmp_dirs": resources.tmp_dirs(),
        "ram_pct": round(r["used_pct"]) if r else None}))


def _clean_tmp(min_age=0):
    """Убрать временные папки расшифровки, оставшиеся от прерванных попыток. Их удаляет сама
    попытка (в finally), но если процесс остановили или убили посреди неё, папка остаётся, а
    в перезапущенном контейнере копится (однажды так набралось 330 ГБ). При старте демона
    (воркеров ещё нет) — все; на утренней проверке — только старше min_age секунд: в это время
    могут идти повторные расшифровки по просьбе участников, их папки трогать нельзя.
    Возвращает (папок, байт)."""
    tmp = tempfile.gettempdir()
    old = time.time() - min_age
    n = size = 0
    for entry in os.scandir(tmp):
        if not (entry.name.startswith(_TMP_PREFIXES) and entry.is_dir(follow_symlinks=False)):
            continue
        if min_age and entry.stat().st_mtime > old:
            continue
        _beat()
        for root, _, files in os.walk(entry.path):
            for f in files:
                try:
                    size += os.path.getsize(os.path.join(root, f))
                except OSError:
                    pass
        shutil.rmtree(entry.path, ignore_errors=True)
        n += 1
    if n:
        log.warning("из %s убраны остатки прерванных расшифровок: папок %d, %.1f ГБ",
                    tmp, n, size / 1024 ** 3)
    return n, size


# --- ПОВТОРНАЯ РАСШИФРОВКА ПО ПРОСЬБЕ УЧАСТНИКА ------------------------------------
# Кнопка «Повторить расшифровку» (бот заводит запрос в redo_requests). Делаем сразу, вне рабочих
# окон, — личную копию для этого человека: в архив она не пишется, запись и её файлы не меняются.
# Файлы кладём в data/redo/<номер запроса> (папка общая с ботом); бот присылает их и удаляет.
REDO_POLL_SEC = 10
_REDO_KEEP_DAYS = 7                 # неотправленные (Tag недоступен неделю) — убрать


def redo_dir(cfg, req_id=None):
    base = os.path.join(os.path.dirname(os.path.abspath(cfg.db_path)), "redo")
    return base if req_id is None else os.path.join(base, str(req_id))


def _redo_one(ctx, req):
    """Расшифровать запись заново для одного человека. Возвращает (удалось, итог для него)."""
    key = req["recording_key"]
    row = db.get(ctx.db, key)
    if row is None:
        return False, texts.REDO_NOT_FOUND
    if row.get("deleted") or row.get("text_cleaned"):
        return False, texts.REDO_NO_VIDEO
    out = redo_dir(ctx.cfg, req["id"])
    shutil.rmtree(out, ignore_errors=True)       # остаток прерванной попытки этого же запроса
    logsetup.set_record(key)
    try:
        _, llm_problem = pipeline.redo_transcript(replace(ctx, client=_worker_client()), row, out)
    except Exception as ex:
        shutil.rmtree(out, ignore_errors=True)
        reason = _err(ex)
        log.warning("повторная расшифровка %s не удалась: %s", key, reason)
        if "404" in reason or "видео тоже нет" in reason:
            return False, texts.REDO_NO_VIDEO
        return False, texts.REDO_FAILED.format(reason=reason[:200])
    finally:
        logsetup.clear_record()
    log.info("повторная расшифровка %s по просьбе участника готова%s", key,
             f" (только базовая: {llm_problem})" if llm_problem else "")
    return True, texts.REDO_PARTIAL if llm_problem else texts.REDO_DONE


def _redo_run(ctx, req, slots):
    try:
        ok, message = _redo_one(ctx, req)
    except Exception as ex:
        ok, message = False, texts.REDO_FAILED.format(reason=_err(ex)[:200])
        log.warning("повторная расшифровка %s сорвалась: %s", req["recording_key"], _err(ex))
    finally:
        slots.release()
    db.redo_mark(ctx.db, req["id"], ok=ok, message=message)


def _clean_redo(cfg):
    """Папки повторных расшифровок, которые бот так и не отправил за _REDO_KEEP_DAYS, — убрать."""
    base = redo_dir(cfg)
    if not os.path.isdir(base):
        return
    old = time.time() - _REDO_KEEP_DAYS * 86400
    for entry in os.scandir(base):
        if entry.is_dir() and entry.stat().st_mtime < old:
            shutil.rmtree(entry.path, ignore_errors=True)


def _redo_loop(ctx):
    """Фоновый поток: раз в REDO_POLL_SEC берёт запросы «Повторить расшифровку» — в любое время
    суток, не больше REDO_WORKERS одновременно. Ждёт, пока диск заполнен (пауза расшифровок)."""
    n = db.redo_unstarted_after_restart(ctx.db)
    if n:
        log.info("повторных расшифровок, прерванных перезапуском, вернулось в очередь: %d", n)
    slots = threading.Semaphore(ctx.cfg.redo_workers)
    while True:
        try:
            if _asr_allowed(ctx):
                for req in db.redo_waiting(ctx.db):
                    if not slots.acquire(blocking=False):
                        break                        # все заняты — остальные на следующем круге
                    db.redo_mark(ctx.db, req["id"], started=True)
                    log.info("повторная расшифровка %s по просьбе участника — начинаю",
                             req["recording_key"])
                    threading.Thread(target=_redo_run, args=(ctx, req, slots), name="redo",
                                     daemon=True).start()
        except Exception as ex:
            log.warning("очередь повторных расшифровок: сбой: %s", _err(ex))
        time.sleep(REDO_POLL_SEC)


# --- УТРЕННЯЯ ПРОВЕРКА -------------------------------------------------------------
_llm_ran = False                    # с прошлой проверки было открыто LLM-окно
BACKUPS_KEEP = 7                    # ежедневных копий базы
_PENDING_REPORT = "pending_morning_report"   # meta: утренний отчёт, не дошедший до Tag


def _backup_db(cfg, conn):
    """Копия базы на сегодня в data/backups (средствами SQLite — целостная, со свежими
    изменениями из -wal) и проверка её целостности; храним BACKUPS_KEEP последних. База —
    единственный источник правды о записях: испортится — восстановимся со вчерашней копии.
    Возвращает (имя файла, итог проверки)."""
    folder = os.path.join(os.path.dirname(os.path.abspath(cfg.db_path)), "backups")
    os.makedirs(folder, exist_ok=True)
    name = f"recordings-{datetime.now():%Y-%m-%d}.db"
    path = os.path.join(folder, name)
    tmp = path + ".tmp"
    db.backup_to(conn, tmp)
    check = sqlite3.connect(tmp)
    try:
        result = check.execute("PRAGMA quick_check").fetchone()[0]
    finally:
        check.close()
    os.replace(tmp, path)
    copies = sorted(n for n in os.listdir(folder) if n.startswith("recordings-") and n.endswith(".db"))
    for old in copies[:-BACKUPS_KEEP]:
        os.remove(os.path.join(folder, old))
    return name, result


_pending_retry_at = 0.0


def _send_pending_report(ctx):
    """Утренний отчёт, который не дошёл (Tag был недоступен), — повторить из фонового потока
    раз в полчаса, пока не уйдёт."""
    global _pending_retry_at
    if time.monotonic() < _pending_retry_at:
        return
    text = db.get_meta(ctx.db, _PENDING_REPORT)
    if not text:
        return
    if _notify_admins(ctx, text, only_super=True, level=logging.DEBUG):
        db.set_meta(ctx.db, _PENDING_REPORT, "")
    else:
        _pending_retry_at = time.monotonic() + 1800


def _morning_check(ctx):
    """После LLM-окна, когда воркеров нет: каждый файл, записанный с прошлой проверки (журнал
    store), должен быть цел и кончаться проверочной фразой. Испорченные — в сторону, запись —
    на переделку соответствующей стадии (не больше REDO_LIMIT разом: больше — скорее сбилась
    сама проверка, тогда только сообщаем). Заодно убираем остатки во временной папке. Итог —
    суперадмину каждый раз: «всё цело» тоже новость, а «за ночь ничего не записано» — тревога."""
    cfg, conn = ctx.cfg, ctx.db
    tmp_n, tmp_size = _clean_tmp(min_age=_TMP_STALE_SEC)
    _clean_redo(cfg)
    kinds_by_key = {}
    for path in store.take_journal():
        key, _, kind = os.path.basename(path)[:-3].rpartition("_")
        kind = {"ASR": "asr", "LLM": "llm", "short": "short"}.get(kind)
        if key and kind:
            kinds_by_key.setdefault(key, set()).add(kind)
    strict = pipeline.strict_files(conn)
    bad = []
    for key, kinds in kinds_by_key.items():
        _beat()
        row = db.get(conn, key)
        if row is None or row.get("deleted") or row.get("text_cleaned"):
            continue
        broken = pipeline.broken_outputs(row, strict, always_strict=kinds)
        if broken:
            bad.append((row, broken))
    fixed = len(bad) <= pipeline.REDO_LIMIT
    if fixed:
        for row, broken in bad:
            pipeline.set_aside(row, broken)
            db.update(conn, row["recording_key"], **pipeline.redo_fields(row, broken))
    files = sum(len(k) for k in kinds_by_key.values())
    parts = [texts.ADMIN_MORNING_HEAD.format(files=files, records=len(kinds_by_key))]
    if not kinds_by_key:
        parts.append(texts.ADMIN_MORNING_NOTHING)
    elif not bad:
        parts.append(texts.ADMIN_MORNING_OK)
    else:
        lines = "\n".join(f"• `{row['recording_key']}` — {pipeline.describe(broken)}"
                          for row, broken in bad[:15])
        more = f"\n… и ещё {len(bad) - 15}" if len(bad) > 15 else ""
        parts.append((texts.ADMIN_MORNING_REDONE if fixed else texts.ADMIN_MORNING_TOO_MANY)
                     .format(n=len(bad), limit=pipeline.REDO_LIMIT) + "\n" + lines + more)
    if tmp_n:
        parts.append(texts.ADMIN_MORNING_TMP.format(n=tmp_n, size=resources.gb(tmp_size)))
    try:
        name, result = _backup_db(cfg, conn)
        parts.append(texts.ADMIN_MORNING_BACKUP.format(name=name) if result == "ok"
                     else texts.ADMIN_MORNING_BACKUP_BAD.format(name=name, result=result[:300]))
        bad_db = result != "ok"
    except Exception as ex:
        parts.append(texts.ADMIN_MORNING_BACKUP_FAIL.format(error=_err(ex)))
        bad_db = True
    try:
        parts += campaigns.morning_lines(conn, cfg)         # рассылка и удаление за сутки
    except Exception as ex:
        log.warning("строки о рассылке и удалении в утренний отчёт не собраны: %s", _err(ex))
    pct, _, total, free = resources.disk(cfg)
    r = resources.ram()
    parts.append(texts.ADMIN_MORNING_RES.format(
        disk=round(pct), free=resources.gb(free),
        ram=f"{r['used_pct']:.0f}%" if r else "—"))
    text = "\n".join(parts)
    if not _notify_admins(ctx, text, only_super=True,
                          level=logging.WARNING if bad or bad_db or not kinds_by_key else logging.INFO):
        db.set_meta(conn, _PENDING_REPORT, text)        # Tag недоступен — отправим позже
    store.done_journal()



_held_logged = None          # последняя причина простоя пула удаления, о которой написали в лог


def _deletions_held(ctx):
    """Пул удаления стоит: стоп-кран админа или суточный предел (pipeline.deletions_held). В лог
    — при смене причины, а не на каждом круге диспетчера."""
    global _held_logged
    held = pipeline.deletions_held(ctx)
    reason = held[0] if held else None
    if reason != _held_logged:
        if reason:
            log.warning("удаления видео стоят: %s", texts.DELETE_HELD[reason])
        elif _held_logged:
            log.info("удаления видео снова идут")
        _held_logged = reason
    return held


def _run_active(ctx):
    """Пока открыто хоть одно окно — обрабатывать записи НЕПРЕРЫВНО: воркеры НЕЗАВИСИМЫ,
    как только один освободился — сразу берёт следующую запись (не ждёт соседей).

    Четыре пула, у каждого своё число воркеров и своё окно (db.PHASES): asr — расшифровка
    (RECORD_WORKERS_ASR), llm — правка, выжимка, сохранение (RECORD_WORKERS_LLM), notify —
    уведомления участникам (NOTIFY_WORKERS), delete — удаление видео и очистка текстов
    (DELETE_WORKERS). Воркер делает только стадии своей фазы и сразу отдаёт запись следующему
    пулу: так медленная или стоящая на паузе рассылка не держит LLM-воркеров, а удаление в
    Толке идёт своим числом потоков, сколько бы ни было LLM-воркеров. Окно проверяется ПЕРЕД
    стартом каждой записи; начатую доводим до конца (стадии фиксируются при старте).
    Возвращает число обработанных записей."""
    global _llm_ran
    cfg = ctx.cfg
    llm_ok = bool(ctx.llm and ctx.llm.available())
    windows, workers = _phase_windows(cfg), _phase_workers(cfg)
    inflight = {}  # ключ -> фаза записей в работе (чтобы не выдать одну дважды)
    lock = threading.Lock()
    stats = {"worked": 0}

    def _done(fut, key):
        try:
            row = fut.result()
            if row is None:
                return
            with lock:
                stats["worked"] += 1
            still = pipeline.stages_pending(
                row, cfg, llm_ok, bool(row.get("protected")),
                old_records_done=pipeline._old_records_done(ctx),
            )
            log.info(
                "✓ %s | %s%s",
                key,
                row.get("status"),
                (" | осталось: " + ",".join(still)) if still else "",
            )
        except Exception as ex:
            # краткий лог (без простыни трейсбека): детали стадий уже залогированы внутри
            log.error("✗ ошибка обработки %s: %s", key, _err(ex))
            with lock:
                _cooldown[key] = time.monotonic() + pipeline._RETRY_BACKOFF_SEC
            try:  # анти-тайтлуп: отодвинуть next_due, чтобы упавшая запись не крутилась
                db.update(
                    ctx.db,
                    key,
                    next_due_at=(
                        datetime.now(timezone.utc)
                        + timedelta(seconds=pipeline._RETRY_BACKOFF_SEC)
                    ).isoformat(),
                )
            except Exception as ex2:
                log.warning("отсрочка записи %s в БД не записана: %s", key, _err(ex2))
        finally:
            # слот освобождаем В КОНЦЕ: к этому моменту передышка сорвавшейся записи уже
            # выставлена, и диспетчер не успеет выдать её повторно
            with lock:
                inflight.pop(key, None)

    with ThreadPoolExecutor(max_workers=sum(workers.values()), thread_name_prefix="rec") as pool:
        try:
            while True:
                _beat()
                if _STOP.is_set():
                    break    # демон останавливается — новых записей не берём, начатые доводим
                now = _local_now()
                opened = {ph: config.in_window(now, w) for ph, w in windows.items()}  # нет окна — True
                if not any(opened.values()):
                    break  # все окна закрыты — новые не стартуем
                if opened["llm"]:
                    _llm_ran = True                # после LLM-окна будет утренняя проверка
                # слоты фазы с закрытым окном — 0: новых записей этой фазы не берём (начатые доводим);
                # то же для расшифровки, пока диск заполнен
                caps = {ph: workers[ph] if opened[ph] else 0 for ph in db.PHASES}
                if caps["asr"] and not _asr_allowed(ctx):
                    caps["asr"] = 0
                if caps["delete"] and _deletions_held(ctx):
                    caps["delete"] = 0         # стоп-кран или суточный предел — пул удаления стоит
                with lock:
                    busy = len(inflight)
                    free = {p: caps[p] - sum(1 for q in inflight.values() if q == p) for p in caps}
                    for k in [k for k, until in _cooldown.items() if until <= time.monotonic()]:
                        del _cooldown[k]
                    resting = set(_cooldown)
                want = sum(n for n in free.values() if n > 0)
                if not want:
                    if not busy:
                        break        # брать нельзя и ждать некого (расшифровка на паузе из-за
                                     # диска, а остальные окна закрыты) — до следующего прохода
                    time.sleep(0.2)  # все воркеры открытых фаз заняты — ждём слот
                    continue
                # Записи каждой фазы — своим запросом (фильтр фазы в SQL, db.due_records): иначе
                # записи одной фазы вытеснили бы из-под limit записи другой, и та «голодала» бы.
                # Пока сервис какой-то стадии лежит (pipeline.OUTAGE), на неё пускаем только
                # пробную запись раз в несколько минут, остальные ждут — без расхода попыток;
                # выборку тогда берём с запасом, чтобы за ждущими нашлась другая работа.
                down = pipeline.OUTAGE.down_stages()
                ord_done = pipeline._old_records_done(ctx) if down else True
                launched = 0
                for ph in db.PHASES:
                    if free[ph] <= 0:
                        continue
                    limit = free[ph] + busy + caps[ph] + len(resting) + (1000 if down else 0)
                    rows = db.due_records(ctx.db, _now_iso(), phase=ph, llm_ok=llm_ok, limit=limit)
                    if ph == "delete":     # + видео волны удаления, пока её кампания идёт
                        rows = sorted(rows + db.wave_due(ctx.db, _now_iso(), limit),
                                      key=lambda r: r.get("created_date") or "")
                    for r in rows:
                        if free[ph] <= 0:
                            break
                        key = r["recording_key"]
                        if key in resting:
                            continue             # обработка недавно сорвалась — даём передышку
                        with lock:
                            if key in inflight:
                                continue
                        if down:             # (после проверки «в работе»: пробу не тратим зря)
                            pend = pipeline.stages_pending(r, cfg, llm_ok, bool(r.get("protected")),
                                                           old_records_done=ord_done)
                            if pend and not pipeline.OUTAGE.may_start(pend[0]):
                                continue         # сервис этой стадии лежит, пробная уже ушла
                        with lock:
                            inflight[key] = ph   # добавляет только этот поток — гонки нет
                        free[ph] -= 1
                        pool.submit(_process_one, ctx, key, pipeline.PHASE_STAGES[ph]
                                    ).add_done_callback(lambda f, k=key: _done(f, k))
                        launched += 1
                if launched < want:  # свободной работы не хватило заполнить слоты
                    if busy == 0 and launched == 0:
                        break  # и никто не в работе -> дел на сейчас нет
                    time.sleep(0.3)  # ждём завершения текущих (появятся слоты/работа)
        finally:
            # окна закрылись, дел нет или цикл прервала ошибка — доводим начатые; ждём здесь, а
            # не в выходе из with (тот ждёт молча, и сторожевой таймер принял бы долгую
            # расшифровку за зависание)
            while True:
                with lock:
                    if not inflight:
                        break
                _beat()
                time.sleep(1)
    return stats["worked"]


# --- АЛЕРТЫ АДМИНАМ ----------------------------------------------------------
_alert_mm = None            # ленивый MM-клиент только для алертов (даже при SEND_TO_TAG=0)


def _notify_admins(ctx, text, buttons=False, only_super=False, level=logging.ERROR, campaign=None):
    """Написать всем админам в Tag (+ всегда в лог с уровнем level) — от имени АДМИН-БОТА
    (если его токен не задан, от основного). MM-клиент строим лениво и отдельно от рассылки
    участникам, чтобы сообщение уходило даже при SEND_TO_TAG=0.
    buttons=True — приложить кнопки «перезапустить остановленные» / «админ-панель».
    only_super=True — только суперадмину (состояние ВМ, утренняя проверка); его нет — всем.
    campaign — строка кампании, которая ждёт кнопки: к сообщению — «▶ Начать …» (campaigns.py).
    Возвращает False, если Tag настроен, но сообщение не дошло ни до одного админа
    (стоит повторить позже); True — доставлено либо слать некуда (Tag не настроен)."""
    log.log(level, text)
    cfg = ctx.cfg
    if not (cfg.mm.url and (cfg.mm.admin_bot_token or cfg.mm.bot_token)):
        return True
    sup = db.superadmin(ctx.db) if only_super else None
    targets = db.admin_targets(ctx.db)
    admins = ([t for t in targets if t[0] == sup] or [(sup, None)]) if sup else targets
    if not admins:
        log.error("в БД нет админов — некому слать алерт (задай ADMIN_USERNAME и запусти бота)")
        return False
    global _alert_mm
    sent = 0
    try:
        if _alert_mm is None:
            from mm_client import admin_client
            mm = admin_client(cfg.mm, verify=cfg.mm.verify)
            mm.login()
            _alert_mm = mm
        # кнопки ведут на бота — без его публичного адреса они бесполезны
        attachments = None
        if _alert_mm.public_url and campaign:
            attachments = _alert_mm.campaign_attachment(text, campaign["id"], campaign["kind"])
        elif _alert_mm.public_url and buttons:
            attachments = _alert_mm.admin_alert_attachment(text)
        for u, uid in admins:
            try:
                _alert_mm.send_dm(u, text, attachments=attachments, user_id=uid)
                sent += 1
            except Exception as ex:
                log.warning("алерт админу @%s не доставлен: %s", u, ex)
    except Exception as ex:
        log.error("не удалось отправить алерт в Tag: %s", ex)
    return sent > 0


# --- СВОДКА АДМИНАМ: раз в сутки и только если есть о чём -------------------
_REPORT_DATE = "admin_report_date"   # meta: локальная дата последней закрытой сводки
_report_done = None                  # она же в памяти (чтобы не читать БД каждую минуту)
_report_retry_after = 0.0            # монотонное время, раньше которого не повторяем отправку


def _report_text(ctx, rows):
    """Текст суточной сводки: сколько записей встало и на каких стадиях (с примером ошибки)."""
    by_stage = {}
    for r in rows:
        by_stage.setdefault(r.get("fail_stage"), []).append(r)
    lines = []
    for stage, items in sorted(by_stage.items(), key=lambda x: -len(x[1])):
        last = items[-1]
        lines.append(texts.ADMIN_REPORT_STAGE.format(
            status=statuses.failed(stage),
            name=statuses.STAGE_NAMES.get(stage, stage or "?"), n=len(items),
            key=last["recording_key"],
            error=" ".join((last.get("last_error") or "—")[:150].replace("`", "'").split())))
    older = sum(db.hold_counts(ctx.db).values()) - len(rows)
    return texts.ADMIN_DAILY_REPORT.format(
        n=len(rows), stages="\n".join(lines),
        older=texts.ADMIN_REPORT_OLDER.format(n=older) if older > 0 else "")


def _admin_report(ctx, now=None):
    """Суточная сводка админам. Раз в сутки, начиная с ADMIN_REPORT_TIME (по умолчанию 9:00),
    шлём ОДНО сообщение обо всех записях, которые встали «до решения админа» с прошлой
    сводки, с разбивкой по стадиям — сколько бы их ни было (если стадия отвалилась целиком,
    админы получат одну сводку, а не сотни сообщений). Никто не встал — молчим. Не дошло
    (Tag недоступен) — пробуем раз в полчаса, пока не уйдёт."""
    global _report_done, _report_retry_after
    now = now or _local_now()
    if (now.hour, now.minute) < tuple(ctx.cfg.admin_report_time):
        return                                          # время сводки ещё не наступило
    today = now.date().isoformat()
    if _report_done == today:
        return
    if db.get_meta(ctx.db, _REPORT_DATE) == today:      # уже закрыта (например, до перезапуска)
        _report_done = today
        return
    rows = db.holds(ctx.db, only_unnotified=True)
    if rows:
        if time.monotonic() < _report_retry_after:
            return
        if not _notify_admins(ctx, _report_text(ctx, rows), buttons=True):
            _report_retry_after = time.monotonic() + 1800
            return
        db.mark_holds_notified(ctx.db, [r["recording_key"] for r in rows])
    db.set_meta(ctx.db, _REPORT_DATE, today)
    _report_done = today


def _report_loop(ctx):
    """Фоновый поток: суточная сводка и раз в минуту — диск и ОЗУ (_monitor). Отдельный от
    главного цикла: демон то спит между окнами, то часами без перерыва разбирает очередь."""
    while True:
        try:
            _admin_report(ctx)
        except Exception as ex:
            log.warning("сводка админам: сбой: %s", _err(ex))
        try:
            _monitor(ctx)
        except Exception as ex:
            log.warning("проверка диска и ОЗУ: сбой: %s", _err(ex))
        try:
            _send_pending_report(ctx)
        except Exception as ex:
            log.warning("повтор утреннего отчёта: сбой: %s", _err(ex))
        time.sleep(60)


_last_mm_attempt = 0.0      # монотонное время последней попытки поднять клиент Tag


def _ensure_mm(ctx):
    """Если SEND_TO_TAG=1, а клиент Tag не поднят (был недоступен на старте демона) —
    пробуем поднять его снова, не чаще раза в 5 минут. Иначе разовый сбой Tag на старте
    отключил бы ЛС до перезапуска демона."""
    global _last_mm_attempt
    if not ctx.cfg.send_to_tag or ctx.mm is not None:
        return
    now = time.monotonic()
    if now - _last_mm_attempt < 300:
        return
    _last_mm_attempt = now
    ctx.mm = _build_mm(ctx.cfg)
    if ctx.mm is not None:
        log.info("клиент Tag поднят повторно (был недоступен ранее)")


def tick(ctx):
    """Один проход: подхват (если ASR-окно открыто) + параллельная обработка."""
    cfg = ctx.cfg
    _ensure_mm(ctx)               # переподнять клиент Tag, если он отвалился на старте
    llm_ok = bool(ctx.llm and ctx.llm.available())
    now = _local_now()
    asr_on = (not cfg.asr_window) or config.in_window(now, cfg.asr_window)
    opened = {ph: "откр" if (not w) or config.in_window(now, w) else "закр"
              for ph, w in _phase_windows(cfg).items()}
    log.info(
        "=== тик [REAL_DELETE=%d]: LLM=%s, окна ASR/LLM/рассылки/удаления=%s/%s/%s/%s, "
        "воркеров ASR/LLM/рассылки/удаления=%d/%d/%d/%d, диск занят %d%%%s ===",
        int(cfg.real_delete),
        "вкл" if llm_ok else "выкл",
        opened["asr"], opened["llm"], opened["notify"], opened["delete"],
        cfg.record_workers_asr, cfg.record_workers_llm, cfg.notify_workers, cfg.delete_workers,
        round(_disk_used_pct(cfg)),
        " (расшифровки на паузе)" if _disk_paused else "",
    )
    # Подхват и обработка — в РАЗДЕЛЬНЫХ try: сбой discovery (напр. Talk недоступен) не
    # должен ни ронять демон гигантским трейсбеком, ни мешать обработке уже заведённых.
    if asr_on:
        try:
            _retry_short(ctx)                # короткие записи, которые не удалось удалить сразу
        except Exception as ex:
            log.warning("повтор удаления коротких записей не удался: %s", _err(ex))
        try:
            log.info("подхвачено новых: %d", _discover(ctx))
        except Exception as ex:
            log.warning("подхват новых записей не удался (продолжаю обработку): %s", _err(ex))
    try:
        log.info("обработано записей: %d", _run_active(ctx))
    except Exception as ex:
        log.warning("цикл обработки прерван, повтор на след. проходе: %s", _err(ex))


def _build_mm(cfg):
    """MM-клиент для РЕАЛЬНОЙ рассылки — только при SEND_TO_TAG=1 и заданных URL/токене.
    Иначе None -> notify логирует (заглушка). Осторожно: при 1 участники реально получат ЛС.
    """
    if not cfg.send_to_tag:
        log.info("SEND_TO_TAG=0 -> рассылка в Tag отключена (только лог)")
        return None
    if not (cfg.mm.url and cfg.mm.bot_token):
        log.warning("SEND_TO_TAG=1, но не заданы URL/BOT_TOKEN -> рассылка отключена")
        return None
    from mm_client import MMClient

    mm = MMClient(cfg.mm, verify=cfg.mm.verify)
    try:
        mm.login()
    except Exception as ex:
        log.warning("SEND_TO_TAG=1, но Tag недоступен (%s) — рассылка отключена, "
                    "остальное работает", ex)
        return None
    log.info("рассылка в Tag ВКЛЮЧЕНА (%s)", mm.api)
    return mm


def _check_db_matches_archive(cfg, conn):
    """База пустая, а в Transcripts уже есть расшифровки — почти наверняка DB_PATH указывает не
    туда (или базу удалили, а тексты оставили). Работать так нельзя: демон завёл бы все записи
    заново и перерасшифровал бы весь архив, перезаписывая готовые файлы. Останавливаемся с
    понятной причиной (Docker будет перезапускать — в логе каждый раз та же подсказка)."""
    if db.has_records(conn):
        return
    for _, _, files in os.walk(cfg.out_dir):
        if any(f.endswith(".md") for f in files):
            raise SystemExit(
                f"[!] База {cfg.db_path} пуста, а в {cfg.out_dir} уже есть расшифровки. Похоже, "
                f"DB_PATH указывает не на ту базу. Проверь DB_PATH и том data. Если базу удалили "
                f"намеренно и архив нужно собрать заново — сначала переименуй папку Transcripts.")


# Флаг остановки демона: ожидание очереди каналов прерывается, операции не начинаются.
_STOP = threading.Event()
_stoppable = []             # потоки, которые при остановке надо дождаться (кампании)
_WAKE = threading.Event()   # разбудить главный цикл раньше срока (запустили удаление волной)


def _nap(seconds):
    """Сон главного цикла: прерывают остановка демона и _WAKE."""
    end = time.monotonic() + seconds
    while not _STOP.is_set() and not _WAKE.is_set():
        left = end - time.monotonic()
        if left <= 0:
            break
        _STOP.wait(min(1.0, left))
    _WAKE.clear()


def _on_stop_signal(ctx):
    """SIGTERM / SIGINT — мягкая остановка: новые записи, сообщения и удаления не начинаются,
    начатые доводятся и отмечаются (сообщение уходит целиком, удаление — с проверкой), потоки,
    ждущие очереди канала, сразу выходят; затем процесс завершается. После запуска всё
    продолжается с отмеченного места — без дублей. Docker ждёт stop_grace_period (90 с в
    compose), потом убивает; повторный сигнал — выход сразу."""
    if _STOP.is_set():
        log.warning("повторный сигнал остановки — выхожу сразу, не дожидаясь начатого")
        logging.shutdown()
        os._exit(1)
    _STOP.set()
    log.warning("сигнал остановки: новые записи и сообщения не начинаю, начатые довожу")
    for ch in (ctx.channels or {}).values():
        ch.wake()


def build_ctx(cfg=None):
    cfg = cfg or load_cfg()
    conn = db.connect(cfg.db_path)
    ctx = Ctx(client=TalkClient(), asr=get_asr(), llm=get_llm(), cfg=cfg, db=conn)
    ctx.mm = _build_mm(cfg)
    # каналы массовых действий — по одному на процесс, общие для всех воркеров (throttle.py)
    ctx.channels = throttle.build(cfg, stop=_STOP, beat=_beat_if_worker,
                                  on_event=lambda kind, info: _channel_event(ctx, kind, info))
    return ctx


def main():
    ap = argparse.ArgumentParser(description="Демон архивации записей Толка")
    ap.add_argument("--once", action="store_true", help="один тик и выход")
    ap.add_argument(
        "--record", default=None, help="обработать одну запись по ключу и выйти"
    )
    args = ap.parse_args()

    global _llm_ran
    logsetup.setup(LOG_DIR)
    cfg = load_cfg()
    # один демон на базу — и разовый --once/--record тоже: рядом с работающим демоном он брал
    # бы те же записи и дважды уведомлял участников (см. instance.py)
    instance.hold(cfg.db_path, "daemon")
    ctx = build_ctx(cfg)
    _check_db_matches_archive(cfg, ctx.db)
    if cfg.real_delete:                    # REAL_DELETE включили: сымитированные удаления — в очередь
        plain, waved, short = db.revive_simulated(ctx.db)
        if plain or waved or short:
            log.warning("REAL_DELETE=1: удаление, которое при REAL_DELETE=0 только имитировалось, "
                        "снова в очереди — записей %d, в волне удаления %d (кампания снова ждёт "
                        "кнопки), коротких %d", plain, waved, short)
    # тревоги пайплайна (сервис стадии лёг/поднялся, сработал предохранитель самопроверки)
    pipeline.alert = lambda kind, text: _alert_super(ctx, kind, text)
    # журнал записанных файлов — рядом с базой (переживает пересоздание контейнера)
    store.set_journal(os.path.join(os.path.dirname(os.path.abspath(cfg.db_path)), "written.journal"))
    log.info(
        "старт демона: REAL_DELETE=%d, SEND_TO_TAG=%d, SEND_TO_MAIL=%d, out_dir=%s, db=%s, "
        "ASR-окно=%s, LLM-окно=%s, окно рассылки=%s, окно удаления=%s, "
        "воркеров ASR/LLM/рассылки/удаления=%d/%d/%d/%d, пауза между сообщениями Tag %s, "
        "между письмами %s, между удалениями в Толке %s (удалений в сутки не больше %s, проверка "
        "после удаления %s), пауза канала после %d сбоев подряд: %s +%s до %s%s, "
        "пауза расшифровок при диске от %s, "
        "тревога ОЗУ от %s, "
        "повторы стадии (от первой ошибки) через %s, сводка админам в %02d:%02d",
        int(cfg.real_delete), int(cfg.send_to_tag), int(cfg.send_to_mail),
        cfg.out_dir,
        cfg.db_path,
        cfg.asr_window,
        cfg.llm_window,
        cfg.notify_window,
        cfg.delete_window,
        cfg.record_workers_asr,
        cfg.record_workers_llm,
        cfg.notify_workers,
        cfg.delete_workers,
        throttle.fmt_pace(cfg.tag_channel.interval),
        throttle.fmt_pace(cfg.mail_channel.interval),
        throttle.fmt_pace(cfg.delete_channel.interval),
        cfg.delete_max_per_day or "без предела",
        "вкл" if cfg.delete_verify else "выкл",
        cfg.tag_channel.fail_streak,
        throttle.fmt_pace(cfg.tag_channel.pause_step),
        throttle.fmt_pace(cfg.tag_channel.pause_step),
        throttle.fmt_pace(cfg.tag_channel.pause_max),
        (", РЕПЕТИЦИЯ: сообщения получат только " + ", ".join("@" + n for n in cfg.tag_test_recipients))
        if cfg.tag_test_recipients else "",
        f"{cfg.disk_max_used_pct}%" if cfg.disk_max_used_pct else "— (контроль выключен)",
        f"{cfg.ram_alert_pct}%" if cfg.ram_alert_pct else "— (выключена)",
        ", ".join(pipeline._fmt_delay(d) for d in cfg.retry_delays_sec),
        *cfg.admin_report_time,
    )

    if args.record:
        meta = ctx.client.recording_detail(args.record)
        _enroll(ctx, args.record, meta)
        pipeline.process(ctx, args.record)
        return

    if not args.once:                      # суточная сводка админам — своим потоком
        threading.Thread(target=_report_loop, args=(ctx,), name="admin-report", daemon=True).start()
        # Только в режиме демона: разовые --once/--record запускают рядом с работающим демоном
        # (docker compose exec), и его папки в работе удалять нельзя.
        try:
            _clean_tmp()
        except Exception as ex:
            log.warning("не удалось убрать остатки прошлого запуска из временной папки: %s", _err(ex))
        # повторные расшифровки по просьбе участников — сразу, вне рабочих окон
        threading.Thread(target=_redo_loop, args=(ctx,), name="redo-queue", daemon=True).start()
        # массовые действия по кнопке суперадмина (campaigns.py): рассылка о старых записях и
        # волна удаления; состояние каналов и отметка демона — для сообщения хода в боте
        campaigns.wake = _WAKE.set
        campaigns.tell = lambda text, only_super=False, campaign=None: _notify_admins(
            ctx, text, only_super=only_super, campaign=campaign, level=logging.WARNING)
        for target, name in ((campaigns.mail_loop, "campaign-mail"),
                             (campaigns.state_loop, "campaign-state")):
            t = threading.Thread(target=target, args=(ctx, _STOP), name=name, daemon=True)
            t.start()
            _stoppable.append(t)

    # мягкая остановка (docker compose stop / перезапуск): см. _on_stop_signal
    signal.signal(signal.SIGTERM, lambda signum, frame: _on_stop_signal(ctx))
    signal.signal(signal.SIGINT, lambda signum, frame: _on_stop_signal(ctx))
    idle = False                           # уже сообщили в лог, что ждём открытия окна
    while True:
        _beat()
        if _STOP.is_set():
            for t in _stoppable:           # рассылка доводит текущее сообщение и отмечает его
                t.join(timeout=80)
            log.info("демон остановлен: начатые операции доведены и отмечены")
            return
        # вне всех рабочих окон — записи не обрабатываем (--once игнорирует окна). Но спим
        # не одним куском до открытия, а по 5 минут: служебные дела (повторы единоразовой
        # рассылки по лестнице) должны идти в срок и вне окон.
        if not _any_open(cfg, _local_now()) and not args.once:
            s = _sleep_secs(cfg)
            if not idle:
                log.info("вне рабочих окон — жду открытия (%.0f с)", s)
                idle = True
            try:
                _ensure_mm(ctx)            # рассылке нужен клиент Tag, даже если на старте он не поднялся
            except Exception as ex:        # служебные дела не должны ронять главный цикл
                log.warning("служебный проход вне окон не удался: %s", _err(ex))
            if _llm_ran:                   # LLM-окно закрылось и все записи доделаны
                _llm_ran = False           # (сбой проверки не повторяем по кругу: журнал
                try:                       #  сохранится до следующей)
                    _morning_check(ctx)
                except Exception as ex:
                    log.warning("утренняя проверка не удалась: %s", _err(ex))
            _nap(min(s, 300.0))
            continue
        idle = False
        try:
            tick(ctx)
        except Exception as ex:
            log.exception("сбой тика: %s", ex)
        if args.once:
            break
        # Не дольше 5 мин одним куском: если окна уже закрылись, следующий круг уйдёт в ветку
        # «вне окон» выше — там демон спит по 5 мин, отмечается для сторожевого таймера и после
        # LLM-окна делает утреннюю проверку. (Сон «до открытия окна» одним куском — 8–9 ч после
        # ночного прохода — таймер принимал за зависание и перезапускал демон каждое утро.)
        s = min(_sleep_secs(cfg), 300.0)
        log.info("сон %.0f с до следующего прохода…", s)
        _nap(s)


if __name__ == "__main__":
    main()

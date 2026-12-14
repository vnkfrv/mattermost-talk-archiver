"""
db.py — SQLite: ЕДИНЫЙ ИСТОЧНИК ПРАВДЫ по записям (витрина + планировщик).

Таблицы:
  recordings   — по строке на запись: поля ТЗ (id/название/дата/участники/длительность/
                 статус) + флаги стадий пайплайна + планирование (done/next_due_at) +
                 путь к папке файлов (rec_dir, шардированный по дате).
  participant  — нормализованные участники (email индексирован) для быстрого поиска
                 записей пользователя без полного скана recordings.
  deleted_reply— ветки, куда бот уже ответил «видео уже удалено» (анти-дубль).
  admins       — администраторы бота.
  admin_requests — решения обычных админов о составе админов, ждущие периода охлаждения.
  admin_log    — журнал действий админов (кто что удалил/защитил/перезапустил).
  users, meta  — пользователи для old-records-уведомления и служебные флаги фаз.

ПЛАНИРОВАНИЕ. Демон не обходит файловую систему: он берёт из БД только записи,
которым пора работать — `due_records()` (WHERE done=0 AND next_due_at<=now, по индексу).
После обработки записи пайплайн проставляет done/next_due_at: либо «сделать нечего»
(done=1), либо «следующее действие в момент T» (next_due_at=T — постаревшее для удаления
видео, срок удаления, срок очистки текстов). Внешние действия бота (protected/ручное
удаление) вызывают wake() -> запись снова попадёт в выборку.

В папке записи (rec_dir) лежат только выходные файлы (<key>_ASR.md, <key>_LLM.md,
<key>_short.md) — состояние пайплайна целиком в БД.
"""

import functools
import json
import logging
import os
import sqlite3
import threading
from datetime import datetime, timedelta, timezone

import statuses

log = logging.getLogger("db")

# Одно соединение может использоваться из нескольких потоков (Flask-хендлеры бота +
# фоновые потоки доставки). check_same_thread=False + сериализация локом.
_LOCK = threading.RLock()

_SCHEMA = """
CREATE TABLE IF NOT EXISTS recordings (
    recording_key       TEXT PRIMARY KEY,
    title               TEXT,
    created_date        TEXT,
    duration_sec        INTEGER,
    participants        TEXT,          -- JSON: [{"name":..., "email":...}]
    status              TEXT,          -- код статуса: NEW, SAVED, FAILED_LLM… (statuses.py)
    rec_dir             TEXT,          -- папка файлов (шард по дате: base/YYYY/MM/<key>)
    full_path           TEXT,
    short_path          TEXT,
    -- флаги стадий пайплайна
    transcribed         INTEGER DEFAULT 0,
    improved            INTEGER DEFAULT 0,
    summarized          INTEGER DEFAULT 0,
    saved_to_db         INTEGER DEFAULT 0,
    messages_sent       INTEGER DEFAULT 0,
    deleted             INTEGER DEFAULT 0,
    text_cleaned        INTEGER DEFAULT 0,
    no_audio            INTEGER DEFAULT 0,
    no_channels         INTEGER DEFAULT 0,   -- нет дорожек по спикерам: распознана сведённая
    delete_simulated    INTEGER DEFAULT 0,
    protected           INTEGER DEFAULT 0,   -- админ: «хранить в Толке навсегда»
    protected_by        TEXT,                -- кто из админов запретил удаление
    kept_forever        INTEGER DEFAULT 0,   -- Толк запрещает удалять (DELETE_PROTECTION)
    can_be_removed      INTEGER DEFAULT 0,
    -- расписание/тайминги
    delete_scheduled_at TEXT,
    deleted_at          TEXT,
    deleted_by          TEXT,          -- кто удалил видео: '@ник' админа | auto | short | external
    text_delete_at      TEXT,
    notified_usernames  TEXT,          -- JSON: кому уже отправили ЛС в Tag (анти-дубль)
    notified_mail       TEXT,          -- JSON: кому уже ушло письмо (анти-дубль)
    unreachable         TEXT,          -- JSON: кого так и не удалось уведомить об удалении
    last_error          TEXT,
    -- лестница повторов упавшей стадии (см. pipeline)
    error_since         TEXT,                -- первая ошибка стадии: от неё считаются повторы
    fail_stage          TEXT,                -- какая стадия падает (transcribe/improve/…)
    fail_count          INTEGER DEFAULT 0,   -- сколько раз подряд она упала
    needs_admin         INTEGER DEFAULT 0,   -- повторы исчерпаны: ждёт админа (FAILED_…)
    hold_notified       INTEGER DEFAULT 0,   -- запись уже вошла в суточную сводку админам
    done                INTEGER DEFAULT 0,   -- 1 = делать больше нечего
    next_due_at         TEXT,          -- когда запись снова требует внимания (ISO)
    updated_at          TEXT
);
CREATE INDEX IF NOT EXISTS idx_recordings_sched ON recordings(done, next_due_at);

CREATE TABLE IF NOT EXISTS participant (
    recording_key TEXT NOT NULL,
    email         TEXT NOT NULL,
    name          TEXT,
    PRIMARY KEY (recording_key, email)
);
CREATE INDEX IF NOT EXISTS idx_participant_email ON participant(email);

CREATE TABLE IF NOT EXISTS deleted_reply (
    root_id    TEXT PRIMARY KEY,
    replied_at TEXT
);

CREATE TABLE IF NOT EXISTS admins (
    username  TEXT PRIMARY KEY,
    added_by  TEXT,
    added_at  TEXT,
    user_id   TEXT          -- учётка Tag, за которой закреплены права (ник можно сменить)
);

-- Журнал действий админов: удаление видео, запрет/разрешение удаления, перезапуск
-- остановленных записей, выдача прав, скачивание чужих расшифровок.
CREATE TABLE IF NOT EXISTS admin_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    at            TEXT,
    username      TEXT,
    action        TEXT,
    recording_key TEXT,
    details       TEXT
);

-- Решения об изменении состава админов, поданные обычными админами: вступают в силу не
-- сразу, а в effective_at (период охлаждения); до этого суперадмин может заблокировать,
-- а подавший — отозвать. Суперадмин (meta.superadmin) меняет состав сразу, мимо этой таблицы.
CREATE TABLE IF NOT EXISTS admin_requests (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    kind         TEXT NOT NULL,                     -- add | remove
    target       TEXT NOT NULL,                     -- кого добавляют/убирают
    requested_by TEXT NOT NULL,
    requested_at TEXT NOT NULL,
    effective_at TEXT NOT NULL,                     -- когда решение вступит в силу
    status       TEXT NOT NULL DEFAULT 'pending',   -- pending | applied | blocked | withdrawn | cancelled
    resolved_by  TEXT,
    resolved_at  TEXT,
    note         TEXT
);

-- Запросы участников «Повторить расшифровку» (кнопка в карточке записи). Бот заводит запрос,
-- демон делает расшифровку заново сразу, вне рабочих окон (started_at/done_at, ok, message),
-- бот присылает человеку итог в ту же ветку (delivered_at).
CREATE TABLE IF NOT EXISTS redo_requests (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    recording_key TEXT NOT NULL,
    user_id       TEXT NOT NULL,                    -- id пользователя в Tag (кому прислать итог)
    channel_id    TEXT NOT NULL,                    -- его личка с ботом
    root_id       TEXT,                             -- ветка, где нажата кнопка
    requested_at  TEXT NOT NULL,
    started_at    TEXT,
    done_at       TEXT,
    ok            INTEGER,                          -- 1 — расшифровано заново
    message       TEXT,                             -- итог для человека
    delivered_at  TEXT
);
CREATE INDEX IF NOT EXISTS idx_redo_open ON redo_requests(done_at, started_at);

-- Пользователи (участники конференций) как отдельная сущность (не привязка к записи).
--   id    — локальный автоинкремент; login — идентификатор из Толка (username = тело почты до @).
--   notified_of_old_records_tag / _mail — булевы флаги (0/1): уведомлён ли пользователь
--   о старых записях по каждому каналу (раздельно, т.к. каналы независимы и у почты лимиты).
CREATE TABLE IF NOT EXISTS users (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    login       TEXT UNIQUE,
    email       TEXT UNIQUE,
    first_name  TEXT,
    last_name   TEXT,
    notified_of_old_records_tag  INTEGER NOT NULL DEFAULT 0,
    notified_of_old_records_mail INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT,
    updated_at  TEXT
);
CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);

-- Массовые действия по кнопке суперадмина (campaigns.py): единоразовая рассылка о старых
-- записях (old_records_mail) и первая волна удаления старых видео (backlog_delete).
--   state: waiting (ждёт срока) -> ready (ждёт кнопки) -> running <-> paused -> done.
--   Счётчики рассылки: ok — доставлено в Tag, mail_ok — писем, people — получили хоть одно,
--   unreachable — нет в Tag / учётка отключена / нет почты, skipped — репетиция: не из списка.
--   cursor — id последнего пользователя основного прохода (продолжение после перезапуска).
--   progress — JSON [{"channel", "post"}]: сообщения хода (их обновляет бот).
--   heartbeat — когда демон последний раз отметился, ведя кампанию.
CREATE TABLE IF NOT EXISTS campaigns (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    kind         TEXT NOT NULL,
    state        TEXT NOT NULL,
    total        INTEGER NOT NULL DEFAULT 0,
    ok           INTEGER NOT NULL DEFAULT 0,
    mail_ok      INTEGER NOT NULL DEFAULT 0,
    people       INTEGER NOT NULL DEFAULT 0,
    unreachable  INTEGER NOT NULL DEFAULT 0,
    skipped      INTEGER NOT NULL DEFAULT 0,
    cursor       INTEGER NOT NULL DEFAULT 0,
    rehearsal    INTEGER NOT NULL DEFAULT 0,
    created_at   TEXT,
    ready_at     TEXT,
    reminded_at  TEXT,
    started_by   TEXT,
    started_at   TEXT,
    paused_at    TEXT,
    finished_at  TEXT,
    progress     TEXT,
    last_error   TEXT,
    heartbeat    TEXT
);

-- Почасовые счётчики каналов массовых действий (throttle): ok, refused (адресат недоступен),
-- limited (429), error. hour — час по UTC «ГГГГ-ММ-ДДTЧЧ». Для панели, сводок и утреннего отчёта.
CREATE TABLE IF NOT EXISTS ops_stats (
    hour     TEXT NOT NULL,
    channel  TEXT NOT NULL,
    ok       INTEGER NOT NULL DEFAULT 0,
    refused  INTEGER NOT NULL DEFAULT 0,
    limited  INTEGER NOT NULL DEFAULT 0,
    error    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (hour, channel)
);

-- Служебное key-value состояние демона (флаги фаз и т.п.).
--   old_records_all_notified — «все пользователи уведомлены о старых записях» (0/1).
--   old_records_notified_at  — ISO-момент, когда флаг стал 1 (старт grace-периода удаления).
--   superadmin               — ник суперадмина (может передать права другому админу).
--   superadmin_env           — значение ADMIN_USERNAME, уже учтённое ботом (см. admin.py).
CREATE TABLE IF NOT EXISTS meta (
    key    TEXT PRIMARY KEY,
    value  TEXT
);
"""

# Колонки, которые разрешено менять через update() (защита от произвольного SQL).
_UPDATABLE = {
    "title", "created_date", "duration_sec", "participants", "status", "rec_dir",
    "full_path", "short_path", "transcribed", "improved", "summarized", "saved_to_db",
    "messages_sent", "deleted", "text_cleaned", "no_audio", "no_channels", "delete_simulated",
    "protected", "protected_by", "kept_forever", "can_be_removed", "delete_scheduled_at",
    "deleted_at", "deleted_by", "text_delete_at", "notified_usernames", "notified_mail",
    "unreachable", "last_error", "error_since", "fail_stage", "fail_count", "needs_admin",
    "hold_notified", "done", "next_due_at", "wave",
}
_JSON_COLS = {"participants", "notified_usernames", "notified_mail", "unreachable"}

# Колонки, появившиеся после первой версии схемы: добиваются в существующую БД через ALTER.
_ADDED_COLUMNS = (
    ("error_since", "TEXT"),
    ("no_channels", "INTEGER DEFAULT 0"),
    ("protected_by", "TEXT"),
    ("kept_forever", "INTEGER DEFAULT 0"),
    ("deleted_by", "TEXT"),
    ("notified_mail", "TEXT"),
    ("unreachable", "TEXT"),
    ("fail_stage", "TEXT"),
    ("fail_count", "INTEGER DEFAULT 0"),
    ("needs_admin", "INTEGER DEFAULT 0"),
    ("hold_notified", "INTEGER DEFAULT 0"),
    ("wave", "INTEGER"),                  # кампания удаления (backlog_delete), в волну которой попала запись
)

# Колонки users для рассылки о старых записях (campaigns.py): попытки и срок повтора при сбоях,
# «нет в Tag / учётка отключена» (больше не пробуем), последняя ошибка.
_ADDED_USER_COLUMNS = (
    ("old_records_attempts", "INTEGER DEFAULT 0"),
    ("old_records_retry_at", "TEXT"),
    ("old_records_unreachable", "INTEGER DEFAULT 0"),
    ("old_records_error", "TEXT"),
    ("tag_status", "TEXT"),          # проверка в Tag до рассылки: active / inactive / missing / no_email
    ("tag_checked_at", "TEXT"),
)

# Видео ждёт удаления по графику (участники уведомлены, срок назначен, запретов нет).
_PENDING_DELETE = ("messages_sent=1 AND deleted=0 AND delete_simulated=0 AND protected=0 "
                   "AND kept_forever=0 AND needs_admin=0 AND delete_scheduled_at IS NOT NULL")


def _now():
    return datetime.now(timezone.utc).isoformat()


def _ulower(s):
    return s.lower() if isinstance(s, str) else s


def _like(text):
    """Шаблон LIKE «содержит text» в нижнем регистре (в паре с ulower() и ESCAPE '\\')."""
    t = str(text).lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{t}%"


def _norm_email(email):
    """Почта для сравнения: без пробелов по краям и строчными. Tag хранит почты в нижнем
    регистре, а Толк может отдать «Ivan.Petrov@Corp.ru» — это один и тот же человек."""
    return (email or "").strip().lower()


def _locked(fn):
    """Сериализовать доступ к БД между потоками (см. _LOCK выше).

    Если операция упала — ОТКАТЫВАЕМ транзакцию. sqlite3 сам этого не делает: после сбоя
    записи (например, «database is locked» по таймауту, пока пишет соседний процесс)
    транзакция остаётся открытой на общем соединении. Тогда оно держит блокировку записи
    для соседа либо «закрепляет» старый снимок данных — и все следующие записи этого
    процесса падают до перезапуска. Откат возвращает соединение в чистое состояние."""
    @functools.wraps(fn)
    def wrap(conn, *a, **kw):
        with _LOCK:
            try:
                return fn(conn, *a, **kw)
            except BaseException:
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
                raise
    return wrap


def connect(path):
    """Открыть (создав при необходимости) БД и гарантировать схему."""
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # LIKE/lower() в SQLite не знают регистра кириллицы — для поиска по названиям своя функция
    conn.create_function("ulower", 1, _ulower)
    conn.execute("PRAGMA journal_mode=WAL")   # демон и бот пишут в один файл из разных процессов
    conn.execute("PRAGMA busy_timeout=5000")  # ждать до 5с на блокировке
    conn.executescript(_SCHEMA)
    # мягкая миграция: добить новые колонки в существующую БД (не пересоздавая её)
    _add_columns(conn, "recordings", _ADDED_COLUMNS)
    _add_columns(conn, "admins", (("user_id", "TEXT"),))
    _add_columns(conn, "users", _ADDED_USER_COLUMNS)
    # волна удаления: записи ждут «припаркованными» (done=1), пул удаления берёт их по этому индексу
    conn.execute("DROP INDEX IF EXISTS idx_recordings_wave")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_recordings_wave_due ON recordings(wave, done, created_date)")
    conn.commit()
    return conn


def _add_columns(conn, table, columns):
    have = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
    for col, decl in columns:
        if col in have:
            continue
        try:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")
        except sqlite3.OperationalError as ex:
            # демон и бот стартуют вместе и мигрируют одну БД: колонку мог только что
            # добавить соседний процесс — это не ошибка
            if "duplicate column" not in str(ex).lower():
                raise


# ---- запись/чтение строки recordings --------------------------------------

@_locked
def enroll(conn, key, *, created_date, rec_dir, title=None, duration_sec=None,
           can_be_removed=None):
    """Завести запись (idempotent): создаётся строка со статусом NEW («до преобразования»),
    done=0, next_due_at=NULL (обработать при ближайшем тике). Файлы появятся позже."""
    conn.execute(
        "INSERT OR IGNORE INTO recordings (recording_key, created_date, rec_dir, title, "
        "duration_sec, can_be_removed, status, done, next_due_at, updated_at) "
        "VALUES (?,?,?,?,?,?,?,0,NULL,?)",
        (key, created_date, rec_dir, title, duration_sec,
         1 if can_be_removed else 0, statuses.NEW, _now()))
    conn.commit()


@_locked
def update(conn, key, **fields):
    """
    Обновить разрешённые колонки строки. bool -> 0/1; для participants/notified_usernames
    список сериализуется в JSON. При обновлении participants синхронизируется таблица
    participant (для индексного поиска).
    """
    parts_for_index = None
    sets, vals = [], []
    for k, v in fields.items():
        if k not in _UPDATABLE:
            raise ValueError(f"db.update: недопустимая колонка {k!r}")
        if k == "participants" and v is not None:
            parts_for_index = v
        if k in _JSON_COLS and v is not None and not isinstance(v, str):
            v = json.dumps(v, ensure_ascii=False)
        if isinstance(v, bool):
            v = int(v)
        sets.append(f"{k}=?")
        vals.append(v)
    sets.append("updated_at=?")
    vals.append(_now())
    conn.execute(f"UPDATE recordings SET {','.join(sets)} WHERE recording_key=?",
                 vals + [key])
    if parts_for_index is not None:
        # в индексе почта нормализована (см. _norm_email): ищем записи пользователя по ней
        conn.execute("DELETE FROM participant WHERE recording_key=?", (key,))
        conn.executemany(
            "INSERT OR IGNORE INTO participant (recording_key, email, name) VALUES (?,?,?)",
            [(key, _norm_email(p.get("email")), p.get("name"))
             for p in parts_for_index if _norm_email(p.get("email"))])
    conn.commit()


@_locked
def schedule(conn, key, plan):
    """Проставить записи done/next_due_at по её СВЕЖЕЙ строке — одной транзакцией записи.
    plan(row) -> (done, next_due_at). Демон ведёт запись минутами и часами, а бот за это время
    может её изменить (админ снял запрет удаления, удалил видео) и разбудить (wake). Расписание по
    строке, прочитанной в начале прохода, затёрло бы пробуждение: запись с уже снятым запретом
    получила бы done=1 и не уведомлялась бы и не удалялась никогда. BEGIN IMMEDIATE не даёт боту
    вклиниться между чтением и записью. Возвращает свежую строку с новым расписанием (или None)."""
    conn.execute("BEGIN IMMEDIATE")
    row = _row_to_dict(conn.execute("SELECT * FROM recordings WHERE recording_key=?",
                                    (key,)).fetchone())
    if row is None:
        conn.rollback()
        return None
    done, next_due = plan(row)
    conn.execute("UPDATE recordings SET done=?, next_due_at=?, updated_at=? WHERE recording_key=?",
                 (done, next_due, _now(), key))
    conn.commit()
    row["done"], row["next_due_at"] = done, next_due
    return row


@_locked
def wake(conn, key):
    """Пометить запись как требующую внимания (done=0, next_due_at=NULL). Зовут бот и
    админ-команды из ДРУГОГО процесса, чтобы демон переоценил запись на след. тике."""
    conn.execute("UPDATE recordings SET done=0, next_due_at=NULL, updated_at=? "
                 "WHERE recording_key=?", (_now(), key))
    conn.commit()


def _row_to_dict(row):
    if row is None:
        return None
    d = dict(row)
    for col in _JSON_COLS:
        d[col] = json.loads(d[col]) if d.get(col) else []
    return d


@_locked
def get(conn, key):
    row = conn.execute("SELECT * FROM recordings WHERE recording_key=?", (key,)).fetchone()
    return _row_to_dict(row)


@_locked
def exists(conn, key):
    return conn.execute("SELECT 1 FROM recordings WHERE recording_key=?",
                        (key,)).fetchone() is not None


@_locked
def max_created(conn):
    """Максимальная created_date среди заведённых записей — «водяной знак» подхвата
    (ISO8601 сортируется лексикографически). None, если БД пуста."""
    r = conn.execute("SELECT MAX(created_date) FROM recordings").fetchone()
    return r[0] if r and r[0] else None


def _phase_where(phase, llm_ok):
    """SQL-условие фазы записи — у каждой фазы свой пул воркеров (main._run_active):
    asr — расшифровка; llm — правка, выжимка, сохранение; notify — уведомление участников;
    delete — удаление видео и очистка текстов. Фазы не пересекаются, и каждая транскрибированная
    запись попадает ровно в одну из llm/notify/delete: запись, которой по флагам ничего не
    осталось (например, под запретом удаления), уходит в llm — там её проход только
    перепланирует. Работа LLM идёт раньше рассылки и удаления: пока у записи не готовы правка
    и выжимка (при включённом LLM), она в llm."""
    llm_work = "(saved_to_db=0" + (" OR improved=0 OR summarized=0)" if llm_ok else ")")
    notify = (f"(saved_to_db=1 AND messages_sent=0 AND deleted=0 AND protected=0 "
              f"AND kept_forever=0 AND NOT {llm_work})")
    delete = (f"(((messages_sent=1 AND deleted=0 AND delete_simulated=0) "
              f"OR (deleted=1 AND text_cleaned=0)) AND NOT {llm_work})")
    # видео волны удаления ждут, пока её кампанию не запустят (и стоят, пока она на паузе);
    # очистку текстов уже удалённых это не держит
    parked = ("(wave IS NOT NULL AND deleted=0 "
              "AND wave NOT IN (SELECT id FROM campaigns WHERE state='running'))")
    delete = f"({delete} AND NOT {parked})"
    if phase == "asr":
        return "transcribed=0 AND no_audio=0"
    if phase == "llm":
        # IFNULL: запись с NULL во флаге (не должно быть) не выпадет из всех фаз — её возьмёт llm;
        # запись волны, которая ждёт кампанию, не берёт никто — иначе llm-пул гонял бы её по кругу
        return (f"transcribed=1 AND NOT IFNULL({notify}, 0) AND NOT IFNULL({delete}, 0) "
                f"AND NOT IFNULL({parked}, 0)")
    if phase == "notify":
        return f"transcribed=1 AND {notify}"
    if phase == "delete":
        return f"transcribed=1 AND {delete}"
    raise ValueError(f"неизвестная фаза: {phase!r}")


PHASES = ("asr", "llm", "notify", "delete")


def _due_select(cols, where):
    """Записи, которым пора работать (done=0 и срок пуст или наступил), с условием where.
    Двумя частями (UNION ALL): «срок пуст» и «срок наступил» — так обе идут по индексу
    (done, next_due_at) диапазоном, а не перебором всех done=0 (среди них — десятки тысяч
    записей с удалённым видео, чей срок — очистка текстов через годы)."""
    return (f"SELECT {cols} FROM recordings WHERE done=0 AND next_due_at IS NULL AND {where} "
            f"UNION ALL SELECT {cols} FROM recordings WHERE done=0 AND next_due_at<=? AND {where}")


@_locked
def phase_count(conn, now_iso, phase, llm_ok=True):
    """Сколько записей этой фазы ждут работы прямо сейчас (очереди для админ-панели)."""
    sql = f"SELECT COUNT(*) FROM ({_due_select('1', _phase_where(phase, llm_ok))})"
    return conn.execute(sql, (now_iso,)).fetchone()[0]


@_locked
def due_records(conn, now_iso, limit=None, phase=None, llm_ok=True):
    """Записи, которым ПОРА работать (done=0 и срок наступил), от старых к новым — полными
    строками. Идёт по индексу (done, next_due_at) без скана файлов. limit — размер батча.
    phase — фаза (asr / llm / notify / delete, см. _phase_where): у каждой фазы свой запрос,
    иначе записи одной фазы вытесняли бы из батча записи другой и та «голодала» бы; None —
    любые. llm_ok — включён ли LLM (без него фаза llm — только сохранение)."""
    where = _phase_where(phase, llm_ok) if phase is not None else "1"
    sql = f"SELECT * FROM ({_due_select('*', where)}) ORDER BY created_date"
    params = [now_iso]
    if limit:
        sql += " LIMIT ?"
        params.append(int(limit))
    return [_row_to_dict(r) for r in conn.execute(sql, params).fetchall()]


def _for_email_where(email, query):
    where, params = "p.email = ?", [_norm_email(email)]
    if query:                                   # часть названия, без учёта регистра
        where += " AND ulower(r.title) LIKE ? ESCAPE '\\'"
        params.append(_like(query))
    return where, params


@_locked
def records_for_email(conn, email, limit=None, query=None):
    """Записи, где участвовал пользователь (по ИНДЕКСУ participant(email), без скана
    recordings), от НОВЫХ к старым — свежие нужны чаще. Для выпадающих списков: только
    ключ, название, дата и длительность. limit — не больше стольких записей; query —
    фильтр по части названия."""
    where, params = _for_email_where(email, query)
    sql = ("SELECT r.recording_key, r.title, r.created_date, r.duration_sec FROM recordings r "
           "JOIN participant p ON p.recording_key = r.recording_key "
           f"WHERE {where} ORDER BY r.created_date DESC")
    if limit:
        sql += " LIMIT ?"
        params.append(int(limit))
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


@_locked
def count_for_email(conn, email, query=None):
    """Сколько записей у пользователя (с тем же фильтром, что в records_for_email)."""
    where, params = _for_email_where(email, query)
    return conn.execute(
        "SELECT COUNT(*) FROM recordings r "
        f"JOIN participant p ON p.recording_key = r.recording_key WHERE {where}",
        params).fetchone()[0]


@_locked
def is_participant(conn, key, email):
    """Был ли пользователь (по почте, без учёта регистра) участником записи — проверка
    доступа перед выдачей файлов."""
    if not _norm_email(email):
        return False
    return conn.execute("SELECT 1 FROM participant WHERE recording_key=? AND email=?",
                        (key, _norm_email(email))).fetchone() is not None


def deleted_fields(by, retention_days, now=None):
    """Поля строки «видео удалено». by — кто удалил: '@ник' админа, 'auto' (демон по
    графику), 'short' (короче минимума) или 'external' (в Толке записи уже не было).
    retention_days=None -> тексты храним бессрочно: срок их очистки не назначаем."""
    now = now or datetime.now(timezone.utc)
    f = {"deleted": 1, "deleted_at": now.isoformat(), "deleted_by": by,
         "status": statuses.VIDEO_DELETED}
    if retention_days is not None:
        f["text_delete_at"] = (now + timedelta(days=retention_days)).isoformat()
    return f


DELETIONS_PAUSED = "deletions_paused"   # meta: «1» — админ остановил все удаления видео


def deletions_paused(conn):
    """Стоп-кран удалений включён (кнопкой админ-панели; переживает перезапуск)."""
    return get_meta(conn, DELETIONS_PAUSED) == "1"


def set_deletions_paused(conn, paused):
    set_meta(conn, DELETIONS_PAUSED, "1" if paused else "")


@_locked
def deleted_since(conn, since_iso, by=("auto", "short")):
    """Сколько видео демон удалил из Толка начиная с since_iso (для суточного предела
    DELETE_MAX_PER_DAY): по графику (auto) и коротких (short); «уже не было» и ручные — нет."""
    marks = ",".join("?" * len(by))
    return conn.execute(f"SELECT COUNT(*) FROM recordings WHERE deleted=1 AND deleted_by IN ({marks}) "
                        "AND deleted_at>=?", (*by, since_iso)).fetchone()[0]


@_locked
def short_retries(conn, now_iso):
    """Слишком короткие записи, которые не удалось удалить из Толка при подхвате и у
    которых подошёл срок очередной попытки (см. main._retry_short)."""
    rows = conn.execute(
        "SELECT * FROM recordings WHERE status=? AND done=1 AND deleted=0 AND kept_forever=0 "
        "AND fail_stage='delete' AND next_due_at IS NOT NULL AND next_due_at<=? "
        "ORDER BY next_due_at", (statuses.TOO_SHORT, now_iso)).fetchall()
    return [_row_to_dict(r) for r in rows]


# ---- «до решения админа»: записи, у которых исчерпаны повторы стадии --------

@_locked
def holds(conn, limit=None, only_unnotified=False):
    """Записи, остановленные «до решения админа» (сначала те, что стоят дольше всех).
    only_unnotified — только те, что ещё не вошли в суточную сводку админам."""
    sql = "SELECT * FROM recordings WHERE needs_admin=1"
    if only_unnotified:
        sql += " AND hold_notified=0"
    sql += " ORDER BY COALESCE(error_since, updated_at)"
    params = []
    if limit:
        sql += " LIMIT ?"
        params.append(int(limit))
    return [_row_to_dict(r) for r in conn.execute(sql, params).fetchall()]


@_locked
def hold_counts(conn):
    """Сколько записей стоит «до решения админа» по стадиям: {стадия: число}."""
    rows = conn.execute("SELECT COALESCE(fail_stage, '?'), COUNT(*) FROM recordings "
                        "WHERE needs_admin=1 GROUP BY 1 ORDER BY 2 DESC").fetchall()
    return {r[0]: r[1] for r in rows}


@_locked
def mark_holds_notified(conn, keys):
    conn.executemany("UPDATE recordings SET hold_notified=1 WHERE recording_key=?",
                     [(k,) for k in keys])
    conn.commit()


@_locked
def restart_holds(conn, key=None):
    """Вернуть в работу записи «до решения админа» (все или одну по ключу): сбросить
    счётчик повторов и ошибку, вернуть статус по флагам стадий. Флаги стадий не трогаем,
    поэтому демон продолжит с того этапа, на котором запись остановилась. Возвращает число
    перезапущенных записей."""
    sql, params = "SELECT * FROM recordings WHERE needs_admin=1", []
    if key:
        sql += " AND recording_key=?"
        params.append(key)
    rows = [_row_to_dict(r) for r in conn.execute(sql, params).fetchall()]
    now = _now()
    conn.executemany(
        "UPDATE recordings SET needs_admin=0, hold_notified=0, fail_stage=NULL, fail_count=0, "
        "last_error=NULL, error_since=NULL, done=0, next_due_at=NULL, status=?, updated_at=? "
        "WHERE recording_key=?",
        [(statuses.derive(r), now, r["recording_key"]) for r in rows])
    conn.commit()
    return len(rows)


# ---- выборки для админ-панели ----------------------------------------------

@_locked
def search_recordings(conn, q=None, who=None, limit=25):
    """Поиск записей для админа, от новых к старым. q — ID (целиком или начало) либо часть
    названия; who — участник (часть имени, ника или почты). Заданы оба — должны совпасть оба."""
    where, params = [], []
    if q:
        where.append("(recording_key = ? OR recording_key LIKE ? ESCAPE '\\' "
                     "OR ulower(title) LIKE ? ESCAPE '\\')")
        params += [q, _like(q)[1:], _like(q)]          # [1:] — без ведущего %: «начинается с»
    if who:
        where.append("ulower(participants) LIKE ? ESCAPE '\\'")
        params.append(_like(who))
    if not where:
        return []
    sql = (f"SELECT * FROM recordings WHERE {' AND '.join(where)} "
           "ORDER BY created_date DESC LIMIT ?")
    return [_row_to_dict(r) for r in conn.execute(sql, params + [int(limit)]).fetchall()]


@_locked
def upcoming_deletions(conn, limit=15):
    """Ближайшие удаления видео по графику (участники уведомлены, срок назначен)."""
    rows = conn.execute(f"SELECT * FROM recordings WHERE {_PENDING_DELETE} "
                        "ORDER BY delete_scheduled_at LIMIT ?", (int(limit),)).fetchall()
    return [_row_to_dict(r) for r in rows]


@_locked
def list_kept(conn, limit=25):
    """Видео, которые не будут удалены: защищены админом (remember) или запретом Толка."""
    rows = conn.execute("SELECT * FROM recordings WHERE (protected=1 OR kept_forever=1) "
                        "AND deleted=0 ORDER BY created_date DESC LIMIT ?",
                        (int(limit),)).fetchall()
    return [_row_to_dict(r) for r in rows]


@_locked
def stats(conn):
    """Сводка состояния архива для админ-панели (счётчики записей, пользователи, фаза)."""
    d = dict(conn.execute("""
        SELECT
          COUNT(*)                                                                    total,
          COALESCE(SUM(saved_to_db=1), 0)                                             saved,
          COALESCE(SUM(transcribed=0 AND no_audio=0 AND needs_admin=0 AND done=0), 0) wait_asr,
          COALESCE(SUM(transcribed=1 AND saved_to_db=0 AND needs_admin=0), 0)         wait_llm,
          COALESCE(SUM(needs_admin=1), 0)                                             hold,
          COALESCE(SUM(fail_count>0 AND needs_admin=0 AND done=0), 0)                 retrying,
          COALESCE(SUM(no_audio=1), 0)                                                no_audio,
          COALESCE(SUM(no_channels=1), 0)                                             no_channels,
          COALESCE(SUM(COALESCE(status,'')=?), 0)                                     too_short,
          COALESCE(SUM(protected=1 AND deleted=0), 0)                                 protected,
          COALESCE(SUM(kept_forever=1), 0)                                            kept_forever,
          COALESCE(SUM(deleted=1 AND COALESCE(status,'')!=?), 0)                      deleted,
          COALESCE(SUM(delete_simulated=1 AND deleted=0), 0)                          delete_sim,
          COALESCE(SUM(text_cleaned=1), 0)                                            text_cleaned,
          MAX(updated_at)                                                             last_update
        FROM recordings""", (statuses.TOO_SHORT, statuses.TOO_SHORT)).fetchone())
    r = conn.execute(f"SELECT COUNT(*), MIN(delete_scheduled_at) FROM recordings "
                     f"WHERE {_PENDING_DELETE}").fetchone()
    d["delete_pending"], d["next_delete_at"] = r[0], r[1]
    u = conn.execute("SELECT COUNT(*), COALESCE(SUM(notified_of_old_records_tag=1), 0), "
                     "COALESCE(SUM(notified_of_old_records_mail=1), 0) FROM users").fetchone()
    d["users"], d["users_tag"], d["users_mail"] = u[0], u[1], u[2]
    m = dict(conn.execute("SELECT key, value FROM meta").fetchall())
    d["old_records_flag"] = m.get("old_records_all_notified") == "1"
    d["old_records_at"] = m.get("old_records_notified_at")
    return d


# ---- анти-дубль ответа «видео уже удалено» --------------------------------

@_locked
def already_replied_deleted(conn, root_id):
    return conn.execute("SELECT 1 FROM deleted_reply WHERE root_id=?",
                        (root_id,)).fetchone() is not None


@_locked
def mark_replied_deleted(conn, root_id):
    conn.execute("INSERT OR IGNORE INTO deleted_reply (root_id, replied_at) VALUES (?,?)",
                 (root_id, _now()))
    conn.commit()


# ---- админы ----------------------------------------------------------------

@_locked
def add_admin(conn, username, added_by, user_id=None):
    """Добавить админа. user_id — его учётка в Tag (права закрепляются за ней); не известна —
    закрепится при первом его действии (см. bot._admin_name)."""
    conn.execute("INSERT OR IGNORE INTO admins (username, added_by, added_at, user_id) "
                 "VALUES (?,?,?,?)", (username, added_by, _now(), user_id or None))
    conn.commit()


@_locked
def admin_user_id(conn, username):
    """Учётка Tag, за которой закреплён админ username: None — он не админ; '' — ещё не
    закреплена (добавлен по нику из .env или прежней версией бота)."""
    r = conn.execute("SELECT user_id FROM admins WHERE username=?", (username,)).fetchone()
    return None if r is None else (r[0] or "")


@_locked
def admin_by_user_id(conn, user_id):
    """Ник, под которым в списке админов закреплена учётка Tag user_id (или None)."""
    r = conn.execute("SELECT username FROM admins WHERE user_id=?", (user_id,)).fetchone()
    return r[0] if r else None


@_locked
def bind_admin(conn, username, user_id):
    """Закрепить админа за учёткой Tag, если он ещё не закреплён. True — закрепили."""
    cur = conn.execute("UPDATE admins SET user_id=? WHERE username=? AND user_id IS NULL",
                       (user_id, username))
    conn.commit()
    return cur.rowcount == 1


@_locked
def admin_targets(conn):
    """Кому из админов писать: [(ник, учётка Tag или None)] — по учётке, если она известна
    (ник могли сменить и отдать другому человеку)."""
    return [(r[0], r[1]) for r in conn.execute(
        "SELECT username, user_id FROM admins ORDER BY added_at").fetchall()]


@_locked
def is_admin(conn, username):
    return conn.execute("SELECT 1 FROM admins WHERE username=?",
                        (username,)).fetchone() is not None


@_locked
def list_admins(conn):
    return [r[0] for r in conn.execute("SELECT username FROM admins ORDER BY added_at").fetchall()]


@_locked
def admins(conn):
    """Админы с подробностями (кто и когда добавил) — для админ-панели."""
    return [dict(r) for r in conn.execute(
        "SELECT username, added_by, added_at FROM admins ORDER BY added_at").fetchall()]


@_locked
def remove_admin(conn, username):
    cur = conn.execute("DELETE FROM admins WHERE username=?", (username,))
    conn.commit()
    return cur.rowcount


def superadmin(conn):
    """Ник суперадмина (или None, если он ещё не назначен)."""
    return get_meta(conn, "superadmin") or None


def set_superadmin(conn, username):
    set_meta(conn, "superadmin", username)


@_locked
def create_admin_request(conn, kind, target, by, effective_at):
    """Завести решение об админах с периодом охлаждения; возвращает его id."""
    cur = conn.execute(
        "INSERT INTO admin_requests (kind, target, requested_by, requested_at, effective_at) "
        "VALUES (?,?,?,?,?)", (kind, target, by, _now(), effective_at))
    conn.commit()
    return cur.lastrowid


@_locked
def admin_request(conn, req_id):
    r = conn.execute("SELECT * FROM admin_requests WHERE id=?", (req_id,)).fetchone()
    return dict(r) if r else None


@_locked
def backup_to(conn, path):
    """Целостная копия базы в файл path (средствами SQLite, вместе с изменениями из -wal)."""
    dst = sqlite3.connect(path)
    try:
        conn.backup(dst)
    finally:
        dst.close()


@_locked
def has_records(conn):
    """Есть ли в базе хоть одна запись."""
    return conn.execute("SELECT 1 FROM recordings LIMIT 1").fetchone() is not None


# ---- запросы «Повторить расшифровку» ------------------------------------------

# Запрос человека по записи, который «занимает» его единственную повторную расшифровку: ещё
# в работе либо удался. Неудачный (сбой, видео пропало) не считается — человек ничего не получил.
_REDO_TAKEN = "recording_key=? AND user_id=? AND (done_at IS NULL OR ok=1)"


@_locked
def redo_used(conn, key, user_id):
    """Заказывал ли человек повторную расшифровку этой записи (в работе или уже сделана)."""
    return conn.execute(f"SELECT 1 FROM redo_requests WHERE {_REDO_TAKEN}",
                        (key, user_id)).fetchone() is not None


@_locked
def add_redo_request(conn, key, user_id, channel_id, root_id, per_user_limit=3):
    """Завести запрос. Один человек — одна повторная расшифровка каждой записи. Возвращает
    (id, None) либо (None, причина отказа): 'dup' — его запрос по этой записи ещё в работе;
    'used' — уже сделана; 'many' — у человека уже per_user_limit незавершённых."""
    r = conn.execute(f"SELECT done_at FROM redo_requests WHERE {_REDO_TAKEN}",
                     (key, user_id)).fetchone()
    if r:
        return None, "dup" if r[0] is None else "used"
    n = conn.execute("SELECT COUNT(*) FROM redo_requests WHERE user_id=? AND done_at IS NULL",
                     (user_id,)).fetchone()[0]
    if n >= per_user_limit:
        return None, "many"
    cur = conn.execute(
        "INSERT INTO redo_requests (recording_key, user_id, channel_id, root_id, requested_at) "
        "VALUES (?,?,?,?,?)", (key, user_id, channel_id, root_id, _now()))
    conn.commit()
    return cur.lastrowid, None


@_locked
def redo_waiting(conn):
    """Запросы, которые демон ещё не начал (сначала давние)."""
    return [dict(r) for r in conn.execute(
        "SELECT * FROM redo_requests WHERE started_at IS NULL AND done_at IS NULL "
        "ORDER BY id").fetchall()]


@_locked
def redo_mark(conn, req_id, *, started=False, ok=None, message=None):
    """Отметить запрос: started=True — демон начал; ok задан — закончил с итогом message."""
    if started:
        conn.execute("UPDATE redo_requests SET started_at=? WHERE id=?", (_now(), req_id))
    if ok is not None:
        conn.execute("UPDATE redo_requests SET done_at=?, ok=?, message=? WHERE id=?",
                     (_now(), int(bool(ok)), message, req_id))
    conn.commit()


@_locked
def redo_unstarted_after_restart(conn):
    """Демон перезапустился: начатые, но не законченные запросы — снова в очередь."""
    cur = conn.execute("UPDATE redo_requests SET started_at=NULL "
                       "WHERE started_at IS NOT NULL AND done_at IS NULL")
    conn.commit()
    return cur.rowcount


@_locked
def redo_to_deliver(conn):
    """Законченные запросы, итог которых бот ещё не прислал человеку."""
    return [dict(r) for r in conn.execute(
        "SELECT * FROM redo_requests WHERE done_at IS NOT NULL AND delivered_at IS NULL "
        "ORDER BY id").fetchall()]


@_locked
def redo_delivered(conn, req_id):
    conn.execute("UPDATE redo_requests SET delivered_at=? WHERE id=?", (_now(), req_id))
    conn.commit()


@_locked
def admin_requests(conn, due_before=None):
    """Решения об админах, которые ещё ждут вступления в силу (сначала ближайшие по сроку).
    due_before — только те, чей срок уже наступил (ISO-момент «сейчас»)."""
    sql, params = "SELECT * FROM admin_requests WHERE status='pending'", []
    if due_before:
        sql += " AND effective_at<=?"
        params.append(due_before)
    return [dict(r) for r in conn.execute(sql + " ORDER BY effective_at, id", params).fetchall()]


@_locked
def resolve_admin_request(conn, req_id, status, by=None, note=None):
    """Закрыть решение (applied / blocked / withdrawn / cancelled), если оно ещё ждёт.
    True — закрыли мы; False — его уже закрыл кто-то другой (блокировка и срок могут
    совпасть по времени — исполняется только одно)."""
    cur = conn.execute(
        "UPDATE admin_requests SET status=?, resolved_by=?, resolved_at=?, note=? "
        "WHERE id=? AND status='pending'", (status, by, _now(), note, req_id))
    conn.commit()
    return cur.rowcount == 1


@_locked
def log_admin(conn, username, action, key=None, details=None):
    """Записать действие админа в журнал (admin_log) — и в лог процесса: кто удалил видео
    или поменял состав админов, должно быть видно и там."""
    conn.execute("INSERT INTO admin_log (at, username, action, recording_key, details) "
                 "VALUES (?,?,?,?,?)", (_now(), username, action, key, details))
    conn.commit()
    log.info("журнал админов: @%s — %s%s%s", username, action,
             f" [{key}]" if key else "", f" ({details})" if details else "")


@_locked
def admin_log(conn, limit=20):
    """Последние действия админов, от новых к старым."""
    return [dict(r) for r in conn.execute(
        "SELECT * FROM admin_log ORDER BY id DESC LIMIT ?", (int(limit),)).fetchall()]


# ---- пользователи (таблица users) ------------------------------------------

@_locked
def upsert_user(conn, *, login, email=None, first_name=None, last_name=None):
    """Создать/обновить пользователя по login (идемпотентно). Флаг notified_of_old_records
    при обновлении НЕ трогаем. COALESCE — не затираем существующие поля, если пришло None.
    Возвращает id пользователя."""
    now = _now()
    conn.execute(
        "INSERT INTO users (login, email, first_name, last_name, created_at, updated_at) "
        "VALUES (?,?,?,?,?,?) "
        "ON CONFLICT(login) DO UPDATE SET "
        "  email=COALESCE(excluded.email, users.email), "
        "  first_name=COALESCE(excluded.first_name, users.first_name), "
        "  last_name=COALESCE(excluded.last_name, users.last_name), "
        "  updated_at=excluded.updated_at",
        (login, email, first_name, last_name, now, now))
    conn.commit()
    r = conn.execute("SELECT id FROM users WHERE login=?", (login,)).fetchone()
    return r[0] if r else None


@_locked
def get_user(conn, login):
    """Пользователь по login (или None)."""
    r = conn.execute("SELECT * FROM users WHERE login=?", (login,)).fetchone()
    return dict(r) if r else None


@_locked
def get_user_by_email(conn, email):
    """Пользователь по email (или None)."""
    r = conn.execute("SELECT * FROM users WHERE email=?", (email,)).fetchone()
    return dict(r) if r else None


@_locked
def set_notified_of_old_records(conn, login, *, tag=None, mail=None):
    """Проставить/снять флаги уведомления о старых записях. tag/mail — True/False/None
    (None = не трогать этот канал)."""
    sets, params = [], []
    if tag is not None:
        sets.append("notified_of_old_records_tag=?"); params.append(1 if tag else 0)
    if mail is not None:
        sets.append("notified_of_old_records_mail=?"); params.append(1 if mail else 0)
    if not sets:
        return
    sets.append("updated_at=?"); params.append(_now())
    params.append(login)
    conn.execute(f"UPDATE users SET {', '.join(sets)} WHERE login=?", params)
    conn.commit()


@_locked
def list_users_pending(conn, *, need_tag, need_mail):
    """Пользователи, которым ещё НЕ отправлено old-records-уведомление хотя бы по одному
    ТРЕБУЕМОМУ каналу (need_tag/need_mail — включён ли канал). Если ни один канал не
    требуется — пустой список (слать некуда)."""
    conds = []
    if need_tag:
        conds.append("notified_of_old_records_tag=0")
    if need_mail:
        conds.append("notified_of_old_records_mail=0")
    if not conds:
        return []
    rows = conn.execute(
        f"SELECT * FROM users WHERE {' OR '.join(conds)} ORDER BY id").fetchall()
    return [dict(r) for r in rows]


@_locked
def all_users_notified(conn, *, need_tag, need_mail):
    """True, если по всем ТРЕБУЕМЫМ каналам уведомлены все пользователи (и юзеры вообще
    есть). Если ни один канал не требуется — считаем False (рассылать нечем)."""
    if not (need_tag or need_mail):
        return False
    if conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0:
        return False
    conds = []
    if need_tag:
        conds.append("notified_of_old_records_tag=0")
    if need_mail:
        conds.append("notified_of_old_records_mail=0")
    pending = conn.execute(
        f"SELECT COUNT(*) FROM users WHERE {' OR '.join(conds)}").fetchone()[0]
    return pending == 0


@_locked
def list_users(conn):
    """Все пользователи (list[dict])."""
    return [dict(r) for r in conn.execute("SELECT * FROM users ORDER BY id").fetchall()]


@_locked
def users_notified_count(conn):
    """Скольким пользователям old-records-уведомление доставлено хотя бы по одному каналу."""
    return conn.execute("SELECT COUNT(*) FROM users WHERE notified_of_old_records_tag=1 "
                        "OR notified_of_old_records_mail=1").fetchone()[0]


# ---- служебное состояние (таблица meta) ------------------------------------

@_locked
def get_meta(conn, key, default=None):
    r = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return r[0] if r else default


@_locked
def set_meta(conn, key, value):
    conn.execute("INSERT INTO meta (key, value) VALUES (?,?) "
                 "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                 (key, str(value)))
    conn.commit()


def mark_backlog_for_deletion(conn, cutoff_iso, delete_at_iso, wave=None, batch=1000):
    """Конец рассылки о старых записях: пометить ВСЕ старые (created<cutoff) сохранённые записи
    как уже уведомлённые (messages_sent=1, статус NOTIFIED — единоразовая рассылка их покрыла),
    назначить срок удаления видео и номер волны (wave — кампания удаления). Записи волны
    «припаркованы» (done=1): общий планировщик их не видит — иначе десятки тысяч записей, которым
    разом «пора», он перебирал бы на каждом круге; пока кампания идёт, их берёт пул удаления
    (wave_due). Защищённые (remember), «сохранённые бессрочно», ждущие решения админа и уже
    удалённые не трогаем. Пачками по batch с коммитом: десятки тысяч строк одним UPDATE
    держали бы базу, и бот ловил бы «database is locked». Возвращает число помеченных."""
    total, last = 0, 0
    while True:
        with _LOCK:
            try:
                ids = [r[0] for r in conn.execute(
                    "SELECT rowid FROM recordings WHERE rowid>? AND created_date < ? AND saved_to_db=1 "
                    "AND messages_sent=0 AND deleted=0 AND protected=0 AND kept_forever=0 "
                    "AND needs_admin=0 ORDER BY rowid LIMIT ?", (last, cutoff_iso, int(batch)))]
                if ids:
                    marks = ",".join("?" * len(ids))
                    conn.execute(
                        "UPDATE recordings SET messages_sent=1, status=?, delete_scheduled_at=?, "
                        f"done=1, next_due_at=NULL, wave=?, updated_at=? WHERE rowid IN ({marks})",
                        (statuses.NOTIFIED, delete_at_iso, wave, _now(), *ids))
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        total += len(ids)
        if len(ids) < batch:
            return total
        last = ids[-1]


# ---- массовые действия: кампании (логика — campaigns.py) ---------------------

_CAMPAIGN_FIELDS = {"state", "total", "ok", "mail_ok", "people", "unreachable", "skipped",
                    "cursor", "rehearsal", "ready_at", "reminded_at", "started_by", "started_at",
                    "paused_at", "finished_at", "progress", "last_error", "heartbeat"}


@_locked
def campaign_create(conn, kind, state, total=0, rehearsal=False, ready_at=None):
    now = _now()
    cur = conn.execute(
        "INSERT INTO campaigns (kind, state, total, rehearsal, created_at, ready_at) "
        "VALUES (?,?,?,?,?,?)", (kind, state, int(total), int(bool(rehearsal)), now,
                                 ready_at or (now if state == "ready" else None)))
    conn.commit()
    return cur.lastrowid


@_locked
def campaign(conn, campaign_id):
    r = conn.execute("SELECT * FROM campaigns WHERE id=?", (campaign_id,)).fetchone()
    return dict(r) if r else None


@_locked
def campaign_last(conn, kind):
    """Последняя кампания этого вида (любого состояния) или None."""
    r = conn.execute("SELECT * FROM campaigns WHERE kind=? ORDER BY id DESC LIMIT 1",
                     (kind,)).fetchone()
    return dict(r) if r else None


@_locked
def campaigns_open(conn):
    """Кампании, которые ещё не окончены, — от старых к новым."""
    return [dict(r) for r in conn.execute(
        "SELECT * FROM campaigns WHERE state!='done' ORDER BY id").fetchall()]


@_locked
def campaigns_recent(conn, limit=5):
    return [dict(r) for r in conn.execute(
        "SELECT * FROM campaigns ORDER BY id DESC LIMIT ?", (int(limit),)).fetchall()]


@_locked
def campaign_update(conn, campaign_id, expect_state=None, **fields):
    """Изменить поля кампании. expect_state — только если она сейчас в этом состоянии (кнопка
    не перезапишет то, что успел сделать демон): False — состояние уже другое."""
    bad = set(fields) - _CAMPAIGN_FIELDS
    if bad:
        raise ValueError(f"нельзя менять поля кампании: {sorted(bad)}")
    sql = "UPDATE campaigns SET " + ", ".join(f"{k}=?" for k in fields) + " WHERE id=?"
    params = [*fields.values(), campaign_id]
    if expect_state is not None:
        sql += " AND state=?"
        params.append(expect_state)
    cur = conn.execute(sql, params)
    conn.commit()
    return cur.rowcount > 0


def _old_records_pending_where(need_tag, need_mail):
    conds = []
    if need_tag:
        conds.append("(notified_of_old_records_tag=0 AND IFNULL(old_records_unreachable, 0)=0)")
    if need_mail:
        conds.append("(notified_of_old_records_mail=0 AND IFNULL(email, '')!='')")
    return "(" + " OR ".join(conds or ["0"]) + ")"


@_locked
def set_tag_statuses(conn, rows):
    """Итоги проверки получателей в Tag: rows — [(статус, когда проверен, id пользователя)]."""
    try:
        conn.executemany("UPDATE users SET tag_status=?, tag_checked_at=? WHERE id=?", rows)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


@_locked
def users_overview(conn, *, need_tag, need_mail):
    """Получатели рассылки о старых записях для панели: всего, получат (ещё не уведомлены по
    нужным каналам), уже уведомлены, недоступны по прошлой попытке, и среди тех, кто получит, —
    итоги проверки в Tag (active / inactive / missing / no_email / не проверены)."""
    pend = _old_records_pending_where(need_tag, need_mail)
    r = conn.execute(
        "SELECT COUNT(*), "
        f"COALESCE(SUM({pend}), 0), "
        "COALESCE(SUM(notified_of_old_records_tag=1 OR notified_of_old_records_mail=1), 0), "
        "COALESCE(SUM(IFNULL(old_records_unreachable, 0)=1), 0), "
        f"COALESCE(SUM({pend} AND tag_status='active'), 0), "
        f"COALESCE(SUM({pend} AND tag_status='inactive'), 0), "
        f"COALESCE(SUM({pend} AND tag_status='missing'), 0), "
        f"COALESCE(SUM({pend} AND tag_status='no_email'), 0), "
        f"COALESCE(SUM({pend} AND tag_status IS NULL), 0) FROM users").fetchone()
    keys = ("total", "pending", "notified", "unreachable", "active", "inactive", "missing",
            "no_email", "unchecked")
    return dict(zip(keys, (int(v or 0) for v in r)))


@_locked
def backlog_overview(conn, cutoff_iso):
    """Записи старше порога (бэклог рассылки о старых записях) для панели: всего, тексты готовы,
    ещё обрабатываются, без звука, ждут решения админа, уйдут в волну удаления, под запретом
    (админа или Толка), уже удалены."""
    r = conn.execute(
        "SELECT COUNT(*), COALESCE(SUM(saved_to_db=1), 0), "
        "COALESCE(SUM(saved_to_db=0 AND no_audio=0 AND done=0), 0), "
        "COALESCE(SUM(no_audio=1), 0), COALESCE(SUM(needs_admin=1 AND deleted=0), 0), "
        "COALESCE(SUM(saved_to_db=1 AND messages_sent=0 AND deleted=0 AND protected=0 "
        "AND kept_forever=0 AND needs_admin=0), 0), "
        "COALESCE(SUM(deleted=0 AND (protected=1 OR kept_forever=1)), 0), "
        "COALESCE(SUM(deleted=1), 0) FROM recordings WHERE created_date < ?", (cutoff_iso,)).fetchone()
    keys = ("total", "saved", "processing", "no_audio", "held", "to_wave", "protected", "deleted")
    return dict(zip(keys, (int(v or 0) for v in r)))


@_locked
def users_after(conn, after_id, limit=500):
    """Пользователи по порядку id после after_id — порция основного прохода рассылки."""
    return [dict(r) for r in conn.execute(
        "SELECT * FROM users WHERE id>? ORDER BY id LIMIT ?", (int(after_id), int(limit))).fetchall()]


@_locked
def users_count(conn, after_id=0, *, need_tag=None, need_mail=None):
    """Сколько пользователей после after_id; need_tag/need_mail заданы — только тех, кому ещё
    нужно old-records-уведомление по этим каналам."""
    where = "id>?"
    if need_tag is not None or need_mail is not None:
        where += " AND " + _old_records_pending_where(need_tag, need_mail)
    return conn.execute(f"SELECT COUNT(*) FROM users WHERE {where}", (int(after_id),)).fetchone()[0]


@_locked
def users_retry_due(conn, now_iso, max_attempts, *, need_tag, need_mail, limit=500):
    """Пользователи, у которых рассылка сорвалась и подошёл срок повтора по лестнице."""
    return [dict(r) for r in conn.execute(
        "SELECT * FROM users WHERE old_records_attempts BETWEEN 1 AND ? "
        "AND old_records_retry_at IS NOT NULL AND old_records_retry_at<=? AND "
        + _old_records_pending_where(need_tag, need_mail) + " ORDER BY old_records_retry_at LIMIT ?",
        (int(max_attempts), now_iso, int(limit))).fetchall()]


@_locked
def users_retry_stats(conn, max_attempts, *, need_tag, need_mail):
    """(ждут повтора, ближайший срок повтора ISO или None, сдались после всей лестницы)."""
    pend = _old_records_pending_where(need_tag, need_mail)
    waiting, nxt = conn.execute(
        "SELECT COUNT(*), MIN(old_records_retry_at) FROM users WHERE old_records_attempts BETWEEN 1 "
        f"AND ? AND old_records_retry_at IS NOT NULL AND {pend}", (int(max_attempts),)).fetchone()
    gave_up = conn.execute(
        f"SELECT COUNT(*) FROM users WHERE old_records_attempts>0 AND old_records_retry_at IS NULL "
        f"AND {pend}").fetchone()[0]
    return waiting, nxt, gave_up


@_locked
def users_old_records_missed(conn, *, need_tag, need_mail, limit=20):
    """Кому рассылка о старых записях так и не дошла: нет в Tag / учётка отключена или сбой
    после всей лестницы — последние ошибки первыми (для итога и тревоги админам)."""
    pend = _old_records_pending_where(need_tag, need_mail)
    return [dict(r) for r in conn.execute(
        "SELECT * FROM users WHERE IFNULL(old_records_unreachable, 0)=1 OR "
        f"(old_records_attempts>0 AND old_records_retry_at IS NULL AND {pend}) "
        "ORDER BY updated_at DESC LIMIT ?", (int(limit),)).fetchall()]


@_locked
def users_reset_attempts(conn, *, need_tag, need_mail):
    """Сдавшихся (лестница пройдена) — снова в очередь: «▶ Продолжить» после поломки рассылки."""
    conn.execute("UPDATE users SET old_records_attempts=0, old_records_retry_at=NULL WHERE "
                 "old_records_attempts>0 AND " + _old_records_pending_where(need_tag, need_mail))
    conn.commit()


@_locked
def campaign_user_result(conn, campaign_id, login, *, user=None, counters=None, cursor=None):
    """Итог одного пользователя рассылки — одной транзакцией: его поля (user — dict колонок
    users) и счётчики кампании (counters — прибавки), курсор основного прохода и отметка
    демона. Упади процесс между отправкой и этой записью — см. поиск своей ЛС в campaigns.py."""
    try:
        if user:
            sets = ", ".join(f"{k}=?" for k in user)
            conn.execute(f"UPDATE users SET {sets}, updated_at=? WHERE login=?",
                         (*user.values(), _now(), login))
        adds = {k: int(v) for k, v in (counters or {}).items() if v}
        bad = set(adds) - {"ok", "mail_ok", "people", "unreachable", "skipped"}
        if bad:
            raise ValueError(f"нельзя прибавлять к полям кампании: {sorted(bad)}")
        sets = [f"{k}={k}+?" for k in adds] + ["heartbeat=?"]
        params = [*adds.values(), _now()]
        if cursor is not None:
            sets.append("cursor=MAX(cursor, ?)")
            params.append(int(cursor))
        conn.execute(f"UPDATE campaigns SET {', '.join(sets)} WHERE id=?", (*params, campaign_id))
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


@_locked
def wave_stats(conn, wave):
    """Ход волны удаления: всего, удалено демоном, уже не было в Толке, имитация, ждут
    решения админа (сбой после всей лестницы), сбой сейчас (идут повторы), осталось."""
    r = conn.execute(
        "SELECT COUNT(*), "
        "COALESCE(SUM(deleted=1 AND deleted_by='auto'), 0), "
        "COALESCE(SUM(deleted=1 AND deleted_by!='auto'), 0), "
        "COALESCE(SUM(deleted=0 AND delete_simulated=1), 0), "
        "COALESCE(SUM(deleted=0 AND needs_admin=1), 0), "
        "COALESCE(SUM(deleted=0 AND needs_admin=0 AND fail_stage='delete'), 0), "
        "COALESCE(SUM(deleted=0 AND delete_simulated=0 AND protected=0 AND kept_forever=0 "
        "AND needs_admin=0), 0) FROM recordings WHERE wave=?", (wave,)).fetchone()
    keys = ("total", "deleted", "external", "simulated", "held", "failing", "left")
    return dict(zip(keys, r))


@_locked
def revive_simulated(conn):
    """REAL_DELETE включили (0 -> 1): видео, чьё удаление при REAL_DELETE=0 только имитировалось,
    по-прежнему в Толке. Иначе их не удалили бы никогда: запись «всё сделала» (done=1), а пул
    удаления не берёт сымитированные. Срок давно наступил, участники уведомлены — удаление снова
    в очереди (с той же скоростью, пределом и стоп-краном):
      • обычные записи — в общий планировщик (пора);
      • записи волны — «припаркованы», а их окончившаяся кампания снова «готова»: удаление
        старых видео — снова по кнопке суперадмина;
      • короткие записи — в повторы удаления коротких (main._retry_short).
    Под запретом и ждущим админа только снимается метка имитации. Возвращает
    (обычных, волны, коротких)."""
    now = _now()
    try:
        ok = "protected=0 AND kept_forever=0 AND needs_admin=0"
        waves = [r[0] for r in conn.execute(
            "SELECT DISTINCT wave FROM recordings WHERE delete_simulated=1 AND deleted=0 "
            f"AND wave IS NOT NULL AND {ok}").fetchall()]
        plain = conn.execute(
            f"UPDATE recordings SET delete_simulated=0, done=0, next_due_at=?, updated_at=? "
            f"WHERE delete_simulated=1 AND deleted=0 AND wave IS NULL AND status!=? AND {ok}",
            (now, now, statuses.TOO_SHORT)).rowcount
        waved = conn.execute(
            f"UPDATE recordings SET delete_simulated=0, done=1, next_due_at=NULL, updated_at=? "
            f"WHERE delete_simulated=1 AND deleted=0 AND wave IS NOT NULL AND {ok}", (now,)).rowcount
        short = conn.execute(
            "UPDATE recordings SET delete_simulated=0, fail_stage='delete', fail_count=0, "
            "next_due_at=?, updated_at=? WHERE delete_simulated=1 AND deleted=0 AND status=? "
            "AND kept_forever=0", (now, now, statuses.TOO_SHORT)).rowcount
        conn.execute("UPDATE recordings SET delete_simulated=0 WHERE delete_simulated=1 AND deleted=0")
        for wave in waves:
            conn.execute("UPDATE campaigns SET state='ready', ready_at=?, reminded_at=NULL, "
                         "finished_at=NULL, started_at=NULL, started_by=NULL WHERE id=? "
                         "AND state='done'", (now, wave))
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return plain, waved, short


@_locked
def wave_due(conn, now_iso, limit):
    """Видео волн, чьи кампании идут, — пора удалять (срок наступил), от старых к новым. Записи
    волны «припаркованы» (done=1, см. mark_backlog_for_deletion), берутся по индексу
    (wave, done, created_date); запись, которую уже брали в работу (повтор после сбоя, предел,
    стоп-кран), живёт по общему планировщику (done=0) — её вернёт due_records."""
    out = []
    for (wave,) in conn.execute("SELECT id FROM campaigns WHERE kind='backlog_delete' "
                                "AND state='running' ORDER BY id").fetchall():
        out += [_row_to_dict(r) for r in conn.execute(
            "SELECT * FROM recordings WHERE wave=? AND done=1 AND deleted=0 AND delete_simulated=0 "
            "AND protected=0 AND kept_forever=0 AND needs_admin=0 AND saved_to_db=1 "
            "AND delete_scheduled_at<=? ORDER BY created_date LIMIT ?",
            (wave, now_iso, int(limit))).fetchall()]
    return sorted(out, key=lambda r: r.get("created_date") or "")[:int(limit)]


@_locked
def wave_sample(conn, wave, limit=10):
    """Первые записи волны — для выборочной проверки в Толке перед запуском удаления."""
    return [dict(r) for r in conn.execute(
        "SELECT recording_key, title, created_date FROM recordings WHERE wave=? AND deleted=0 "
        "ORDER BY created_date LIMIT ?", (wave, int(limit))).fetchall()]


@_locked
def wave_release(conn, wave):
    """Кампания удаления окончена: оставшиеся записи волны (под запретом, ждут админа) снова
    обычные — снимут запрет или перезапустят, и их удаление пойдёт по общему графику."""
    # сымитированные (REAL_DELETE=0) остаются в волне: включат REAL_DELETE — кампания откроется
    # снова (revive_simulated), и их удаление опять пойдёт по кнопке
    conn.execute("UPDATE recordings SET wave=NULL WHERE wave=? AND deleted=0 AND delete_simulated=0",
                 (wave,))
    conn.commit()


_OPS_KINDS = ("ok", "refused", "limited", "error")


@_locked
def ops_add(conn, hour, channel, deltas):
    """Прибавить к почасовым счётчикам канала (deltas — {ok, refused, limited, error})."""
    vals = [int(deltas.get(k) or 0) for k in _OPS_KINDS]
    if not any(vals):
        return
    try:
        conn.execute(
            "INSERT INTO ops_stats (hour, channel, ok, refused, limited, error) VALUES (?,?,?,?,?,?) "
            "ON CONFLICT(hour, channel) DO UPDATE SET ok=ok+excluded.ok, refused=refused+excluded.refused, "
            "limited=limited+excluded.limited, error=error+excluded.error", (hour, channel, *vals))
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


@_locked
def ops_sum(conn, since_hour):
    """Суммы счётчиков по каналам начиная с часа since_hour: {канал: {ok, refused, limited, error}}."""
    rows = conn.execute("SELECT channel, SUM(ok), SUM(refused), SUM(limited), SUM(error) FROM ops_stats "
                        "WHERE hour>=? GROUP BY channel", (since_hour,)).fetchall()
    return {r[0]: dict(zip(_OPS_KINDS, (int(v or 0) for v in r[1:]))) for r in rows}


@_locked
def ops_prune(conn, before_hour):
    conn.execute("DELETE FROM ops_stats WHERE hour<?", (before_hour,))
    conn.commit()


@_locked
def backlog_pending_count(conn, cutoff_iso):
    """Сколько записей СТАРШЕ порога (created_date < cutoff_iso) ещё НЕ доведены до конца
    бэкфилла: не сохранены в БД, не «нет аудио», не терминальны (done). 0 => бэклог
    старых записей полностью перелопачен (можно рассылать old-records-уведомление)."""
    r = conn.execute(
        "SELECT COUNT(*) FROM recordings WHERE created_date < ? "
        "AND saved_to_db=0 AND no_audio=0 AND done=0", (cutoff_iso,)).fetchone()
    return r[0]

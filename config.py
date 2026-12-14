"""
config.py — единая загрузка и ВАЛИДАЦИЯ конфигурации (читаем env один раз, на входе).

Обязательные переменные проверяем сразу (fail-fast с понятным списком). LLM —
необязателен: без ключа шаг «улучшения»/«выжимки» пропускается, демон вернётся к нему,
когда LLM появится.

Вместо единого MODE — ортогональные флаги (логика подхвата одинакова всегда: все
записи из API, от старых к новым; темп всегда задаётся рабочими окнами):
  REAL_DELETE  — 1: реально удаляем видео из Talk; 0: удаление ИМИТИРУЕМ (только лог).
  SEND_TO_TAG  — 1: реально шлём ЛС в Tag; 0: заглушка в лог.
  SEND_TO_MAIL — 1: дублируем уведомление на корпоративную почту; 0: не шлём.
«Сухой прогон» = все три флага в 0. Рабочие окна (TIME_*_ASR / TIME_*_LLM) ОБЯЗАТЕЛЬНЫ —
без них демон не стартует.

Массовые действия (рассылка участникам, удаление видео) — свои пулы, окна (не заданы — LLM-окно)
и скорости каналов Tag, почты и Толка (ChannelCfg), не зависящие от RECORD_WORKERS_ASR/LLM.
"""

import os
from dataclasses import dataclass, field
from datetime import timedelta

import texts
from talk_api import load_env, require_env

HERE = os.path.dirname(os.path.abspath(__file__))

# Задержки удаления по умолчанию (можно переопределить в .env).
_TEST_DELETE_DELAY_SEC = 3 * 60            # test: «через 3 минуты»
_PROD_DELETE_DELAY_SEC = 7 * 24 * 3600     # prod: «через неделю»

# Лестница повторов упавшей стадии (минуты ОТ ПЕРВОЙ ОШИБКИ): повторы через 5 мин, 30 мин,
# 180 мин и 23 ч после неё. Не помог и последний — «до решения админа» (см. pipeline).
_RETRY_DELAYS_MIN = (5, 30, 180, 23 * 60)


@dataclass
class MMCfg:
    """Настройки Tag/Mattermost. На Этапе A могут быть пустыми."""
    url: str = ""
    scheme: str = "https"
    port: int = 443
    bot_token: str = ""            # основной бот: уведомления участникам, скачивание расшифровок
    admin_bot_token: str = ""      # админ-бот: панель, команды, сводки (пусто -> всё в основном)
    bot_public_url: str = ""
    button_port: int = 8081
    button_secret: str = ""
    verify: bool = True


@dataclass(frozen=True)
class ChannelCfg:
    """Регулятор канала массовых действий — отправка в Tag, письма, удаление в Толке (см.
    throttle.py). Все времена — в секундах."""
    name: str               # tag / mail / talk_delete
    interval: float         # базовая пауза между запросами — она же предельная скорость
    interval_max: float     # потолок паузы, до которого канал замедляется при 429 и сбоях
    fail_streak: int        # столько сбоев подряд -> пауза канала
    pause_step: int         # пауза канала: шаг (1-я пауза — шаг, каждая неудачная проба — +шаг)
    pause_max: int          # потолок паузы канала


@dataclass
class Cfg:
    out_dir: str            # куда складывать папки записей (Transcripts/)
    db_path: str            # SQLite-файл витрины записей
    language: str           # язык распознавания
    delete_video_age_days: int  # видео старше N дней -> уведомить и удалить (по ТЗ — год)
    text_retention_days: int    # сколько хранить тексты после удаления видео; None -> НЕ удалять
    min_duration: int           # короче N секунд -> не транскрибируем, удаляем при подхвате
    retry_delays_sec: tuple     # лестница повторов упавшей стадии (сек от первой ошибки)
    admin_report_time: tuple    # (ч, м): когда слать админам суточную сводку об остановленных
    admin_change_delay_sec: int  # период охлаждения решений обычного админа о составе админов
    shrink_warn_pct: int        # LLM-версия короче ASR более чем на N% -> баннер в _LLM.md
    delete_delay_sec: int   # через сколько после рассылки удалять видео
    real_delete: bool       # REAL_DELETE=1 -> реально удалять видео; 0 -> имитация (лог)
    simulate_delete: bool   # = not real_delete (удаление только логируем, файл не трогаем)
    force_delete: bool      # удалять даже защищённые Толком (immutable)
    send_to_tag: bool       # реально слать ЛС в Tag (иначе notify — только лог)
    send_to_mail: bool      # дублировать уведомление участнику на корпоративную почту (SMTP)
    admin_username: str     # bootstrap-админ (заносится в таблицу admins при старте)
    asr_window: tuple       # окно транскрибации ((ч,м),(ч,м)) — ОБЯЗАТЕЛЬНО
    llm_window: tuple       # окно LLM-обработки (improve/summarize/…) — ОБЯЗАТЕЛЬНО
    record_workers_asr: int  # сколько записей одновременно на транскрибации (тяжёлое: файлы, ffmpeg)
    record_workers_llm: int  # сколько — на LLM-правке, выжимке и сохранении (лёгкое: ждёт ответа)
    disk_max_used_pct: int   # диск занят на столько % и больше -> новые расшифровки на паузе; 0 — без контроля
    ram_alert_pct: int       # ОЗУ ВМ занята на столько % и больше -> тревога суперадмину; 0 — без контроля
    redo_workers: int        # сколько повторных расшифровок по просьбе участников одновременно
    # --- массовые действия (прод): свои пулы, окна и скорости, не зависят от ASR/LLM ---
    notify_workers: int      # пул рассылки уведомлений участникам
    delete_workers: int      # пул удаления видео и очистки текстов
    notify_window: tuple     # окно рассылки; не задано -> LLM-окно
    delete_window: tuple     # окно удаления видео и очистки текстов; не задано -> LLM-окно
    tag_channel: ChannelCfg      # скорость отправки в Tag (общая на весь демон)
    mail_channel: ChannelCfg     # скорость писем
    delete_channel: ChannelCfg   # скорость удаления в Толке
    delete_max_per_day: int  # не больше стольких удалений видео в сутки; 0 — без предела
    delete_verify: bool      # после «удалено» убедиться, что видео в Толке нет
    tag_test_recipients: tuple   # репетиция: реально получают только эти ники; () — боевой режим
    progress_update_sec: int     # как часто бот обновляет сообщение хода кампании
    mm: MMCfg = field(default_factory=MMCfg)


def _load_mm(env):
    bot_token = (env.get("BOT_TOKEN") or "").strip()
    admin_token = (env.get("ADMIN_BOT_TOKEN") or "").strip()
    return MMCfg(
        url=env.get("URL", ""),
        scheme=env.get("SCHEME", "https"),
        port=_int(env, "PORT", 443, 1, 65535),
        bot_token=bot_token,
        # тот же токен, что у основного бота, — это НЕ второй бот: иначе одна учётка слушала
        # бы личку дважды и отвечала на каждое сообщение и меню, и панелью
        admin_bot_token="" if admin_token == bot_token else admin_token,
        bot_public_url=env.get("BOT_PUBLIC_URL", ""),
        button_port=_int(env, "BUTTON_PORT", 8081, 1, 65535),
        button_secret=env.get("BUTTON_SECRET", ""),
        verify=_flag(env, "MM_VERIFY_SSL", True),
    )


# ---- строгий разбор настроек -------------------------------------------------
# Опечатка в .env не должна молча превращаться в значение по умолчанию или, хуже, во
# «включено»: REAL_DELETE=off раньше читалось как 1 (реальное удаление), а MIN_DURATION без
# потолка удалял из Толка без расшифровки все записи короче заданного. Непонятное значение или
# значение вне разумных пределов — понятная ошибка на старте (демон и бот не запускаются).

_YES = ("1", "true", "yes", "on", "да")
_NO = ("0", "false", "no", "off", "нет")


def _bad(key, raw, expected):
    raise SystemExit(f"[!] {key}={raw!r}: {expected}. Исправь .env и повтори.")


def _flag(env, key, default):
    """Флаг 1/0 (true/false, yes/no, on/off, да/нет). Пусто -> default; иное — ошибка."""
    raw = str(env.get(key) or "").strip()
    if not raw:
        return default
    if raw.lower() in _YES:
        return True
    if raw.lower() in _NO:
        return False
    _bad(key, raw, "ожидается 1 или 0")


def _int(env, key, default, lo, hi):
    """Целое число в пределах [lo, hi]. Пусто -> default; не число или вне пределов — ошибка."""
    raw = str(env.get(key) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw) if len(raw) <= 12 else None
    except ValueError:
        value = None
    if value is None or not lo <= value <= hi:
        _bad(key, raw, f"ожидается целое число от {lo} до {hi}")
    return value


def _float(env, key, default, lo, hi):
    raw = str(env.get(key) or "").strip()
    if not raw:
        return default
    try:
        value = float(raw) if len(raw) <= 20 else None
    except ValueError:
        value = None
    if value is None or not lo <= value <= hi:      # nan и inf тоже сюда
        _bad(key, raw, f"ожидается число от {lo:g} до {hi:g}")
    return value


# Пределы: (по умолчанию, от, до). Сроки удаления — отдельно (см. load_cfg).
MIN_DURATION_MAX = 600              # короче — удаляется из Толка без расшифровки: больше 10 мин — опечатка
DELETE_DELAY_MIN_REAL = 3600        # при REAL_DELETE=1 участникам нужно время скачать видео
TEXT_RETENTION_MIN_DAYS = 30        # тексты — это и есть архив: стирать их сразу после видео нельзя


def _parse_hhmm(s):
    """'ЧЧ:ММ' -> (час, минута); None — если пусто. «24:00» понимаем как полночь (00:00).
    Некорректное время — ValueError: молча считать его «не заданным» нельзя, а час 24 или
    минута 60 позже уронили бы расчёт границ окна."""
    s = (s or "").strip()
    if not s:
        return None
    hh, mm = (int(x) for x in s.split(":"))     # не два числа через «:» -> ValueError
    if (hh, mm) == (24, 0):
        return 0, 0
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        raise ValueError(s)
    return hh, mm


def _time(env, key):
    """Время ЧЧ:ММ из env: None — если не задано; кривое значение — понятная ошибка на старте."""
    raw = (env.get(key) or "").strip()
    try:
        return _parse_hhmm(raw)
    except ValueError:
        raise SystemExit(f"[!] {key}={raw!r}: ожидается время в формате ЧЧ:ММ (от 00:00 до "
                         "23:59). Исправь .env и повтори.")


# ---- утилиты рабочих окон (используются и демоном, и пайплайном) -----------

def in_window(now_local, window):
    """now (local datetime) внутри окна window=((ч,м),(ч,м))? None -> всегда True.
    Окно может идти через полночь (напр. 22:00–06:00)."""
    if not window:
        return True
    (sh, sm), (eh, em) = window
    cur = now_local.hour * 60 + now_local.minute
    s, e = sh * 60 + sm, eh * 60 + em
    if s == e:
        return True
    if s < e:
        return s <= cur < e
    return cur >= s or cur < e


def next_open_local(now_local, window):
    """Ближайший момент ОТКРЫТИЯ окна (local datetime). None, если окна нет (всегда
    открыто) или оно уже открыто сейчас."""
    if not window or in_window(now_local, window):
        return None
    (sh, sm), _ = window
    t = now_local.replace(hour=sh, minute=sm, second=0, microsecond=0)
    if t <= now_local:
        t += timedelta(days=1)
    return t


def _window(env, prefix, fb_start, fb_end):
    """Окно из TIME_START_<prefix>/TIME_END_<prefix>, с фоллбэком на общие TIME_START/END."""
    s = _time(env, f"TIME_START_{prefix}") or fb_start
    e = _time(env, f"TIME_END_{prefix}") or fb_end
    return (s, e) if (s and e) else None


def _retry_delays(env):
    """Лестница повторов из RETRY_DELAYS_MIN («5,30,180,1380» — минуты от первой ошибки;
    можно дробные — удобно в тесте). Пусто -> значения по умолчанию; криво — ошибка."""
    raw = (env.get("RETRY_DELAYS_MIN") or "").strip()
    if not raw:
        return tuple(m * 60 for m in _RETRY_DELAYS_MIN)
    try:
        mins = [float(x) for x in raw.split(",") if x.strip()] if len(raw) <= 200 else []
    except ValueError:
        mins = []
    if not mins or not all(0 < m <= 7 * 24 * 60 for m in mins):    # nan тоже не пройдёт
        _bad("RETRY_DELAYS_MIN", raw, "ожидаются минуты через запятую, каждая от 0 до 10080")
    return tuple(sorted({max(1, int(m * 60)) for m in mins}))


def _own_window(env, prefix, fallback):
    """Окно стадии из TIME_START_<prefix>/TIME_END_<prefix>; оба пусты -> fallback (LLM-окно).
    Задана только одна граница — ошибка: молча работать в LLM-окне (например, рассылать
    ночью) вместо задуманного нельзя."""
    start, end = _time(env, f"TIME_START_{prefix}"), _time(env, f"TIME_END_{prefix}")
    if not start and not end:
        return fallback
    if not (start and end):
        key = f"TIME_END_{prefix}" if start else f"TIME_START_{prefix}"
        _bad(key, env.get(key) or "", f"задай обе границы окна TIME_START_{prefix} и "
             f"TIME_END_{prefix} (или обе оставь пустыми — тогда LLM-окно)")
    return start, end


def _limit(env, key, value, lo, hi):
    if not lo <= value <= hi:
        _bad(key, env.get(key) or str(value), f"ожидается целое число от {lo} до {hi}")
    return value


def _pace(env, key, key_max, default, default_max, lo, hi):
    """Базовая пауза канала и её потолок. Потолок не задан — не ниже базовой (поднял базовую
    выше потолка по умолчанию — потолок за ней); задан ниже базовой — ошибка."""
    base = _int(env, key, default, lo, hi)
    top = _int(env, key_max, None, lo, hi)
    if top is None:
        return base, max(default_max, base)
    if top < base:
        _bad(key_max, env.get(key_max), f"ожидается не меньше {key} ({base})")
    return base, top


# Ник в Tag (Mattermost): латиница в нижнем регистре, цифры, «.», «-», «_».
_NICK_CHARS = set("abcdefghijklmnopqrstuvwxyz0123456789._-")


def _nicks(env, key):
    """Ники через запятую (можно с «@» и в любом регистре). Пусто -> (). Ник с пробелом,
    «;» или кириллицей — ошибка: репетиция с опечаткой в списке разослала бы не тем."""
    raw = (env.get(key) or "").strip()
    if not raw:
        return ()
    nicks = []
    for part in raw.split(","):
        nick = part.strip().lstrip("@").lower()
        if not nick or len(nick) > 64 or not set(nick) <= _NICK_CHARS:
            _bad(key, raw, "ожидаются ники Tag через запятую (латиница, цифры, «.», «-», «_»)")
        if nick not in nicks:
            nicks.append(nick)
    return tuple(nicks)


def _channels(env):
    """Регуляторы трёх каналов массовых действий (см. ChannelCfg и throttle.py)."""
    streak = _int(env, "CHANNEL_FAIL_STREAK", 10, 3, 1000)
    step = _int(env, "CHANNEL_PAUSE_STEP_SEC", 60, 1, 3600)
    pause_max = _int(env, "CHANNEL_PAUSE_MAX_SEC", None, 1, 86400)
    if pause_max is None:
        pause_max = max(1800, step)
    _limit(env, "CHANNEL_PAUSE_MAX_SEC", pause_max, step, 86400)
    tag = _pace(env, "TAG_SEND_INTERVAL_MS", "TAG_SEND_INTERVAL_MAX_MS", 200, 5000, 20, 60000)
    mail = _pace(env, "MAIL_SEND_INTERVAL_MS", "MAIL_SEND_INTERVAL_MAX_MS", 1000, 30000, 20, 600000)
    talk = _pace(env, "TALK_DELETE_INTERVAL_SEC", "TALK_DELETE_INTERVAL_MAX_SEC", 10, 120, 1, 3600)

    def channel(name, pace, scale):
        return ChannelCfg(name=name, interval=pace[0] * scale, interval_max=pace[1] * scale,
                          fail_streak=streak, pause_step=step, pause_max=pause_max)

    return channel("tag", tag, 0.001), channel("mail", mail, 0.001), channel("talk_delete", talk, 1)


def _check_client_settings(env):
    """Настройки, которые читают сами клиенты ASR/LLM и лимитер (asr.py, llm.py, enrich.py,
    ratelimit.py), — проверяем здесь, на старте, чтобы опечатка не всплыла посреди ночи."""
    _int(env, "ASR_CHUNK_SEC", 600, 30, 3600)
    _int(env, "ASR_LLM_RPM", 30, 1, 100000)
    _int(env, "LLM_MAX_CHARS", 30000, 1000, 1000000)
    _int(env, "LLM_MAX_TOKENS", 8192, 0, 1000000)
    _float(env, "LLM_TEMPERATURE", 0.0, 0.0, 2.0)
    for key in ("TALK_VERIFY_SSL", "MAGNITGPT_VERIFY_SSL", "LLM_THINKING", "LOG_TRACEBACKS"):
        _flag(env, key, False)


def load_cfg():
    env = load_env()
    require_env(env, "TALK_BASE_URL", "TALK_API_TOKEN",
                "MAGNITGPT_API_KEY", "MAGNITGPT_BASE_URL", "MAGNITGPT_MODEL")
    _check_client_settings(env)
    bad_texts = texts.problems()
    if bad_texts:
        raise SystemExit("[!] Ошибка в texts.py (поправь подстановку и повтори):\n    "
                         + "\n    ".join(bad_texts))

    # REAL_DELETE=1 -> реально удаляем видео из Talk; 0 -> имитация (только лог).
    real_delete = _flag(env, "REAL_DELETE", False)

    default_delay = _PROD_DELETE_DELAY_SEC if real_delete else _TEST_DELETE_DELAY_SEC
    # DELETE_AFTER_NOTIFICATION (в секундах) — через сколько после ЛС удалять видео.
    # Фоллбэк на старое имя DELETE_DELAY_SEC; пусто/не задано -> дефолт (real=неделя / имит.=3мин).
    delay_key = "DELETE_AFTER_NOTIFICATION" if str(env.get("DELETE_AFTER_NOTIFICATION") or "").strip() \
        else "DELETE_DELAY_SEC"
    delete_delay_sec = _int(env, delay_key, default_delay, 0, 90 * 86400)
    if real_delete and delete_delay_sec < DELETE_DELAY_MIN_REAL:
        _bad(delay_key, str(delete_delay_sec), f"при REAL_DELETE=1 — не меньше {DELETE_DELAY_MIN_REAL} "
             "секунд: участникам нужно время, чтобы скачать видео")

    # TEXT_RETENTION_DAYS не задан (пусто) -> тексты НЕ удаляются никогда (None).
    text_retention_days = _int(env, "TEXT_RETENTION_DAYS", None, TEXT_RETENTION_MIN_DAYS, 36500)

    # Рабочие окна ОБЯЗАТЕЛЬНЫ. Фоллбэк — общие TIME_START/END. Если ни специфичные,
    # ни общие не заданы -> окно = None, и демон не стартует (fail-fast ниже).
    common = _time(env, "TIME_START"), _time(env, "TIME_END")
    asr_window = _window(env, "ASR", *common)
    llm_window = _window(env, "LLM", *common)
    # Воркеры — раздельно на фазы: транскрибация держит скачанный звук на диске и куски в
    # памяти, а LLM-воркер лишь ждёт ответа. Не заданы — обе из общего RECORD_WORKERS.
    workers = _int(env, "RECORD_WORKERS", 4, 1, 64)
    # Порог заполненности диска (%, как в df): скачанный для расшифровки звук лежит на диске,
    # и забитый диск роняет все попытки разом. 0 или 100 — контроль выключен.
    disk_max = _int(env, "DISK_MAX_USED_PCT", 90, 0, 100)
    ram_alert = _int(env, "RAM_ALERT_PCT", 80, 0, 100)    # то же для ОЗУ (только тревога)
    missing = [n for n, w in (("ASR", asr_window), ("LLM", llm_window)) if not w]
    if missing:
        raise SystemExit(
            "[!] Не заданы рабочие окна: " + ", ".join(missing) + ". Демон работает ТОЛЬКО "
            "по временным окнам — задай TIME_START_ASR/TIME_END_ASR и TIME_START_LLM/"
            "TIME_END_LLM (или общие TIME_START/TIME_END) в .env и повтори.")
    # Массовые действия — свои окна (рассылка днём, когда люди на работе); не заданы — LLM-окно.
    notify_window = _own_window(env, "NOTIFY", llm_window)
    delete_window = _own_window(env, "DELETE", llm_window)
    tag_channel, mail_channel, delete_channel = _channels(env)

    return Cfg(
        out_dir=os.path.join(HERE, "Transcripts"),
        db_path=env.get("DB_PATH") or os.path.join(HERE, "data", "recordings.db"),
        language=env.get("ASR_LANGUAGE", "ru"),
        # 0 или отрицательное значение сделало бы «старым» любое видео — удалялось бы всё
        delete_video_age_days=_int(env, "DELETE_VIDEO_AGE_DAYS", 365, 1, 3650),
        text_retention_days=text_retention_days,
        min_duration=_int(env, "MIN_DURATION", 60, 0, MIN_DURATION_MAX),
        retry_delays_sec=_retry_delays(env),
        admin_report_time=_time(env, "ADMIN_REPORT_TIME") or (9, 0),
        admin_change_delay_sec=int(_float(env, "ADMIN_CHANGE_DELAY_HOURS", 24.0, 0.0, 720.0) * 3600),
        shrink_warn_pct=_int(env, "LLM_SHRINK_WARN_PCT", 5, 0, 100),
        delete_delay_sec=delete_delay_sec,
        real_delete=real_delete,
        simulate_delete=not real_delete,
        force_delete=_flag(env, "FORCE_DELETE", False),
        # Каналы уведомления: реальная рассылка в Tag / на почту (иначе — заглушка в лог).
        send_to_tag=_flag(env, "SEND_TO_TAG", False),
        send_to_mail=_flag(env, "SEND_TO_MAIL", False),
        # ник в Tag — строчными и без «@»: именно так он приходит от Tag при проверке прав
        admin_username=(env.get("ADMIN_USERNAME") or "").strip().lstrip("@").lower(),
        asr_window=asr_window,
        llm_window=llm_window,
        record_workers_asr=_int(env, "RECORD_WORKERS_ASR", workers, 1, 64),
        record_workers_llm=_int(env, "RECORD_WORKERS_LLM", workers, 1, 64),
        disk_max_used_pct=disk_max if disk_max < 100 else 0,
        ram_alert_pct=ram_alert if ram_alert < 100 else 0,
        redo_workers=_int(env, "REDO_WORKERS", 2, 1, 16),
        notify_workers=_int(env, "NOTIFY_WORKERS", 1, 1, 8),
        delete_workers=_int(env, "DELETE_WORKERS", 1, 1, 4),
        notify_window=notify_window,
        delete_window=delete_window,
        tag_channel=tag_channel,
        mail_channel=mail_channel,
        delete_channel=delete_channel,
        delete_max_per_day=_int(env, "DELETE_MAX_PER_DAY", 0, 0, 1000000),
        delete_verify=_flag(env, "DELETE_VERIFY", True),
        tag_test_recipients=_nicks(env, "TAG_TEST_RECIPIENTS"),
        progress_update_sec=_int(env, "PROGRESS_UPDATE_SEC", 30, 10, 300),
        mm=_load_mm(env),
    )

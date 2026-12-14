"""
throttle.py — регуляторы каналов массовых действий: отправка в Tag, письма, удаление в Толке.

Канал — один объект на процесс, общий для всех потоков, которые им пользуются: сколько бы ни
было потоков рассылки или удаления, запросы идут не чаще его паузы. Канал сам замедляется, когда
сервис отвечает «слишком часто» или с ошибками, и встаёт на паузу при серии сбоев:

- пауза между запросами — базовая (`interval`); 429, сбой или таймаут — плюс базовая (200 → 400 →
  600 мс…), но не больше потолка (`interval_max`); `Retry-After` соблюдается для всех потоков;
  50 успехов подряд — минус базовая, но не ниже её;
- серия: `fail_streak` сбоев подряд или больше 20% сбоев среди последних 100 операций (когда их
  не меньше 20) — пауза канала на шаг (`pause_step`). По её окончании проходит одна проба:
  удалась — канал работает, счётчики с нуля; не удалась — пауза на шаг длиннее (1, 2, 3 мин…), но
  не больше `pause_max`. Остальные потоки ждут итога пробы;
- «адресата нет» и «учётка отключена» (`refused`) — не сбой канала: сервис ответил.

Как пользоваться — результат отмечать СРАЗУ после запроса, до записи в базу и прочего:

    with channel.slot() as op:      # ждёт очереди канала; при остановке демона — Stopped
        try:
            send()
        except UserUnavailable:
            op.refused()
            ...
        except Exception as ex:
            judge(op, ex)           # 429 — «слишком часто» с Retry-After, иначе сбой
            raise
        op.ok()

Исключение внутри `with` без отметки считается сбоем канала; выход без отметки и без исключения
(операцию не делали) счётчики не трогает. Тревоги — пауза канала, «снова работает», замедление в
4 раза и больше — уходят в `on_event(kind, info)`, текст для админов — `event_text(kind, info)`.
Состояние для бота и админ-панели — `snapshot()`.
"""

import logging
import threading
import time
from collections import deque
from datetime import datetime

import ratelimit
import texts

log = logging.getLogger("talk")

OK, REFUSED, LIMITED, ERROR = "ok", "refused", "limited", "error"

SHARE_WINDOW = 100       # доля сбоев считается по последним стольким операциям…
SHARE_MIN = 20           # …когда их набралось хотя бы столько
FAIL_SHARE = 0.2         # больше этой доли сбоев — пауза канала
SPEEDUP_AFTER = 50       # столько успехов подряд — пауза между запросами короче на базовую
SLOW_TIMES = 4           # замедлился во столько раз — тревога
WAIT_CHUNK = 1.0         # ожидание очереди — кусками: отметка сторожевому таймеру и флаг остановки


class Stopped(Exception):
    """Ожидание очереди канала прервано остановкой демона: операцию не начинать."""


def _short(error):
    if error is None:
        return ""
    if isinstance(error, BaseException):
        code = getattr(getattr(error, "response", None), "status_code", None)
        error = (f"HTTP {code}: " if code else "") + f"{type(error).__name__}: {error}"
    return " ".join(str(error).split())[:200]


def fmt_pace(sec):
    """Пауза для людей: «200 мс», «10 с», «2 мин», «1 мин 30 с»."""
    if sec < 1:
        return f"{round(sec * 1000)} мс"
    if sec < 60:
        return f"{sec:g} с"
    mins, rest = divmod(round(sec), 60)
    return f"{mins} мин" + (f" {rest} с" if rest else "")


class Ticket:
    """Слот канала на одну операцию: отметить её итог одним из методов ниже."""

    def __init__(self, channel, probe):
        self.channel = channel
        self.probe = probe          # пробная операция после паузы канала
        self.done = False

    def _mark(self, kind, **kw):
        if self.done:
            return
        self.done = True
        self.channel._report(self, kind, **kw)

    def ok(self):
        self._mark(OK)

    def refused(self):
        """Сервис ответил, но адресат недоступен (нет в Tag, учётка отключена) — не сбой канала."""
        self._mark(REFUSED)

    def limited(self, retry_after=None, error=None):
        """«Слишком часто» (429): retry_after — сколько секунд просит подождать сервис."""
        self._mark(LIMITED, retry_after=retry_after, error=error)

    def error(self, error=None):
        """Сбой: сеть, таймаут, 5xx, непонятный ответ."""
        self._mark(ERROR, error=error)

    def release(self):
        """Операцию не делали: слот отпускается без отметки (проба достанется следующему)."""
        if self.done:
            return
        self.done = True
        self.channel._release(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if not self.done:
            if exc is not None and not isinstance(exc, Stopped):
                self.error(exc)
            else:
                self.release()
        return False


class _FreeTicket(Ticket):
    """Слот без канала (разовые проходы, тесты): без очереди и без учёта."""

    def __init__(self):
        super().__init__(None, False)

    def _mark(self, kind, **kw):
        self.done = True

    def release(self):
        self.done = True


def slot(channel):
    """with throttle.slot(канал или None) as op: — без канала операция идёт сразу."""
    return channel.slot() if channel is not None else _FreeTicket()


def judge(op, ex):
    """Отметить неудачную операцию по исключению: ответ 429 — «слишком часто» (с паузой из
    Retry-After), всё остальное — сбой канала."""
    response = getattr(ex, "response", None)
    if getattr(response, "status_code", None) == 429:
        op.limited(ratelimit.retry_after(response), error=ex)
    else:
        op.error(ex)


class Channel:
    def __init__(self, cfg, *, stop=None, beat=None, on_event=None, clock=time.monotonic,
                 wall=time.time):
        """cfg — config.ChannelCfg; stop — threading.Event остановки демона; beat — отметка
        сторожевому таймеру (зовётся, пока поток ждёт очереди); on_event(kind, info) — тревоги;
        clock/wall — монотонные и настенные часы (подменяются в тестах)."""
        self.cfg = cfg
        self.name = cfg.name
        self._stop = stop
        self._beat = beat
        self._on_event = on_event
        self._clock = clock
        self._wall = wall
        self._cond = threading.Condition()
        self.interval = cfg.interval          # текущая пауза между запросами
        self._next_at = 0.0                   # раньше этого момента (clock) слот не выдаём
        self._paused_until = None             # пауза канала: до какого момента (clock)
        self._pause_len = 0                   # длина текущей паузы канала, с
        self._probing = False                 # проба после паузы выдана, ждём её итога
        self._why = ""                        # почему канал встал на паузу
        self._down_since = None               # когда начался эпизод паузы (wall)
        self._streak = 0                      # сбоев подряд
        self._ok_run = 0                      # успехов подряд (для возврата скорости)
        self._recent = deque(maxlen=SHARE_WINDOW)   # последние операции: True — сбой
        self._slow = False                    # тревога о замедлении уже ушла
        self.last_error = ""
        self.totals = {OK: 0, REFUSED: 0, LIMITED: 0, ERROR: 0}

    # ---- выдача слотов ---------------------------------------------------------------------

    def _try(self, now):
        """Под замком: слот сейчас -> (0, проба ли); иначе -> (сколько ждать, False)."""
        if self._probing:
            return WAIT_CHUNK, False              # идёт проба — ждём её итога (_report разбудит)
        probe = False
        if self._paused_until is not None:
            if now < self._paused_until:
                return self._paused_until - now, False
            probe = True                          # пауза кончилась — первая операция будет пробой
        if now < self._next_at:
            return self._next_at - now, False
        self._next_at = now + self.interval
        self._probing = probe
        return 0.0, probe

    def try_acquire(self):
        """Слот без ожидания: Ticket или None (очередь канала ещё не подошла)."""
        with self._cond:
            wait, probe = self._try(self._clock())
            return Ticket(self, probe) if wait <= 0 else None

    def acquire(self):
        """Дождаться очереди канала -> Ticket. Остановка демона (stop) — исключение Stopped."""
        with self._cond:
            while True:
                if self._stop is not None and self._stop.is_set():
                    raise Stopped(self.name)
                wait, probe = self._try(self._clock())
                if wait <= 0:
                    return Ticket(self, probe)
                self._cond.wait(min(wait, WAIT_CHUNK))
                if self._beat is not None:
                    self._beat()

    slot = acquire          # with channel.slot() as op: …

    def wake(self):
        """Разбудить ждущие потоки (например, после установки флага остановки)."""
        with self._cond:
            self._cond.notify_all()

    # ---- итоги операций --------------------------------------------------------------------

    def _release(self, ticket):
        with self._cond:
            if ticket.probe:
                self._probing = False
                self._cond.notify_all()

    def _tripped(self):
        if self._streak >= self.cfg.fail_streak:
            return texts.CHANNEL_WHY_STREAK.format(n=self._streak)
        n = len(self._recent)
        fails = sum(self._recent)
        if n >= SHARE_MIN and fails > FAIL_SHARE * n:
            return texts.CHANNEL_WHY_SHARE.format(n=fails, total=n)
        return ""

    def _report(self, ticket, kind, retry_after=None, error=None):
        events = []
        with self._cond:
            now = self._clock()
            self.totals[kind] += 1
            if ticket.probe:
                self._probing = False
            base = self.cfg.interval
            if kind in (OK, REFUSED):
                self._streak = 0
                self._recent.append(False)
                self._ok_run += 1
                if self._ok_run >= SPEEDUP_AFTER and self.interval > base:
                    self.interval = max(base, self.interval - base)
                    self._ok_run = 0
                if self.interval <= base:
                    self._slow = False
                if ticket.probe and self._paused_until is not None:
                    events.append(("resumed", self._resume()))
            else:
                self._streak += 1
                self._ok_run = 0
                self._recent.append(True)
                self.last_error = _short(error) or ("слишком часто (429)" if kind == LIMITED
                                                    else "сбой")
                self.interval = min(self.cfg.interval_max, self.interval + base)
                if retry_after:
                    wait = min(float(retry_after), float(self.cfg.pause_max))
                    self._next_at = max(self._next_at, now + wait)
                if ticket.probe and self._paused_until is not None:
                    # проба не прошла — пауза на шаг длиннее (тревога уже ушла в начале эпизода)
                    self._pause_len = min(self.cfg.pause_max, self._pause_len + self.cfg.pause_step)
                    self._paused_until = now + self._pause_len
                elif self._paused_until is None:
                    why = self._tripped()
                    if why:
                        self._why = why
                        self._pause_len = min(self.cfg.pause_step, self.cfg.pause_max)
                        self._paused_until = now + self._pause_len
                        self._down_since = self._wall()
                        events.append(("paused", self._info(now)))
                if not self._slow and self.interval >= SLOW_TIMES * base:
                    self._slow = True
                    events.append(("slow", self._info(now)))
            self._cond.notify_all()
        for event, info in events:
            log.warning("канал %s: %s", self.name, event_text(event, info))
            if self._on_event is not None:
                try:
                    self._on_event(event, info)
                except Exception as ex:          # тревога не должна ломать саму операцию
                    log.warning("канал %s: тревога «%s» не ушла: %s", self.name, event, _short(ex))

    def _resume(self):
        down = max(0.0, self._wall() - (self._down_since or self._wall()))
        info = {"channel": self.name, "downtime": down}
        self._paused_until = None
        self._pause_len = 0
        self._down_since = None
        self._streak = 0
        self._recent.clear()
        return info

    def _info(self, now):
        probe_at = None
        if self._paused_until is not None:
            probe_at = datetime.fromtimestamp(self._wall() + self._paused_until - now).astimezone()
        return {"channel": self.name, "why": self._why, "streak": self._streak,
                "error": self.last_error, "probe_at": probe_at, "pause": self._pause_len,
                "step": self.cfg.pause_step, "limit": self.cfg.pause_max,
                "interval": self.interval, "base": self.cfg.interval}

    # ---- состояние -------------------------------------------------------------------------

    def snapshot(self):
        """Состояние канала для бота и панели (всё сериализуется в JSON)."""
        with self._cond:
            now = self._clock()
            if self._paused_until is not None:
                state = "probing" if self._probing or now >= self._paused_until else "paused"
            elif self.interval > self.cfg.interval:
                state = "slow"
            else:
                state = "ok"
            until = None
            if self._paused_until is not None and now < self._paused_until:
                until = datetime.fromtimestamp(self._wall() + self._paused_until - now
                                               ).astimezone().isoformat(timespec="seconds")
            return {"name": self.name, "state": state, "interval": self.interval,
                    "base": self.cfg.interval, "streak": self._streak, "paused_until": until,
                    "pause": self._pause_len, "why": self._why if self._paused_until else "",
                    "last_error": self.last_error, "totals": dict(self.totals),
                    "updated": datetime.fromtimestamp(self._wall()).astimezone()
                    .isoformat(timespec="seconds")}


def build(cfg, **kw):
    """Три канала демона по настройкам: {"tag", "mail", "talk_delete"} -> Channel."""
    return {ch.name: Channel(ch, **kw) for ch in (cfg.tag_channel, cfg.mail_channel,
                                                   cfg.delete_channel)}


def event_text(kind, info):
    """Текст тревоги админам о событии канала (kind — paused / resumed / slow)."""
    name = texts.CHANNEL_NAMES.get(info["channel"], info["channel"])
    what = texts.CHANNEL_WORK.get(info["channel"], info["channel"])
    if kind == "resumed":
        return texts.ADMIN_CHANNEL_UP.format(name=name, what=what,
                                             mins=max(1, round(info["downtime"] / 60)))
    if kind == "paused":
        when = info["probe_at"].strftime("%H:%M:%S") if info["probe_at"] else "—"
        return texts.ADMIN_CHANNEL_PAUSED.format(
            name=name, why=info["why"], error=info["error"] or "—", what=what, when=when,
            step=fmt_pace(info["step"]), limit=fmt_pace(info["limit"]))
    return texts.ADMIN_CHANNEL_SLOW.format(
        name=name, times=round(info["interval"] / info["base"]), pace=fmt_pace(info["interval"]),
        base=fmt_pace(info["base"]), error=info["error"] or "—")

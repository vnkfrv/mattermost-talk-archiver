"""
ratelimit.py — общий ОГРАНИЧИТЕЛЬ ЧАСТОТЫ запросов к шлюзу MagnitGPT (ASR + LLM).

Не быстрее ASR_LLM_RPM запросов в минуту (скользящее окно 60с). Лимит ОБЩИЙ для ASR и LLM
(один шлюз). Применяется на КАЖДЫЙ HTTP-запрос к шлюзу, включая ретраи.

Конкурентность (сколько запросов одновременно) задаётся ЧИСЛОМ ВОРКЕРОВ фазы
(RECORD_WORKERS_ASR / RECORD_WORKERS_LLM):
воркеры обрабатывают разные записи параллельно, каждый шлёт свои куски последовательно.
"""

import collections
import threading
import time

from talk_api import load_env, env_int


class RateLimiter:
    """Не более rpm вызовов acquire() за любые 60 секунд (скользящее окно).
    Потокобезопасен: acquire() блокирует поток, пока не освободится слот."""

    def __init__(self, rpm):
        self.rpm = max(1, int(rpm))
        self._lock = threading.Lock()
        self._times = collections.deque()      # монотонные метки последних вызовов

    def acquire(self):
        while True:
            with self._lock:
                now = time.monotonic()
                while self._times and now - self._times[0] >= 60.0:
                    self._times.popleft()
                if len(self._times) < self.rpm:
                    self._times.append(now)
                    return
                wait = 60.0 - (now - self._times[0]) + 0.01
            time.sleep(min(max(wait, 0.0), 5.0))   # ждём вне лока; крупный сон дробим


_LIMITER = None
_INIT = threading.Lock()


def get_limiter():
    global _LIMITER
    if _LIMITER is None:
        with _INIT:
            if _LIMITER is None:
                _LIMITER = RateLimiter(env_int(load_env(), "ASR_LLM_RPM", 30, minimum=1))
    return _LIMITER


# Ответ шлюза 429 («слишком часто»): ждём, сколько он просит, и повторяем — попытку стадии это не
# тратит (иначе на пике нагрузки шлюза записи уходили бы в повторы и «сервис недоступен»), но
# подряд терпим не больше RATE_LIMITED_MAX раз.
RATE_LIMITED_MAX = 5


def retry_after(response, default=5.0):
    """Пауза после 429: Retry-After (сек), от 1 до 60; нет или криво — default."""
    try:
        return min(60.0, max(1.0, float(response.headers.get("Retry-After"))))
    except (AttributeError, TypeError, ValueError):
        return default

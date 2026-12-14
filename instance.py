"""
instance.py — ОДИН ЭКЗЕМПЛЯР демона и бота на одну базу.

Второй демон на той же базе (например, разовый `main.py --once` рядом с работающим) брал бы
те же записи: расшифровывал их дважды и рассылал участникам одно уведомление два раза. Второй
бот отвечал бы людям вторым голосом и повторял рассылки итогов. Поэтому каждый процесс берёт
блокировку файла рядом с базой (data/daemon.lock, data/bot.lock): занята — не запускается.
Блокировку снимает система, когда процесс завершается (в том числе при падении), — ничего
чистить вручную не нужно. Контейнеры демона и бота монтируют одну папку data, и блокировка
действует между ними так же, как между процессами.
"""

import fcntl
import os

_held = {}          # имя -> открытый файл блокировки (держим до конца процесса)

HINTS = {
    "daemon": ("Второй демон на той же базе расшифровывал бы те же записи и дважды уведомлял "
               "участников. Разовый проход (--once/--record) — при остановленном демоне: "
               "docker compose stop talk-daemon, затем "
               "docker compose run --rm talk-daemon python main.py --once"),
    "bot": "Второй бот отвечал бы людям вторым голосом и повторял рассылки.",
}


def hold(db_path, name):
    """Взять блокировку name.lock рядом с базой; занята другим процессом — SystemExit с
    понятной причиной (код выхода 1). Возвращает путь к файлу блокировки."""
    path = os.path.join(os.path.dirname(os.path.abspath(db_path)), f"{name}.lock")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    f = open(path, "a+", encoding="utf-8")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise SystemExit(f"[!] {name} уже запущен на этой базе (занята блокировка {path}). "
                         + HINTS.get(name, ""))
    f.seek(0)
    f.truncate()
    f.write(f"{os.getpid()}\n")
    f.flush()
    _held[name] = f
    return path

"""
util.py — мелкие общие утилиты без внешних зависимостей (чтобы не дублировать по модулям).
"""

import re
from datetime import datetime

from texts import RECORD_LABEL

# Чужой текст в сообщениях бота: название встречи (его задаёт организатор в Толке) и имена из
# профилей. В разметке Tag из него получились бы ссылка «[Продлить хранение](http://…)», которая
# выглядит частью сообщения бота, или картинка по ссылке, которая выдаёт автору адрес и браузер
# каждого, кто открыл личку.
_MD_SPECIAL = re.compile(r"([\\`*_\[\]()~#|<>!])")
_MASS_MENTION = re.compile(r"@(all|channel|here)\b", re.IGNORECASE)


def err(ex):
    """Короткое представление ошибки «Тип: сообщение» (обрезано) — чтобы в логах не было
    простыней трейсбеков на рутинных сбоях (таймаут Talk/шлюза и т.п.)."""
    return f"{type(ex).__name__}: {ex}"[:300]


def username_from_email(email):
    """username в Tag = тело корпоративной почты до «@» — строчными: ники в Tag всегда в
    нижнем регистре, а почта из Толка может прийти как «Ivan.Petrov@corp.ru»."""
    return (email or "").split("@", 1)[0].strip().lower()


def parse_dt(s):
    """ISO-строка -> datetime (понимает суффикс 'Z'); None при пустом/битом значении."""
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


def fmt_dt(iso, fmt="%d.%m.%Y %H:%M"):
    """ISO-строка -> локальные дата/время для показа человеку («—», если даты нет)."""
    dt = parse_dt(iso)
    return dt.astimezone().strftime(fmt) if dt else "—"


def fmt_date(iso):
    return fmt_dt(iso, "%d.%m.%Y")


def record_label(row, markdown=False):
    """Подпись записи: «ДД.ММ.ГГГГ - Название - X мин.» (пункт списка и подпись к файлу).
    markdown=True — для текста сообщения: название обезврежено (см. md); пункты выпадающих
    списков Tag разметку не показывают — там как есть."""
    minutes = round((row.get("duration_sec") or 0) / 60)
    title = row.get("title") or "без названия"
    return RECORD_LABEL.format(date=fmt_date(row.get("created_date")),
                               title=md(title) if markdown else one_line(title), minutes=minutes)


def md(text):
    """Чужой текст для вставки в разметку сообщения: одной строкой, спецсимволы Markdown
    экранированы, @all/@channel/@here и адреса разбиты невидимым пробелом (без ссылок,
    картинок и массовых упоминаний). В письма и в пункты выпадающих списков — как есть."""
    t = " ".join(str(text or "").split())
    t = _MD_SPECIAL.sub(r"\\\1", t)
    t = _MASS_MENTION.sub("@\u200b\\1", t)
    return t.replace("://", ":\u200b//").replace("www.", "www\u200b.")


def one_line(text):
    """Текст одной строкой: для заголовков письма (перевод строки там — чужой заголовок)."""
    return " ".join(str(text or "").split())

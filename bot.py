#!/usr/bin/env python3
"""
bot.py — ИНТЕРАКТИВНЫЙ БОТ Tag (Mattermost). Этап B.

Отдельный процесс (демон main.py только РАССЫЛАЕТ ЛС с кнопками; всё, что происходит
по нажатию, обрабатывает этот сервер). Бот общается ТОЛЬКО в ЛС.

БОТОВ ДВА — две учётки Tag, обе обслуживает этот процесс:
  • основной (BOT_TOKEN) — для участников записей: уведомления, меню, расшифровки;
  • админ-бот (ADMIN_BOT_TOKEN) — для админов: панель, команды, сводки, решения о составе
    админов. У админа тоже есть свои записи, и так админская работа не смешивается с
    уведомлениями о них. Нет ADMIN_BOT_TOKEN — админские функции остаются в основном боте.

Пользователю:
  1. Любое сообщение боту -> меню: «Найти видеозапись» и «Поиск по названию».
  2. «Найти видеозапись» / «Скачать запись» -> окно: выпадающий список всех записей
     пользователя (сначала новые) + тип файла. Файл приходит В ВЕТКУ.
  3. «Поиск по названию» -> окно с полем для части названия; если нашлось несколько
     записей — сообщение с выпадающим списком найденного.
  4. Кнопки под уведомлением об удалении видео -> тексты этой записи в ветку.
  5. «Повторить расшифровку» (под уведомлением и присланными файлами, пока видео в Толке) ->
     запрос демону; он расшифрует запись заново сразу, вне окон, — личная копия, в архив не
     пишется; бот пришлёт её файлы в ту же ветку (_redo_results_loop). Одна на человека для
     каждой записи (неудачная не считается).

Админу — в админ-боте (подробно — admin.py):
  archiever_admin или любое сообщение админ-боту — админ-панель: сводка, поиск и карточка любой записи, скачивание
  расшифровок, запрет/разрешение удаления, удаление видео, перезапуск остановленных,
  админы, журнал. Длинные ответы (разделы, результаты поиска, карточка) уходят в тред:
  в личке — одна строка-заголовок. Текстовые команды: restart_passed, newadmin_{ник},
  remember_{ID}, delete_{ID}.
  Состав админов: суперадмин меняет его сразу; решение обычного админа ждёт период
  охлаждения (ADMIN_CHANGE_DELAY_HOURS) — все админы получают уведомление, суперадмин
  может заблокировать, подавший — отозвать.

ЗАЩИТА CALLBACK'ОВ. Нажатия кнопок и отправки модалок приходят по HTTP. Мы проверяем:
секрет в URL; подпись context'а кнопки; подписанный state модалки, привязанный к
пользователю; что действие пришло из ЛС именно этого пользователя (файлы уходят только
туда); права админа — на каждое действие панели; участие в записи — перед выдачей её
текстов.

Тяжёлые операции (выгрузка файлов, удаление видео) выполняются в фоновом потоке, чтобы
быстро ответить на callback интеграции и не упереться в её таймаут.

Зависимости: flask, websockets, requests. Запуск:
    python bot.py
"""

import asyncio
import hmac
import json
import logging
import os
import re
import shutil
import ssl
import tempfile
import threading
import time
from collections import deque
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

from flask import Flask, request, jsonify

import admin
import campaigns
import db
import instance
import logsetup
import store
import texts as T
from config import load_cfg
from mm_client import MMClient, admin_client
from talk_api import TalkClient
from util import md, parse_dt, record_label

log = logging.getLogger("bot")

# Команды в ЛС (текстом). {nickname}/{ID} — «хвост» после подчёркивания.
RE_PANEL = re.compile(r"^arch(ie|i)ver_admin$", re.IGNORECASE)     # оба написания
RE_RESTART = re.compile(r"^restart_passed$", re.IGNORECASE)
RE_NEWADMIN = re.compile(r"^newadmin_(.+)$", re.IGNORECASE)
RE_REMEMBER = re.compile(r"^remember_(.+)$", re.IGNORECASE)
RE_DELETE = re.compile(r"^delete_(.+)$", re.IGNORECASE)

# Пределы выпадающих списков: окно Tag со списком в тысячи пунктов может не открыться, а
# тексты хранятся годами. Всё, что не поместилось, находится через «Поиск по названию».
SELECT_LIMIT = 1000      # записей в списке окна «Найти видеозапись» (самые новые)
RESULTS_LIMIT = 100      # записей в списке результатов поиска
FILE_KINDS = ("asr", "llm", "short")

cfg = load_cfg()
conn = db.connect(cfg.db_path)
mm = MMClient(cfg.mm, verify=cfg.mm.verify)       # основной бот: участники записей
# Админ-бот — отдельная учётка Tag для админской работы (панель, команды, сводки), чтобы она
# не смешивалась в личке админа с уведомлениями о его собственных записях. Если его токен
# (ADMIN_BOT_TOKEN) не задан, админские функции остаются в основном боте: amm — тот же mm.
amm = admin_client(cfg.mm, verify=cfg.mm.verify) if cfg.mm.admin_bot_token else mm
talk = TalkClient()
app = Flask(__name__)
# личные копии повторных расшифровок: демон кладёт сюда (общая с ним папка data), бот отправляет
REDO_DIR = os.path.join(os.path.dirname(os.path.abspath(cfg.db_path)), "redo")


# =========================================================================
#  КТО НАЖАЛ: пользователь, его почта, права, его ЛС
# =========================================================================

_users = {}              # user_id -> (когда спросили, профиль) — чтобы не дёргать Tag на каждый клик
_USER_TTL = 300
_dm_channels = {}        # (бот, user_id) -> id канала ЛС пользователя с этим ботом


def _profile(user_id):
    """Профиль пользователя Tag (с коротким кэшем) — для решений: права, записи, доступ.
    Сбой Tag — исключение, а не «пусто»: иначе человек услышал бы «записей нет» или «тебя нет
    среди участников», хотя просто не ответил Tag."""
    if not isinstance(user_id, str) or not user_id:
        return {}
    hit = _users.get(user_id)
    if hit and time.monotonic() - hit[0] < _USER_TTL:
        return hit[1]
    u = mm.user(user_id)
    _users[user_id] = (time.monotonic(), u)
    return u


def _user(user_id):
    """Профиль для логов: {} — если Tag не ответил."""
    try:
        return _profile(user_id)
    except Exception as ex:
        log.warning("профиль %s не получен: %s", user_id, ex)
        return {}


def _peer():
    """Откуда пришёл запрос (для логов): за nginx — адрес из X-Real-IP, иначе сам адрес."""
    return request.headers.get("X-Real-IP") or request.remote_addr


def _who(user_id):
    """Кто это — для логов: «@ник», а если Tag не ответил — id."""
    name = _user(user_id).get("username") if user_id else None
    return f"@{name}" if name else str(user_id or "?")


def _email(user_id):
    return _profile(user_id).get("email")


def _admin_name(user_id):
    """Ник пользователя, если он администратор; иначе None. Админ привязан к учётке Tag
    (user_id): ник в Tag можно сменить, и освободившийся ник админа занял бы другой человек —
    с доступом ко всем расшифровкам и удалению видео. Админа без привязки (добавлен по нику
    из .env или прежней версией) привязываем при первой встрече."""
    name = _profile(user_id).get("username")
    if not name:
        return None
    by_account = db.admin_by_user_id(conn, user_id)
    if by_account:
        return by_account                        # своя учётка: права и после смены ника
    bound = db.admin_user_id(conn, name)
    if bound is None:
        return None                              # не админ
    if bound == "":
        db.bind_admin(conn, name, user_id)       # первая встреча: запоминаем, чья это учётка
        return name
    if bound != user_id:
        log.warning("ник @%s числится админом за другой учёткой Tag — права не даю", name)
        return None
    return name


def _own_dm(client, user_id, channel_id):
    """Действие пришло из ЛС этого пользователя с ботом client. Так файлы и ответы уходят
    только самому нажавшему, даже если кто-то пришлёт боту запрос в обход Tag."""
    if not user_id or not channel_id:
        return False
    try:
        cid = _dm_channels.get((id(client), user_id))
        if cid is None:
            cid = _dm_channels[(id(client), user_id)] = client.direct_channel(user_id)
    except Exception as ex:
        log.warning("канал ЛС %s не определён: %s", user_id, ex)
        return False
    return cid == channel_id


def _may_read(user_id, key):
    """Можно ли отдать пользователю тексты записи: он её участник либо админ."""
    return bool(_admin_name(user_id)) or db.is_participant(conn, key, _email(user_id))


# =========================================================================
#  ДОСТАВКА ФАЙЛОВ (в фоне)
# =========================================================================

def _deliver(client, channel_id, root_id, key, action, user_id):
    """Положить нужный файл(ы) в ветку root_id от имени бота client (основного или админ-бота).
    Выполняется в отдельном потоке."""
    try:
        row = db.get(conn, key) if key else None
        if not row:
            client.post(channel_id, T.NOT_FOUND, root_id=root_id)
            return
        if not _may_read(user_id, key):
            client.post(channel_id, T.NOT_YOURS, root_id=root_id)
            return

        if action in FILE_KINDS or action == "all":
            if row.get("text_cleaned"):     # срок хранения истёк — «ещё не готов» было бы неправдой
                client.post(channel_id, T.TEXTS_EXPIRED, root_id=root_id)
                return
            caption = record_label(row, markdown=True)     # «ДД.ММ.ГГГГ - Название - X мин.»
            kinds = FILE_KINDS if action == "all" else (action,)
            paths = []
            for k in kinds:                 # без дублей: «улучшенная» без LLM — та же базовая
                p = store.existing_path(row, k)
                if p and p not in paths:
                    paths.append(p)
            if paths:
                # «Повторить расшифровку» — участнику (в личке с основным ботом), пока видео в
                # Толке (после удаления расшифровывать не из чего) и если он её по этой записи
                # ещё не заказывал (одна на человека)
                props = ({"attachments": [{"actions": [mm.redo_button(key)]}]}
                         if client is mm and not row.get("deleted")
                         and not db.redo_used(conn, key, user_id) else None)
                client.post_files(channel_id, paths, message=caption, root_id=root_id, props=props)
                log.info("выдача: запись %s (%s) -> @%s, файлов: %d", key, action,
                         _user(user_id).get("username") or user_id, len(paths))
            else:
                client.post(channel_id, T.NOT_READY, root_id=root_id)
            return

        if action == "video":
            if row.get("deleted"):
                # ответ «уже удалено» — не чаще одного раза на ветку
                if not db.already_replied_deleted(conn, root_id):
                    client.post(channel_id, T.ALREADY_DELETED, root_id=root_id)
                    db.mark_replied_deleted(conn, root_id)
                return
            # уникальный временный файл: одновременные запросы одной записи не мешают
            fd, tmp = tempfile.mkstemp(prefix=f"{_TMP_VIDEO}{key}_", suffix=".mp4")
            os.close(fd)
            try:
                talk.download_video(key, tmp)
                client.post_file(channel_id, tmp, root_id=root_id)
            finally:
                if os.path.exists(tmp):
                    os.remove(tmp)
    except Exception as ex:
        log.exception("доставка файла (%s, %s) не удалась: %s", key, action, ex)
        try:
            client.post(channel_id, T.DELIVER_FAIL, root_id=root_id)
        except Exception:
            pass


def _deliver_async(client, channel_id, root_id, key, action, user_id):
    threading.Thread(target=_deliver, args=(client, channel_id, root_id, key, action, user_id),
                     daemon=True).start()


# =========================================================================
#  ПОЛЬЗОВАТЕЛЮ: меню, список записей, модалка поиска
# =========================================================================

def _menu_for(channel_id, user_id):
    """Меню в ответ на любое сообщение в ЛС: сколько записей в архиве + кнопки."""
    u = _profile(user_id)
    email = u.get("email")
    n = db.count_for_email(conn, email) if email else 0
    text = T.HELP_TEXT.format(name=md(u.get("first_name") or "коллега"))
    text += T.HELP_COUNT.format(n=n) if n else T.HELP_EMPTY
    actions = [mm.button(T.BTN_FIND, "find"), mm.button(T.BTN_SEARCH, "search")] if n else []
    if amm is mm and _admin_name(user_id):   # отдельного админ-бота нет — панель здесь же
        actions.append(mm.button(T.BTN_ADMIN_PANEL, "admpanel"))
    mm.post(channel_id, message="", props={"attachments": [{"text": text, "actions": actions}]})


def _options(rows):
    """Пункты выпадающего списка записей: «ДД.ММ.ГГГГ - Название - X мин.»."""
    return [{"text": record_label(r)[:90], "value": r["recording_key"]} for r in rows]


def _type_field():
    """Поле окна «Выберите тип файла» (по умолчанию — «Всё»)."""
    return {"display_name": T.DIALOG_SELECT_TYPE, "name": "do", "type": "select", "default": "all",
            "options": [{"text": label, "value": val} for val, label in T.FILE_ACTIONS]}


def _file_kind(value):
    """Тип файла из формы; незнакомое значение -> «Всё»."""
    return value if isinstance(value, str) and value in dict(T.FILE_ACTIONS) else "all"


class FieldError(Exception):
    """Поле формы не прошло проверку: (имя поля, текст ошибки) — показать в самой форме."""


def _field(sub, name, max_len, min_len=0):
    """Значение текстового поля формы. Ограничения формы (max_length) проверяет только
    браузер: отправка через API Tag пришлёт что угодно — число, список, мегабайт текста."""
    value = sub.get(name)
    if value is None:
        value = ""
    if not isinstance(value, str):
        raise FieldError(name, T.FIELD_BAD)
    value = value.strip()
    if len(value) > max_len:
        raise FieldError(name, T.FIELD_TOO_LONG.format(n=max_len))
    if value and len(value) < min_len:
        raise FieldError(name, T.FIELD_TOO_SHORT.format(n=min_len))
    return value


def _act_file(data, ctx):
    """Кнопка скачивания текста под уведомлением: файл(ы) в ветку под этим сообщением."""
    _deliver_async(mm, data["channel_id"], data.get("post_id"), ctx.get("key"), ctx["action"],
                   data.get("user_id"))


def _act_find(data, ctx):
    """«Найти видеозапись» / «Скачать запись»: окно с выпадающим списком ВСЕХ записей
    пользователя (сначала новые) и типом файла."""
    user_id, channel_id, post_id = data.get("user_id"), data["channel_id"], data.get("post_id")
    email = _email(user_id)
    total = db.count_for_email(conn, email) if email else 0
    if not total:
        mm.post(channel_id, T.NO_RECORDS, root_id=post_id)
        return
    rows = db.records_for_email(conn, email, limit=SELECT_LIMIT)
    record = {"display_name": T.DIALOG_SELECT_RECORD, "name": "recording", "type": "select",
              "options": _options(rows)}
    if total > len(rows):                    # список упёрся в предел окна — подскажем про поиск
        record["help_text"] = T.DIALOG_CAPPED_HELP.format(n=len(rows), total=total)
    mm.open_dialog(data.get("trigger_id"), {
        "callback_id": "find_video", "title": T.DIALOG_TITLE, "submit_label": T.DIALOG_SUBMIT,
        # state несёт, куда потом класть файл (в ту же ветку), и чей это диалог
        "state": mm.pack({"uid": user_id, "ch": channel_id, "root": post_id}),
        "elements": [record, _type_field()]})


def _dlg_find(data, st, sub):
    """Отправка окна «Видеозаписи»: файл(ы) выбранной записи — в ветку."""
    key = _field(sub, "recording", 200)
    if not key:
        return {"errors": {"recording": T.DIALOG_NEED_RECORD}}
    mm.post(st["ch"], T.SOON, root_id=st.get("root"))
    _deliver_async(mm, st["ch"], st.get("root"), key, _file_kind(sub.get("do")), st["uid"])
    return None


def _act_search(data, ctx):
    """«Поиск по названию»: окно с полем для части названия и типом файла."""
    user_id, channel_id, post_id = data.get("user_id"), data["channel_id"], data.get("post_id")
    email = _email(user_id)
    if not email or not db.count_for_email(conn, email):
        mm.post(channel_id, T.NO_RECORDS, root_id=post_id)
        return
    mm.open_dialog(data.get("trigger_id"), {
        "callback_id": "search", "title": T.SEARCH_TITLE, "submit_label": T.SEARCH_SUBMIT,
        "state": mm.pack({"uid": user_id, "ch": channel_id, "root": post_id}),
        "elements": [{"display_name": T.SEARCH_FIELD, "name": "q", "type": "text", "min_length": 2,
                      "max_length": 100, "placeholder": T.SEARCH_PLACEHOLDER}, _type_field()]})


def _dlg_search(data, st, sub):
    """Отправка окна поиска. Нет совпадений — ошибка в самом окне; одно — сразу файл в ветку;
    несколько — сообщение с выпадающим списком найденного (выбор присылает файл)."""
    q, kind = _field(sub, "q", 100, min_len=2), _file_kind(sub.get("do"))
    ch, root, uid = st["ch"], st.get("root"), st["uid"]
    email = _email(uid)
    n = db.count_for_email(conn, email, q) if email and q else 0
    if not n:
        return {"errors": {"q": T.DIALOG_NO_MATCH.format(q=q)}}
    rows = db.records_for_email(conn, email, limit=RESULTS_LIMIT, query=q)
    if n == 1:
        mm.post(ch, T.SOON, root_id=root)
        _deliver_async(mm, ch, root, rows[0]["recording_key"], kind, uid)
        return None
    text = T.SEARCH_RESULTS.format(q=md(q), n=n, kind=dict(T.FILE_ACTIONS)[kind])
    if n > len(rows):
        text += T.SEARCH_MORE.format(m=len(rows))
    options = [(o["text"], o["value"]) for o in _options(rows)]
    # отдельным сообщением (не в ветку): в ветку ПОД НИМ придут файлы выбранной записи
    mm.post(ch, message="", props={"attachments": [
        {"text": text, "actions": [mm.menu(T.MENU_PICK, "pick", options, do=kind)]}]})
    return None


def _video_in_talk(key):
    """Есть ли запись в Толке прямо сейчас (False — только при явном «нет»: 404). Сбой связи —
    True: запрос всё равно примем, а не выйдет — демон так и скажет."""
    try:
        talk.recording_detail(key)
        return True
    except Exception as ex:
        return getattr(getattr(ex, "response", None), "status_code", None) != 404


def _daemon_paused():
    """Стоят ли расшифровки на паузе из-за диска (снимок демона в meta)."""
    try:
        return bool(json.loads(db.get_meta(conn, "daemon_state") or "{}").get("asr_paused"))
    except ValueError:
        return False


def _redo_request(user_id, channel_id, root, key):
    try:
        _redo_request_job(user_id, channel_id, root, key)
    except Exception as ex:
        log.warning("запрос повторной расшифровки %s не обработан: %s", key, ex)
        try:
            mm.post(channel_id, T.ACTION_FAIL, root_id=root)
        except Exception:
            pass


def _redo_request_job(user_id, channel_id, root, key):
    row = db.get(conn, key) if key else None
    if not row:
        mm.post(channel_id, T.NOT_FOUND, root_id=root)
        return
    if not _may_read(user_id, key):
        mm.post(channel_id, T.NOT_YOURS, root_id=root)
        return
    if row.get("deleted") or row.get("text_cleaned") or not _video_in_talk(key):
        mm.post(channel_id, T.REDO_NO_VIDEO, root_id=root)
        return
    _, why = db.add_redo_request(conn, key, user_id, channel_id, root)
    if why:
        mm.post(channel_id, {"dup": T.REDO_DUP, "used": T.REDO_USED}.get(why, T.REDO_MANY), root_id=root)
        return
    log.info("повторная расшифровка: запись %s, просит @%s", key, _user(user_id).get("username") or user_id)
    mm.post(channel_id, T.REDO_ACCEPTED + (T.REDO_WAIT_DISK if _daemon_paused() else ""), root_id=root)


def _act_redo(data, ctx):
    """«Повторить расшифровку» в карточке записи: если видео ещё в Толке — заводим запрос, демон
    расшифрует запись заново сразу (вне рабочих окон), а новые файлы бот пришлёт в эту ветку.
    В фоне: проверка Толка — сетевой запрос, а Tag ждёт быстрый ответ на нажатие."""
    threading.Thread(target=_redo_request, daemon=True, args=(
        data.get("user_id"), data["channel_id"], _thread_root(data.get("post_id"), mm),
        ctx.get("key"))).start()


def _redo_folder(req):
    return os.path.join(REDO_DIR, str(req["id"]))


def _status(ex):
    return getattr(getattr(ex, "response", None), "status_code", None)


def _redo_send(req):
    """Итог одной повторной расшифровки — человеку в ту же ветку. Удалась — сообщение и файлы
    личной копии (демон положил их в data/redo/<номер запроса>; в архиве их нет). Не удалась —
    причина. Папку удаляет вызывающий — после отметки «доставлено»."""
    key, folder = req["recording_key"], _redo_folder(req)
    paths = sorted(os.path.join(folder, n) for n in os.listdir(folder)) if req["ok"] and \
        os.path.isdir(folder) else []
    row = db.get(conn, key) or {}

    def send(root):
        if req["ok"] and not paths:
            mm.post(req["channel_id"], T.REDO_FAILED.format(reason="файлы потерялись"), root_id=root)
        elif not paths:
            mm.post(req["channel_id"], req["message"] or "", root_id=root)
        else:
            # кнопки «Повторить» под личной копией нет: повторная расшифровка — одна на человека
            mm.post_files(req["channel_id"], paths, root_id=root,
                          message=f"{req['message']}\n{record_label(row, markdown=True)}"
                          if row else req["message"])

    try:
        send(req["root_id"])
    except Exception as ex:
        # корень ветки не принят (запрос заведён прежней версией с ответом вместо корня или
        # ветку удалили) — итог всё равно нужен человеку: просто в личку
        if not (req["root_id"] and _status(ex) == 400):
            raise
        send(None)
    log.info("повторная расшифровка %s отправлена (файлов: %d)", key, len(paths))


# Итог, который не уходит: 4xx от Tag (личка недоступна, учётка отключена) — сразу перестаём;
# сбои связи — повторяем с паузой от 10 с до 10 мин, но не дольше REDO_DELIVER_DAYS от готовности.
REDO_DELIVER_DAYS = 3
_redo_retry = {}        # id запроса -> (неудачных попыток, монотонное время следующей)


def _redo_deliver(req):
    rid = req["id"]
    tries, next_at = _redo_retry.get(rid, (0, 0.0))
    if time.monotonic() < next_at:
        return
    try:
        _redo_send(req)
    except Exception as ex:
        code = _status(ex)
        done = parse_dt(req.get("done_at"))
        stale = done is not None and (datetime.now(timezone.utc) - done).days >= REDO_DELIVER_DAYS
        if stale or (code and 400 <= code < 500 and code != 429):
            log.warning("итог повторной расшифровки %s не доставлен и больше не повторяется "
                        "(%s): %s", req["recording_key"],
                        "срок вышел" if stale else f"Tag ответил {code}", ex)
        else:
            tries += 1
            _redo_retry[rid] = (tries, time.monotonic() + min(600, 10 * 2 ** tries))
            log.warning("итог повторной расшифровки %s не отправлен (попытка %d): %s",
                        req["recording_key"], tries, ex)
            return
    db.redo_delivered(conn, rid)
    _redo_retry.pop(rid, None)
    shutil.rmtree(_redo_folder(req), ignore_errors=True)


def _redo_results_loop():
    """Итоги повторных расшифровок (их делает демон) — человеку. Не дошло (Tag недоступен) —
    повторим позже (см. _redo_deliver)."""
    while True:
        try:
            for req in db.redo_to_deliver(conn):
                _redo_deliver(req)
        except Exception as ex:
            log.warning("итоги повторных расшифровок: сбой: %s", ex)
        time.sleep(10)


def _act_pick(data, ctx):
    """Выбор записи в выпадающем списке результатов поиска: файл(ы) — в ветку под ним."""
    _deliver_async(mm, data["channel_id"], data.get("post_id"), ctx.get("selected_option"),
                   _file_kind(ctx.get("do")), data.get("user_id"))


# =========================================================================
#  АДМИНУ: действия панели (кнопки) и её модалки — от имени админ-бота (amm)
# =========================================================================

def _update(attachments):
    """Ответ на нажатие: заменить сообщение с кнопкой новым содержимым (на месте)."""
    return {"update": {"message": "", "props": {"attachments": attachments}}}


def _thread_root(post_id, client=None):
    """Корень треда, в котором лежит сообщение с нажатой кнопкой (для обычного сообщения —
    оно само). Карточки и списки панели живут в тредах, и ответы с файлами должны попадать
    в тот же тред. client — бот, в чьей личке нажали: чужую личку другой бот не читает (403),
    а ответ с корнем-ответом Tag отвергает (400)."""
    if not post_id:
        return post_id
    try:
        return (client or amm).get_post(post_id).get("root_id") or post_id
    except Exception as ex:
        log.warning("корень треда для %s не определён: %s", post_id, ex)
        return post_id


def _open(channel_id, view):
    """Длинный ответ панели: в ЛС — одна строка, а содержимое — в тред под ней, чтобы личка
    не превращалась в простыню. Пустой раздел — одной строкой, без треда."""
    head = amm.post(channel_id, view.head)
    if not view.empty:
        amm.post(channel_id, message="", props={"attachments": view.atts}, root_id=head["id"])


def _card(key):
    row = db.get(conn, key) if key else None
    return admin.card(conn, cfg, amm, row) if row else None


def _refresh_card(post_id, key):
    """Перерисовать карточку записи в уже отправленном сообщении (после действия из модалки)."""
    card = _card(key)
    if post_id and card:
        try:
            amm.patch_post(post_id, message="", props={"attachments": card})
        except Exception as ex:
            log.warning("карточка %s не обновлена: %s", key, ex)


def _adm_panel(data, ctx, by):
    """Главный экран панели — прямо в ЛС (на нём кнопки разделов); «Обновить» — на месте."""
    atts = admin.panel(conn, cfg, amm)
    if ctx.get("upd"):
        return _update(atts)
    amm.post(data["channel_id"], message="", props={"attachments": atts})
    return None


def _adm_card(data, ctx, by):
    key = ctx.get("selected_option") or ctx.get("key")      # выбор в списке либо кнопка
    card = _card(key)
    if not card:
        amm.post(data["channel_id"], T.ADM_NOT_FOUND.format(key=admin._code(key)), root_id=data["root"])
        return None
    if ctx.get("upd"):                                      # «Обновить» в самой карточке
        return _update(card)
    # запись выбрали в списке — карточку кладём в тот же тред, где этот список
    amm.post(data["channel_id"], message="", props={"attachments": card}, root_id=data["root"])
    return None


def _adm_file(data, ctx, by):
    key, kind = ctx.get("key"), ctx.get("kind")
    db.log_admin(conn, by, "download", key, dict(T.FILE_ACTIONS).get(kind, kind))
    _deliver_async(amm, data["channel_id"], data["root"], key, kind, data.get("user_id"))


def _adm_protect(data, ctx, by):
    fn = admin.protect if ctx["action"] == "admprotect" else admin.unprotect
    _, text = fn(conn, ctx.get("key"), by)
    amm.post(data["channel_id"], text, root_id=data["root"])
    card = _card(ctx.get("key"))
    return _update(card) if card else None


def _adm_restart(data, ctx, by):
    _, text = admin.restart(conn, by, ctx.get("key"))
    amm.post(data["channel_id"], text, root_id=data["root"])
    view = ctx.get("view")                   # откуда нажали — тот экран и перерисуем
    if view == "card":
        card = _card(ctx.get("key"))
        return _update(card) if card else None
    if view == "panel":
        return _update(admin.panel(conn, cfg, amm))
    if view == "holds":
        return _update(admin.holds_view(conn, amm).atts)
    return None                              # сводка демона — оставляем как есть


def _adm_find(data, ctx, by):
    amm.open_dialog(data.get("trigger_id"), {
        "callback_id": "admfind", "title": T.ADM_FIND_TITLE, "submit_label": T.ADM_FIND_SUBMIT,
        "state": amm.pack({"uid": data.get("user_id"), "ch": data["channel_id"]}),
        "elements": [
            {"display_name": T.ADM_FIND_Q, "name": "q", "type": "text", "optional": True,
             "max_length": 150, "help_text": T.ADM_FIND_Q_HELP},
            {"display_name": T.ADM_FIND_WHO, "name": "who", "type": "text", "optional": True,
             "max_length": 100, "help_text": T.ADM_FIND_WHO_HELP}]})


def _dlg_adm_find(data, st, sub, by):
    q, who = _field(sub, "q", 150), _field(sub, "who", 100)
    if not q and not who:
        return {"errors": {"q": T.ADM_FIND_EMPTY}}
    rows = admin.find(conn, q or None, who or None)
    if not rows:
        return {"errors": {"q" if q else "who": T.ADM_FIND_NONE}}
    _open(st["ch"], admin.card_view(conn, cfg, amm, rows[0]) if len(rows) == 1
          else admin.results(amm, rows))
    return None


def _adm_delete(data, ctx, by):
    """«Удалить видео…»: сначала подтверждение в модалке (действие необратимо)."""
    key = ctx.get("key")
    row = db.get(conn, key)
    if not row or row.get("deleted"):        # удалять нечего — скажем, что с записью
        _, text = admin.delete_video(conn, cfg, talk, key, by)
        amm.post(data["channel_id"], text, root_id=data["root"])
        card = _card(key)
        return _update(card) if card else None
    intro = T.ADM_DELETE_INTRO.format(title=md(row.get("title") or key),
                                      label=record_label(row, markdown=True))
    if not row.get("transcribed"):
        intro += T.ADM_DELETE_INTRO_NO_TEXT
    if cfg.simulate_delete:
        intro += T.ADM_DELETE_INTRO_SIMULATED
    amm.open_dialog(data.get("trigger_id"), {
        "callback_id": "admdelete", "title": T.ADM_DELETE_TITLE,
        "submit_label": T.ADM_DELETE_SUBMIT, "introduction_text": intro,
        # post — сама карточка (её перерисуем), root — тред, куда писать ответ
        "state": amm.pack({"uid": data.get("user_id"), "ch": data["channel_id"], "key": key,
                          "post": data.get("post_id"), "root": data["root"]}),
        "elements": [{"display_name": T.ADM_DELETE_REASON, "name": "reason", "type": "text",
                      "optional": True, "max_length": 150}]})
    return None


def _delete_job(st, by, reason):
    """Удаление видео в Толке — в фоне: ответ в тред карточки + её перерисовка."""
    try:
        _, text = admin.delete_video(conn, cfg, talk, st["key"], by, reason)
    except Exception as ex:
        log.exception("удаление %s админом @%s не удалось: %s", st.get("key"), by, ex)
        text = T.ADM_DELETE_FAIL.format(key=admin._code(st.get("key")), error=ex)
    try:
        amm.post(st["ch"], text, root_id=st.get("root") or st.get("post"))
    except Exception as ex:
        log.warning("ответ об удалении %s не отправлен: %s", st.get("key"), ex)
    _refresh_card(st.get("post"), st["key"])


def _dlg_adm_delete(data, st, sub, by):
    threading.Thread(target=_delete_job, args=(st, by, _field(sub, "reason", 150)),
                     daemon=True).start()
    return None


def _adm_section(view):
    """Обработчик кнопки раздела панели: строка в ЛС + содержимое раздела в треде под ней.
    view(by) — раздел глазами нажавшего админа."""
    def handler(data, ctx, by):
        _open(data["channel_id"], view(by))
    return handler


# ---- массовые действия: кампании по кнопке суперадмина (campaigns.py) ----

_samples = {}                 # id кампании -> [(monotonic, сделано)] — скорость в сообщении хода
_samples_lock = threading.Lock()


def _speed(cid, processed):
    """Скорость кампании в минуту по замерам последних минут; None — данных пока мало."""
    now = time.monotonic()
    with _samples_lock:
        dq = _samples.setdefault(cid, deque(maxlen=40))
        dq.append((now, processed))
        t0, p0 = dq[0]
    if now - t0 < 20 or processed < p0:
        return None
    return (processed - p0) / (now - t0) * 60


def _progress_atts(camp):
    nums = campaigns.progress_numbers(conn, cfg, camp)
    speed = _speed(camp["id"], nums["processed"]) if camp["state"] == campaigns.RUNNING else None
    chans = json.loads(db.get_meta(conn, campaigns.CHANNELS_META) or "{}")
    return [{"text": campaigns.progress_text(conn, cfg, camp, nums, speed, chans),
             "actions": admin.campaign_buttons(amm, camp)}]


def _post_progress(channel_id, camp):
    """Сообщение хода кампании в личку админа; бот обновляет его сам (_campaigns_loop)."""
    post = amm.post(channel_id, message="", props={"attachments": _progress_atts(camp)})
    entries = json.loads(camp.get("progress") or "[]")
    entries = (entries + [{"channel": channel_id, "post": post["id"]}])[-5:]
    db.campaign_update(conn, camp["id"], progress=json.dumps(entries))


def _refresh_progress():
    """Обновить все живые сообщения хода; у окончившейся кампании — последний раз (итог)."""
    for camp in db.campaigns_recent(conn, 10):
        entries = json.loads(camp.get("progress") or "[]")
        live = [e for e in entries if not e.get("final")]
        if not live:
            continue
        atts = _progress_atts(camp)
        changed = False
        for e in live:
            try:
                amm.patch_post(e["post"], message="", props={"attachments": atts})
            except Exception as ex:
                code = getattr(getattr(ex, "response", None), "status_code", None)
                if code in (403, 404):               # сообщение удалили — больше не трогаем
                    e["final"] = changed = True
                    continue
                log.warning("сообщение хода кампании %s не обновлено: %s", camp["id"], ex)
            if camp["state"] == campaigns.DONE:
                e["final"] = changed = True
        if changed:
            db.campaign_update(conn, camp["id"], progress=json.dumps(entries))


def _campaigns_loop():
    while True:
        time.sleep(cfg.progress_update_sec)
        try:
            _refresh_progress()
        except Exception as ex:
            log.warning("сообщения хода кампаний не обновлены: %s", ex)


def _campaign(data, ctx):
    try:
        cid = int(ctx.get("id") or 0)
    except (TypeError, ValueError):
        cid = 0
    camp = db.campaign(conn, cid) if cid else None
    if not camp:
        amm.post(data["channel_id"], T.CAMP_NOT_FOUND, root_id=data["root"])
    return camp


def _only_super(data, by):
    if admin.is_super(conn, by):
        return True
    amm.post(data["channel_id"], T.ADM_SUPER_ONLY.format(super=db.superadmin(conn) or "—"),
             root_id=data["root"])
    return False


def _state_changed(data, camp):
    amm.post(data["channel_id"], T.CAMP_STATE_CHANGED.format(status=T.CAMP_STATES[camp["state"]]),
             root_id=data["root"])


def _adm_campaigns(data, ctx, by):
    """«📣 Массовая рассылка»: сводка — отдельным сообщением в личку; «🔄 Обновить» — на месте."""
    view = admin.campaigns_view(conn, cfg, amm)
    if ctx.get("upd"):
        return _update(view.atts)
    amm.post(data["channel_id"], message="", props={"attachments": view.atts})
    return None


def _adm_checkrcpt(data, ctx, by):
    """«🔍 Перепроверить получателей» — проверку в Tag проводит демон (ему нужен канал Tag)."""
    db.set_meta(conn, campaigns.CHECK_REQUEST_META, "1")
    log.info("@%s попросил перепроверить получателей рассылки в Tag", by)
    return _update(admin.campaigns_view(conn, cfg, amm).atts)


def _adm_campstart(data, ctx, by):
    """«▶ Начать …»: только суперадмин и только «готовую» — сначала окно с цифрами."""
    camp = _campaign(data, ctx)
    if not camp or not _only_super(data, by):
        return None
    if camp["state"] != campaigns.READY:
        _state_changed(data, camp)
        return None
    amm.open_dialog(data.get("trigger_id"), {
        "callback_id": "admcampstart", "title": T.CAMP_START_TITLE[camp["kind"]],
        "submit_label": T.CAMP_START_SUBMIT,
        "introduction_text": campaigns.start_intro(conn, cfg, camp),
        "state": amm.pack({"uid": data.get("user_id"), "ch": data["channel_id"], "id": camp["id"]}),
        "elements": []})
    return None


def _dlg_adm_campstart(data, st, sub, by):
    if not admin.is_super(conn, by):
        return {"error": T.ADM_SUPER_ONLY.format(super=db.superadmin(conn) or "—")}
    camp = db.campaign(conn, int(st.get("id") or 0))
    if not camp:
        return {"error": T.CAMP_NOT_FOUND}
    if not campaigns.start(conn, camp["id"], by):
        camp = db.campaign(conn, camp["id"])
        return {"error": T.CAMP_STATE_CHANGED.format(status=T.CAMP_STATES[camp["state"]])}
    db.log_admin(conn, by, "campaign_start", details=T.CAMPAIGN_NAMES[camp["kind"]])
    log.warning("кампания %d «%s» запущена @%s", camp["id"], T.CAMPAIGN_NAMES[camp["kind"]], by)
    try:
        _post_progress(st["ch"], db.campaign(conn, camp["id"]))
    except Exception as ex:             # запущена — окно не должно говорить «не получилось»
        log.warning("сообщение хода кампании %d не отправлено: %s (его можно получить в панели — "
                    "«📊 Ход»)", camp["id"], ex)
    return None


def _adm_camppause(data, ctx, by):
    """«⏸ Пауза» / «▶ Продолжить» — только суперадмин; пауза — после текущего сообщения."""
    camp = _campaign(data, ctx)
    if not camp or not _only_super(data, by):
        return None
    pausing = ctx["action"] == "admcamppause"
    done = (campaigns.pause(conn, camp["id"]) if pausing
            else campaigns.resume(conn, cfg, camp["id"]))
    camp = db.campaign(conn, camp["id"])
    if done:
        db.log_admin(conn, by, "campaign_pause" if pausing else "campaign_resume",
                     details=T.CAMPAIGN_NAMES[camp["kind"]])
    else:
        _state_changed(data, camp)
    if ctx.get("view") == "list":
        return _update(admin.campaigns_view(conn, cfg, amm).atts)
    return _update(_progress_atts(camp))


def _adm_camprefresh(data, ctx, by):
    camp = _campaign(data, ctx)
    return _update(_progress_atts(camp)) if camp else None


def _adm_campprogress(data, ctx, by):
    camp = _campaign(data, ctx)
    if camp:
        _post_progress(data["channel_id"], camp)
    return None


def _adm_deletions(data, ctx, by):
    """Стоп-кран удалений: остановить может любой админ, возобновить — только суперадмин."""
    stop = ctx["action"] == "admdelstop"
    if not stop and not _only_super(data, by):
        return None
    admin.set_deletions_paused(conn, stop, by)
    log.warning("@%s %s", by, "остановил все удаления видео" if stop else "возобновил удаления видео")
    threading.Thread(target=_tell_admins, daemon=True, args=(
        (T.ADM_DELETIONS_STOPPED if stop else T.ADM_DELETIONS_RESUMED).format(by=by),),
        kwargs={"skip": (by,)}).start()
    return _update(admin.campaigns_view(conn, cfg, amm).atts)


# ---- состав админов: решения с периодом охлаждения, блокировка, передача прав ----

def _tell_admins(text, skip=(), block_req=None):
    """ЛС всем админам (кроме skip). block_req — id решения: суперадмину под сообщением
    добавляется кнопка «Заблокировать»."""
    sup = db.superadmin(conn)
    for u, uid in db.admin_targets(conn):
        if u in skip:
            continue
        try:
            actions = ([amm.button(T.BTN_ADMIN_BLOCK, "admblock", style="danger", req=block_req)]
                       if block_req and u == sup else None)
            amm.send_dm(u, text, attachments=[{"text": text, "actions": actions}] if actions else None,
                        user_id=uid)
        except Exception as ex:
            log.warning("уведомление админу @%s не доставлено: %s", u, ex)


def _announce_outcome(req, result, reason=None, skip=()):
    """Разослать исход решения: всем админам — что произошло; тому, чьи права изменились, —
    личное сообщение."""
    target = req["target"]
    _tell_admins(admin.outcome_text(conn, req, result, reason), skip=tuple(skip) + (target,))
    try:
        if result == "applied":
            tpl = T.ADM_WELCOME if req["kind"] == "add" else T.ADM_GOODBYE
            amm.send_dm(target, tpl.format(by=req["requested_by"]))
        elif target not in skip and db.is_admin(conn, target):
            # решение о нём не состоялось — он админ и тоже должен об этом узнать
            amm.send_dm(target, admin.outcome_text(conn, req, result, reason))
    except Exception as ex:
        log.warning("уведомление @%s об исходе решения не доставлено: %s", target, ex)


def _after_change(change, by):
    """Рассылки после изменения состава админов — в фоне, чтобы не держать ответ на нажатие."""
    def job():
        try:
            if change.request:                   # новое решение ждёт — уведомляем всех админов
                _tell_admins(admin.request_notice(conn, cfg, change.request), skip=(by,),
                             block_req=change.request["id"])
            for req, result, reason in change.outcomes:
                _announce_outcome(req, result, reason, skip=(by,))
        except Exception as ex:
            log.warning("рассылка об изменении состава админов не удалась: %s", ex)
    threading.Thread(target=job, daemon=True).start()


def _refresh_admins(post_id, viewer):
    """Перерисовать раздел «Админы» в уже отправленном сообщении."""
    if post_id:
        try:
            amm.patch_post(post_id, message="",
                          props={"attachments": admin.admins_view(conn, amm, cfg, viewer).atts})
        except Exception as ex:
            log.warning("список админов не обновлён: %s", ex)


def _change_intro(by):
    """Вступление окна «добавить/убрать»: что произойдёт после отправки — зависит от роли."""
    if admin.is_super(conn, by):
        return T.ADM_CHANGE_INTRO_NOW
    return T.ADM_CHANGE_INTRO_WAIT.format(hours=admin.delay_hours(cfg),
                                          super=db.superadmin(conn) or "—")


def _adm_add_admin(data, ctx, by):
    amm.open_dialog(data.get("trigger_id"), {
        "callback_id": "admaddadmin", "title": T.ADM_ADD_TITLE, "submit_label": T.ADM_ADD_SUBMIT,
        "introduction_text": _change_intro(by),
        "state": amm.pack({"uid": data.get("user_id"), "ch": data["channel_id"],
                          "post": data.get("post_id"), "root": data["root"]}),
        "elements": [{"display_name": T.ADM_ADD_NICK, "name": "nick", "type": "text",
                      "max_length": 64}]})


def _adm_del_admin(data, ctx, by):
    sup = db.superadmin(conn)
    others = [a for a in db.list_admins(conn) if a != sup]      # суперадмина убрать нельзя
    if not others:
        amm.post(data["channel_id"], T.ADM_ADMIN_NO_OTHERS, root_id=data["root"])
        return
    amm.open_dialog(data.get("trigger_id"), {
        "callback_id": "admdeladmin", "title": T.ADM_REMOVE_TITLE,
        "submit_label": T.ADM_REMOVE_SUBMIT, "introduction_text": _change_intro(by),
        "state": amm.pack({"uid": data.get("user_id"), "ch": data["channel_id"],
                          "post": data.get("post_id"), "root": data["root"]}),
        "elements": [{"display_name": T.ADM_REMOVE_WHO, "name": "who", "type": "select",
                      "options": [{"text": f"@{a}", "value": a} for a in others]}]})


def _dlg_adm_admins(data, st, sub, by):
    """Отправка окон «Новый администратор» / «Убрать администратора»."""
    add = data.get("callback_id") == "admaddadmin"
    change = admin.change_admins(conn, cfg, amm, "add" if add else "remove",
                                 _field(sub, "nick", 64) if add else _field(sub, "who", 64), by)
    if not change.ok:
        return {"errors": {"nick" if add else "who": change.text}}
    amm.post(st["ch"], change.text, root_id=st.get("root") or st.get("post"))
    _after_change(change, by)
    _refresh_admins(st.get("post"), by)
    return None


def _adm_close_request(data, ctx, by):
    """Суперадмин блокирует решение / подавший отзывает своё: кнопкой под уведомлением
    либо выбором в разделе «Админы»."""
    try:
        req_id = int(ctx.get("selected_option") or ctx.get("req"))
    except (TypeError, ValueError):
        return None
    fn = admin.block if ctx["action"] == "admblock" else admin.withdraw
    change = fn(conn, req_id, by)
    _after_change(change, by)
    if ctx.get("view") == "admins":              # выбрано в разделе «Админы» — ответ в его тред
        amm.post(data["channel_id"], change.text, root_id=data["root"])
        return _update(admin.admins_view(conn, amm, cfg, by).atts)
    if not change.ok:                            # кнопка под уведомлением: решение уже закрыто
        amm.post(data["channel_id"], change.text, root_id=data["root"])
        return None
    return _update([{"text": change.text}])      # уведомление заменяем итогом, кнопка исчезает


def _adm_transfer(data, ctx, by):
    """«Передать права суперадмина»: окно с выбором админа (только суперадмину)."""
    if not admin.is_super(conn, by):
        amm.post(data["channel_id"], T.ADM_SUPER_ONLY.format(super=db.superadmin(conn) or "—"),
                root_id=data["root"])
        return
    others = [a for a in db.list_admins(conn) if a != by]
    if not others:
        amm.post(data["channel_id"], T.ADM_TRANSFER_NOT_ADMIN, root_id=data["root"])
        return
    amm.open_dialog(data.get("trigger_id"), {
        "callback_id": "admtransfer", "title": T.ADM_TRANSFER_TITLE,
        "submit_label": T.ADM_TRANSFER_SUBMIT, "introduction_text": T.ADM_TRANSFER_INTRO,
        "state": amm.pack({"uid": data.get("user_id"), "ch": data["channel_id"],
                          "post": data.get("post_id"), "root": data["root"]}),
        "elements": [{"display_name": T.ADM_TRANSFER_WHO, "name": "who", "type": "select",
                      "options": [{"text": f"@{a}", "value": a} for a in others]}]})


def _dlg_adm_transfer(data, st, sub, by):
    ok, text = admin.transfer_superadmin(conn, _field(sub, "who", 64), by)
    if not ok:
        return {"errors": {"who": text}}
    amm.post(st["ch"], text, root_id=st.get("root") or st.get("post"))
    who = db.superadmin(conn)
    # кто суперадмин, должны знать все админы: именно он блокирует решения
    threading.Thread(target=_tell_admins, daemon=True,
                     args=(T.ADM_TRANSFER_NOTICE.format(who=who, by=by), (by,))).start()
    _refresh_admins(st.get("post"), by)
    return None


def _admin_requests_loop():
    """Фоновый поток: приводит в исполнение решения об админах, у которых истёк период
    охлаждения, и рассылает их исходы. Проверка раз в минуту; если бот не работал в момент
    срока — решение вступит в силу при запуске."""
    while True:
        try:
            for req, result, reason in admin.apply_due(
                    conn, find_user=lambda u: amm.find_user(username=u)):
                _announce_outcome(req, result, reason)
        except Exception as ex:
            log.warning("решения об админах: сбой: %s", ex)
        time.sleep(60)


# действие кнопки -> обработчик (data, ctx) -> ответ интеграции или None
USER_ACTIONS = {"find": _act_find, "search": _act_search, "pick": _act_pick, "redo": _act_redo}
USER_ACTIONS.update({a: _act_file for a in FILE_KINDS + ("all", "video")})
# действия панели -> обработчик (data, ctx, ник админа); права проверяются перед вызовом
ADMIN_ACTIONS = {
    "admpanel": _adm_panel, "admfind": _adm_find, "admcard": _adm_card, "admfile": _adm_file,
    "admprotect": _adm_protect, "admunprotect": _adm_protect, "admdelete": _adm_delete,
    "admrestart": _adm_restart,
    "admholds": _adm_section(lambda by: admin.holds_view(conn, amm)),
    "admupcoming": _adm_section(lambda by: admin.upcoming_view(conn, amm)),
    "admkept": _adm_section(lambda by: admin.kept_view(conn, amm)),
    "admadmins": _adm_section(lambda by: admin.admins_view(conn, amm, cfg, by)),
    "admlog": _adm_section(lambda by: admin.log_view(conn)),
    "admmemory": _adm_section(lambda by: admin.memory_view(conn, cfg)),
    "admaddadmin": _adm_add_admin, "admdeladmin": _adm_del_admin,
    "admblock": _adm_close_request, "admwithdraw": _adm_close_request,
    "admtransfer": _adm_transfer,
    "admcampaigns": _adm_campaigns, "admmailing": _adm_campaigns, "admcheckrcpt": _adm_checkrcpt,
    "admcampstart": _adm_campstart,
    "admcamppause": _adm_camppause, "admcampresume": _adm_camppause,
    "admcamprefresh": _adm_camprefresh, "admcampprogress": _adm_campprogress,
    "admdelstop": _adm_deletions, "admdelgo": _adm_deletions,
}
USER_DIALOGS = {"find_video": _dlg_find, "search": _dlg_search}
ADMIN_DIALOGS = {"admfind": _dlg_adm_find, "admdelete": _dlg_adm_delete,
                 "admaddadmin": _dlg_adm_admins, "admdeladmin": _dlg_adm_admins,
                 "admtransfer": _dlg_adm_transfer, "admcampstart": _dlg_adm_campstart}


# =========================================================================
#  HTTP: нажатия кнопок и модалки
# =========================================================================

def _authorized(expected):
    """Проверить токен в query (?t=...). Так отсекаем запросы не по нашему URL.
    Если секрет не задан в конфиге — пропускаем (но это НЕ рекомендуется в проде)."""
    if not expected:
        return True
    return hmac.compare_digest((request.args.get("t") or "").encode(), expected.encode())


@app.route("/action", methods=["POST"])
def action():
    """Callback интерактивных кнопок и выпадающих списков."""
    if not _authorized(mm.secret):
        log.warning("/action: запрос с %s с неверным секретом в адресе — отклонён "
                    "(BUTTON_SECRET у кнопки и у бота разный?)", _peer())
        return jsonify({"error": "unauthorized"}), 401
    data = request.get_json(force=True, silent=True)
    if not isinstance(data, dict):            # мусор вместо JSON-объекта — не наш запрос
        data = {}
    ctx = data.get("context") or {}
    act = str(ctx.get("action") or "") if isinstance(ctx, dict) else ""
    log.info("нажатие: %s от %s (с %s)", act or "?", _who(data.get("user_id")), _peer())
    client = None                 # бот, в чьей личке нажали (известен после проверок)
    try:
        if act not in USER_ACTIONS and act not in ADMIN_ACTIONS:
            return jsonify({})
        if not mm.signed(ctx):
            log.warning("/action %s: неверная подпись — отклонено", act)
            return jsonify({})
        # админские кнопки живут в личке с админ-ботом, остальные — с основным
        dm_bot = amm if act in ADMIN_ACTIONS else mm
        if not _own_dm(dm_bot, data.get("user_id"), data.get("channel_id")):
            log.warning("/action %s: запрос не из ЛС пользователя — отклонено", act)
            return jsonify({})
        client = dm_bot
        if act in ADMIN_ACTIONS:
            # кнопки панели бывают в тредах — отвечаем в тот же тред
            data["root"] = _thread_root(data.get("post_id"))
            by = _admin_name(data.get("user_id"))
            if not by:
                amm.post(data["channel_id"], T.ADMIN_ONLY, root_id=data["root"])
                return jsonify({})
            return jsonify(ADMIN_ACTIONS[act](data, ctx, by) or {})
        return jsonify(USER_ACTIONS[act](data, ctx) or {})
    except Exception:
        log.exception("/action %s не обработан", act)
        if client is not None:    # запрос проверен — скажем человеку, а не оставим ждать молча
            try:
                client.post(data["channel_id"], T.ACTION_FAIL,
                            root_id=data.get("root") or data.get("post_id"))
            except Exception as ex:
                log.warning("/action %s: ответ о сбое не отправлен: %s", act, ex)
    return jsonify({})            # Tag ждёт быстрый 200


@app.route("/dialog", methods=["POST"])
def dialog():
    """Отправка модалки. Ошибки заполнения возвращаем в саму модалку (errors)."""
    if not _authorized(mm.dialog_token):
        log.warning("/dialog: запрос с %s с неверным токеном в адресе — отклонён",
                    _peer())
        return jsonify({"error": "unauthorized"}), 401
    data = request.get_json(force=True, silent=True)
    if not isinstance(data, dict):
        data = {}
    if data.get("cancelled"):
        return jsonify({})
    cb = data.get("callback_id")
    log.info("окно: %s от %s", cb if isinstance(cb, str) else "?", _who(data.get("user_id")))
    st = mm.unpack(data.get("state"))
    # state подписан и привязан к пользователю: чужую или поддельную форму не принимаем
    if not st or st.get("uid") != data.get("user_id") or not st.get("ch"):
        return jsonify({"error": T.DIALOG_EXPIRED})
    sub = data.get("submission")
    if not isinstance(sub, dict):
        sub = {}
    if cb not in ADMIN_DIALOGS and cb not in USER_DIALOGS:
        return jsonify({})
    # Одна открытая форма — одна отправка: иначе её через API Tag отправляют сколько угодно
    # раз (например, «Удалить видео» — два удаления разом). Ошибка в полях форму не тратит.
    if not _take_form(st):
        return jsonify({"error": T.DIALOG_USED})
    result = None
    try:
        if cb in ADMIN_DIALOGS:
            by = _admin_name(st["uid"])
            if not by:
                result = {"error": T.ADMIN_ONLY}
            else:
                result = ADMIN_DIALOGS[cb](data, st, sub, by) or {}
        else:
            result = USER_DIALOGS[cb](data, st, sub) or {}
    except FieldError as ex:
        result = {"errors": {ex.args[0]: ex.args[1]}}
    except Exception:
        log.exception("/dialog %s не обработан", cb)
        result = {"error": T.DIALOG_FAIL}
    finally:
        if result is None or result.get("errors") or result.get("error"):
            _release_form(st)                    # форма не принята — её можно отправить снова
    return jsonify(result)


_forms_lock = threading.Lock()
_used_forms = {}        # номер отправленной формы -> до какого времени помнить (её срок)


def _take_form(st):
    """Занять номер формы (state.n). False — эту форму уже отправили. Формы без номера (открыты
    до обновления бота) принимаем: их срок — час. Помним в памяти: после перезапуска бота форму,
    открытую до него, можно отправить ещё раз в пределах её срока."""
    n = st.get("n")
    if not n:
        return True
    now = time.time()
    with _forms_lock:
        for k in [k for k, until in _used_forms.items() if until < now]:
            del _used_forms[k]
        if n in _used_forms:
            return False
        _used_forms[n] = float(st.get("exp") or now + 3600)
        return True


def _release_form(st):
    with _forms_lock:
        _used_forms.pop(st.get("n"), None)


@app.route("/health", methods=["GET"])
def health():
    return "ok", 200


# =========================================================================
#  WEBSOCKET: сообщение боту в ЛС -> команда админа либо меню
# =========================================================================

def _is_admin_command(text):
    return any(r.match(text) for r in (RE_PANEL, RE_RESTART, RE_NEWADMIN, RE_REMEMBER, RE_DELETE))


def _try_admin_command(text, user_id, channel_id):
    """Разобрать и выполнить админ-команду (отвечает админ-бот). Возвращает True, если это
    была команда."""
    if not _is_admin_command(text):
        return False
    by = _admin_name(user_id)
    if not by:
        amm.post(channel_id, T.ADMIN_ONLY)
        return True
    m_new, m_rem, m_del = RE_NEWADMIN.match(text), RE_REMEMBER.match(text), RE_DELETE.match(text)
    if RE_PANEL.match(text):
        amm.post(channel_id, message="", props={"attachments": admin.panel(conn, cfg, amm)})
    elif RE_RESTART.match(text):
        amm.post(channel_id, admin.restart(conn, by)[1])
    elif m_new:                                  # тот же путь, что кнопка «Добавить админа»
        change = admin.change_admins(conn, cfg, amm, "add", m_new.group(1), by)
        amm.post(channel_id, change.text)
        _after_change(change, by)
    elif m_rem:
        amm.post(channel_id, admin.protect(conn, m_rem.group(1).strip(), by)[1])
    else:
        amm.post(channel_id, admin.delete_video(conn, cfg, talk, m_del.group(1).strip(), by)[1])
    return True


def _on_user_bot_message(text, user_id, channel_id):
    """Сообщение ОСНОВНОМУ боту: меню. Админ-команды он выполняет, только пока отдельного
    админ-бота нет; иначе подсказывает админу, какому боту писать."""
    if amm is mm:
        if _try_admin_command(text, user_id, channel_id):
            return
    elif _is_admin_command(text):
        mm.post(channel_id, T.ADMIN_MOVED.format(bot=amm.username or "админ-бот")
                if _admin_name(user_id) else T.ADMIN_ONLY)
        return
    _menu_for(channel_id, user_id)


def _on_admin_bot_message(text, user_id, channel_id):
    """Сообщение АДМИН-БОТУ: команда, а на любой другой текст — панель. Только админам."""
    if _try_admin_command(text, user_id, channel_id):
        return
    if not _admin_name(user_id):
        amm.post(channel_id, T.ADMIN_ONLY)
        return
    amm.post(channel_id, message="", props={"attachments": admin.panel(conn, cfg, amm)})


async def _handle_event(raw, client, on_message):
    try:
        event = json.loads(raw)
    except (TypeError, ValueError):
        return
    if event.get("event") != "posted":
        return
    d = event.get("data", {})
    # общаемся ТОЛЬКО в ЛС (channel_type == "D")
    if d.get("channel_type") != "D":
        return
    try:
        post = json.loads(d["post"])
    except (KeyError, TypeError, ValueError):
        return
    if post.get("user_id") == client.bot_user_id:  # не отвечаем на свои же посты
        return
    if str(post.get("type") or "").startswith("system_"):
        return
    if str((post.get("props") or {}).get("from_bot") or "").lower() == "true":
        return                                     # ботам не отвечаем: два бота зациклились бы
    # Всё, что ходит в сеть (профиль для лога, сам обработчик — Tag/Talk через requests),
    # — в отдельном потоке: event loop остаётся свободным и отвечает на ping сервера.
    # Если бы он стоял, пока Tag отвечает медленно, MM закрыл бы соединение и сообщения
    # за время переподключения потерялись. Ждём поток здесь же — порядок сообщений
    # сохраняется.
    await asyncio.to_thread(_process_post, post, client, on_message)


def _process_post(post, client, on_message):
    """Личное сообщение боту (в потоке). Ошибка одного сообщения (напр. сбой сети к Tag)
    НЕ роняет WebSocket-сессию."""
    try:
        text = (post.get("message") or "").strip()
        # Текст человека в лог не пишем (это личная переписка): только админ-команду — она
        # служебная и нужна для разбора — или длину.
        what = text[:100] if _is_admin_command(text) else f"текст, {len(text)} симв."
        log.info("сообщение боту @%s от %s: %s", client.username, _who(post.get("user_id")), what)
        on_message(text, post["user_id"], post["channel_id"])
    except Exception:
        log.exception("обработка сообщения от %s не удалась", post.get("user_id"))


_WS_RETRY_SEC = 5
# Пока Tag недоступен, повтор каждые 5 с; в лог — первая неудача и дальше раз в минуту.
_WS_LOG_EVERY = 12


def _is_hello(raw):
    """Событие hello: сервер принял аутентификацию — соединение рабочее."""
    try:
        return json.loads(raw).get("event") == "hello"
    except (TypeError, ValueError, AttributeError):
        return False


async def _ws_loop(client, on_message):
    """Слушать ЛС одного бота (у каждой учётки Tag — своё WebSocket-соединение).

    Связь держится вечно: при обрыве — повтор каждые 5 с. Рабочим соединение считается
    после события hello (сервер принял токен): так обрывы сразу после подключения
    (например, неверный токен) не превращаются в пару строк лога каждые 5 с."""
    ws_scheme = "wss" if client.scheme == "https" else "ws"
    url = f"{ws_scheme}://{client.host}:{client.port}/api/v4/websocket"
    if client.scheme == "https":
        sslctx = ssl.create_default_context()
        if not client.verify:
            sslctx.check_hostname = False
            sslctx.verify_mode = ssl.CERT_NONE
        connect_kwargs = {"ssl": sslctx}
    else:
        connect_kwargs = {}

    import websockets
    failures = 0
    while True:
        try:
            async with websockets.connect(url, **connect_kwargs) as ws:
                # аутентификация бота в сокете
                await ws.send(json.dumps({"seq": 1, "action": "authentication_challenge",
                                          "data": {"token": client.token}}))
                online = False
                async for raw in ws:
                    if not online and _is_hello(raw):
                        online = True
                        if failures:
                            log.info("WebSocket @%s: связь восстановлена (неудачных попыток: %d)",
                                     client.username, failures)
                        else:
                            log.info("WebSocket подключён (@%s): %s", client.username, url)
                        failures = 0
                    await _handle_event(raw, client, on_message)
            reason = "соединение закрыто сервером"
        except Exception as ex:
            reason = f"{type(ex).__name__}: {' '.join(str(ex).split())[:200]}"
        failures += 1
        if failures == 1 or failures % _WS_LOG_EVERY == 0:
            log.warning("WebSocket @%s: нет связи (%s) — переподключаюсь каждые %d с (попытка %d)",
                        client.username, reason, _WS_RETRY_SEC, failures)
        await asyncio.sleep(_WS_RETRY_SEC)


def _run_ws(client, on_message):
    """Поток websocket одного бота. Сеть его цикл переживает сам; если же сломалось что-то
    другое — не умираем молча (бот перестал бы видеть личку, а /health отвечал бы «ok»), а
    поднимаем цикл заново."""
    while True:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(_ws_loop(client, on_message))
        except BaseException:
            log.exception("WebSocket @%s: цикл упал — перезапускаю через %d с",
                          client.username, _WS_RETRY_SEC)
        finally:
            loop.close()
        time.sleep(_WS_RETRY_SEC)


def _bind_admins():
    """Админов без закреплённой учётки (ADMIN_USERNAME из .env, прежняя версия) — закрепить за
    учёткой, у которой этот ник сейчас. Ника нет в Tag — предупреждение: права достанутся тому,
    кто первым придёт с этим ником."""
    for name, uid in db.admin_targets(conn):
        if uid:
            continue
        try:
            db.bind_admin(conn, name, amm.find_user(username=name)["id"])
        except Exception as ex:
            log.warning("админ @%s не закреплён за учёткой Tag (%s) — закрепится при его первом "
                        "действии; проверь, что ник верный", name, ex)


_TMP_VIDEO = "talkbot_video_"     # свои временные видео — только с этим началом имени


def _clean_tmp_videos():
    """Видео, которое бот отдавал пользователю, лежит во временной папке до отправки; если бот
    убили посреди отправки, файл остаётся (до гигабайтов). При старте их хозяев уже нет.
    Убираем только свои файлы: без Docker временная папка общая, и чужие .mp4 трогать нельзя."""
    tmp = tempfile.gettempdir()
    n = 0
    for name in os.listdir(tmp):
        if name.startswith(_TMP_VIDEO) and name.endswith(".mp4"):
            try:
                os.remove(os.path.join(tmp, name))
                n += 1
            except OSError:
                pass
    if n:
        log.warning("из %s убраны остатки отправки видео: %d файлов", tmp, n)


# =========================================================================
#  ТОЧКА ВХОДА
# =========================================================================

def main():
    log_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
    os.makedirs(log_dir, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-5s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[RotatingFileHandler(os.path.join(log_dir, "bot.log"),
                                      maxBytes=50 * 1024 * 1024, backupCount=5, encoding="utf-8"),
                  logging.StreamHandler()])
    # werkzeug пишет строку каждого запроса (с ?t=<секрет>) — глушим access-лог,
    # чтобы BUTTON_SECRET не утекал в bot.log.
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    # Ошибки — одной строкой (трейсбек сворачивается); LOG_TRACEBACKS=1 — полные трейсбеки.
    if logsetup.condense_tracebacks():
        log.warning("LOG_TRACEBACKS=1 — в логах будут полные трейсбеки (режим отладки)")

    instance.hold(cfg.db_path, "bot")      # второй бот на той же базе отвечал бы вторым голосом
    bots = [("бот", "BOT_TOKEN", mm)] + ([("админ-бот", "ADMIN_BOT_TOKEN", amm)] if amm is not mm else [])
    for name, var, client in bots:
        try:
            client.login()
        except Exception as ex:
            raise SystemExit(f"[!] {name}: не удалось подключиться к Tag ({client.api}): {ex}\n"
                             f"    Проверь URL/PORT/{var}/сеть (VPN) и запусти снова.")
        log.info("%s запущен: @%s (id=%s), Tag=%s", name, client.username, client.bot_user_id,
                 client.api)
    if amm is mm:
        log.warning("ADMIN_BOT_TOKEN не задан — отдельного админ-бота нет: админ-панель и "
                    "админ-команды работают в основном боте.")
    if not mm.secret:
        log.warning("BUTTON_SECRET не задан — эндпоинты /action и /dialog открыты без "
                    "проверки адреса. Задай BUTTON_SECRET в .env для защиты.")
    # суперадмин: хранится в БД; ADMIN_USERNAME назначает его при первом запуске и когда
    # значение в .env изменили (см. admin.bootstrap_superadmin)
    sup = admin.bootstrap_superadmin(conn, cfg)
    if sup:
        log.info("суперадмин: @%s; админов всего: %d", sup, len(db.list_admins(conn)))
    else:
        log.warning("ADMIN_USERNAME не задан — суперадмина нет, админ-панель и команды "
                    "(archiever_admin, restart_passed, newadmin/remember/delete) недоступны.")

    _bind_admins()
    _clean_tmp_videos()
    threading.Thread(target=_run_ws, args=(mm, _on_user_bot_message), daemon=True).start()
    if amm is not mm:
        threading.Thread(target=_run_ws, args=(amm, _on_admin_bot_message), daemon=True).start()
    threading.Thread(target=_admin_requests_loop, name="admin-requests", daemon=True).start()
    threading.Thread(target=_redo_results_loop, name="redo-results", daemon=True).start()
    threading.Thread(target=_campaigns_loop, name="campaign-progress", daemon=True).start()
    app.run(host="0.0.0.0", port=cfg.mm.button_port)


if __name__ == "__main__":
    main()

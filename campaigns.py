"""
campaigns.py — массовые действия по кнопке суперадмина: единоразовая рассылка о старых записях
(old_records_mail) и первая волна удаления старых видео (backlog_delete).

Жизнь кампании: waiting (ждёт срока) -> ready (готова, ждёт кнопки) -> running <-> paused -> done.
Демон готовит кампании и ведёт их (потоки mail_loop и state_loop), кнопки и сообщение хода —
бот: он меняет состояние в той же базе.

Рассылка о старых записях:
  1. Бэклог старых записей обработан, рассылка включена (SEND_TO_TAG / SEND_TO_MAIL) — демон НЕ
     шлёт сам, а заводит кампанию «готова» и пишет суперадмину: сколько получателей, скорость,
     сколько займёт, окно — с кнопкой «▶ Начать рассылку». Напоминание — раз в сутки.
  2. Идёт: пользователи порциями по BATCH по порядку id (курсор — в кампании, перезапуск
     продолжает с того же места), только в окне рассылки, через каналы Tag и почты (throttle):
     общая скорость, замедление, пауза канала. Перед каждым — состояние кампании: пауза —
     после текущего сообщения. Итог каждого — отметка пользователя и счётчики кампании одной
     транзакцией. В ЛС — номер кампании: потерянный ответ Tag или падение между отправкой и
     отметкой не дают дубля (сообщение ищется в личке).
  3. «Нет в Tag» / учётка отключена — сразу в недоставленные. Сбой — повтор по лестнице
     RETRY_DELAYS_MIN после основного прохода; после всей лестницы — без него.
  4. Конец: флаг «все уведомлены», бэклог помечается волной удаления (срок — через
     DELETE_AFTER_NOTIFICATION) и заводится кампания удаления «ждёт срока»; админам — итог.
     Не дошла ни до кого и дело в сбоях — пауза и тревога (недоставленные получат её заново).
  Репетиция (TAG_TEST_RECIPIENTS): реально получают только перечисленные (и письма — только им),
  остальным — строка в лог; отметки «уведомлён» не ставятся.

Удаление старых видео: срок наступил — «готова» и суперадмину сводка с первыми записями и
кнопкой «▶ Начать удаление»; пока кампания не идёт, видео волны не удаляются (db._phase_where);
идёт — их берёт пул удаления (pipeline.delete_in_talk); не осталось — «готово», итог админам.
"""

import json
import logging
from datetime import datetime, timedelta, timezone

import config
import db
import texts
import throttle
from mm_client import UserUnavailable, direct_429
from util import err, md, one_line, parse_dt, username_from_email

log = logging.getLogger("talk")

MAIL, DELETE = "old_records_mail", "backlog_delete"
WAITING, READY, RUNNING, PAUSED, DONE = "waiting", "ready", "running", "paused", "done"
OLD_RECORDS_FLAG = "old_records_all_notified"      # то же, что pipeline.OLD_RECORDS_FLAG
CHANNELS_META = "channels_state"                   # meta: состояние каналов для бота и панели

BATCH = 500             # пользователей за одно чтение из базы
MAIL_TICK_SEC = 5       # поток рассылки: как часто проверять, не пора ли что-то делать
STATE_TICK_SEC = 10     # поток состояния: каналы, отметка демона, сроки, напоминания
REMIND_SEC = 24 * 3600  # кампания ждёт кнопки — напоминание суперадмину раз в сутки
STALE_SEC = 120         # демон не отмечался дольше — в сообщении хода «демон не отвечает»
STALL_SEC = 900         # кампания идёт, а прогресса нет столько — тревога суперадмину
SUMMARY_SEC = 300       # сводка каналов в лог — раз в столько секунд
OPS_KEEP_DAYS = 90      # почасовые счётчики каналов храним столько дней

# Разбудить главный цикл демона (ставит main): удаление волной идёт в его проходе, а без работы
# он спит до 5 мин — после кнопки «Начать удаление» ждать столько незачем.
wake = None
_running_seen = set()   # кампании удаления, которые уже видели идущими
_held_seen = {}         # стоп-кран удалений при прошлом служебном проходе

# Сообщение админам: tell(text, only_super=False, campaign=None) — campaign: строка кампании,
# к сообщению — кнопка «▶ Начать …». Ставит main (как pipeline.alert).
tell = None


def _tell(text, only_super=False, campaign=None):
    """Сообщение админам. False — не дошло ни до кого (Tag недоступен): стоит повторить."""
    if tell is None:
        log.warning(text)
        return True
    try:
        return tell(text, only_super=only_super, campaign=campaign) is not False
    except Exception as ex:
        log.warning("сообщение админам о кампании не ушло: %s", err(ex))
        return False


def _now():
    return datetime.now(timezone.utc)


# ---- оценки для людей ------------------------------------------------------------------------

def window_text(w):
    if not w or w[0] == w[1]:
        return "круглые сутки"
    (sh, sm), (eh, em) = w
    return f"{sh:02d}:{sm:02d}–{eh:02d}:{em:02d}"


def _window_share(w):
    """Какая доля суток приходится на окно."""
    if not w or w[0] == w[1]:
        return 1.0
    (sh, sm), (eh, em) = w
    return ((eh * 60 + em) - (sh * 60 + sm)) % 1440 / 1440


def duration_text(sec):
    if sec < 3600:
        return f"{max(1, round(sec / 60))} мин"
    if sec < 2 * 86400:
        h, m = divmod(round(sec / 60), 60)
        return f"{h} ч" + (f" {m} мин" if m else "")
    return f"{round(sec / 86400)} сут"


def mail_seconds_per_user(cfg):
    """Сколько в среднем уходит на одного получателя: Tag и письмо идут подряд одним потоком."""
    return ((cfg.tag_channel.interval if cfg.send_to_tag else 0)
            + (cfg.mail_channel.interval if cfg.send_to_mail else 0))


def mail_eta(cfg, n):
    return n * mail_seconds_per_user(cfg) / max(_window_share(cfg.notify_window), 1e-6)


def delete_eta(cfg, n):
    sec = n * cfg.delete_channel.interval / max(_window_share(cfg.delete_window), 1e-6)
    if cfg.real_delete and cfg.delete_max_per_day:
        sec = max(sec, (n / cfg.delete_max_per_day) * 86400)
    return sec


# ---- подготовка: «готова», «ждёт срока», напоминания, конец удаления -------------------------

def _announce(ctx, camp):
    """Сообщить суперадмину, что кампания ждёт кнопки (и сколько займёт)."""
    cfg = ctx.cfg
    if camp["kind"] == MAIL:
        if camp["rehearsal"]:
            mode = " (РЕПЕТИЦИЯ: сообщения получат только " + ", ".join(
                "@" + n for n in cfg.tag_test_recipients) + ")"
        else:
            mode = ""
        chans = [c for c, on in (("Tag", cfg.send_to_tag), ("почта", cfg.send_to_mail)) if on]
        text = texts.ADMIN_CAMPAIGN_READY_MAIL.format(
            n=camp["total"], mode=mode + f" — {' и '.join(chans)}. " + _check_line(ctx.db, cfg),
            pace=f"{throttle.fmt_pace(mail_seconds_per_user(cfg))} на человека",
            eta=duration_text(mail_eta(cfg, camp["total"])), window=window_text(cfg.notify_window))
    else:
        st = db.wave_stats(ctx.db, camp["id"])
        sample = "\n".join(
            f"• `{r['recording_key']}` — {(r.get('created_date') or '')[:10]} — "
            f"{md(one_line(r.get('title') or '—'))[:120]}"
            for r in db.wave_sample(ctx.db, camp["id"])) or "—"
        limit = (f", не больше {cfg.delete_max_per_day} в сутки"
                 if cfg.real_delete and cfg.delete_max_per_day else "")
        text = texts.ADMIN_CAMPAIGN_READY_DELETE.format(
            n=st["left"], mode="REAL_DELETE=1 — удаление настоящее" if cfg.real_delete
            else "REAL_DELETE=0 — имитация, видео останутся", pace=throttle.fmt_pace(
                cfg.delete_channel.interval), eta=duration_text(delete_eta(cfg, st["left"])),
            limit=limit, window=window_text(cfg.delete_window), sample=sample)
    if _tell(text, only_super=True, campaign=camp):
        # не дошло (Tag лежит) — отметки нет, служебный проход повторит через 10 с (_remind)
        db.campaign_update(ctx.db, camp["id"], reminded_at=_now().isoformat())


def _prepare_mail(ctx, now=None):
    """Завести рассылку о старых записях («готова»), когда для неё всё готово."""
    cfg = ctx.cfg
    now = now or _now()
    if db.get_meta(ctx.db, OLD_RECORDS_FLAG) == "1":
        return                                          # уже разослана
    need_tag, need_mail = cfg.send_to_tag, cfg.send_to_mail
    if not (need_tag or need_mail):
        return                                          # сухой прогон — слать некуда
    rehearsal = bool(cfg.tag_test_recipients)
    last = db.campaign_last(ctx.db, MAIL)
    if last and last["state"] != DONE:
        if last["state"] == READY and bool(last["rehearsal"]) != rehearsal:
            # пока не нажали «Начать» — режим берём из .env (репетицию включили или убрали)
            db.campaign_update(ctx.db, last["id"], expect_state=READY, rehearsal=int(rehearsal),
                               total=_mail_total(ctx, rehearsal))
            _announce(ctx, db.campaign(ctx.db, last["id"]))
        return
    if last and last["rehearsal"] and rehearsal:
        return                                          # репетиция прошла — ждём боевой
    cutoff = (now - timedelta(days=cfg.delete_video_age_days)).isoformat()
    if db.backlog_pending_count(ctx.db, cutoff) > 0:
        return                                          # бэклог ещё обрабатывается
    if not db.users_count(ctx.db):
        return                                          # пользователей ещё нет
    total = _mail_total(ctx, rehearsal)
    if not total and not rehearsal:
        finish_mail(ctx, None)                          # уведомлены все (прежней версией)
        return
    cid = db.campaign_create(ctx.db, MAIL, READY, total=total, rehearsal=rehearsal)
    log.info("кампания %d: рассылка о старых записях готова (получателей %d%s) — ждёт кнопки "
             "суперадмина", cid, total, ", репетиция" if rehearsal else "")
    check_recipients(ctx)                           # прогноз: кто есть в Tag — в сообщение и панель
    _announce(ctx, db.campaign(ctx.db, cid))


CHECK_BATCH = 200                       # ников за один запрос к Tag
CHECKED_META = "recipients_checked_at"  # meta: когда последний раз проверяли получателей в Tag
CHECK_REQUEST_META = "recipients_check_requested"   # meta: «1» — админ попросил перепроверить


def check_recipients(ctx, stop=None):
    """Проверка получателей в Tag до рассылки — для прогноза в панели: кто есть, кто отключён,
    кого нет. По нику из почты (ник в Tag = тело почты), пачками через POST /users/usernames и
    через канал Tag (скорость общая с рассылкой); почта найденного сверяется — тёзка из другого
    домена считается «нет в Tag». Сама рассылка ищет человека по почте, как раньше: это только
    оценка. Итог — users.tag_status. False — проверить не удалось (Tag недоступен)."""
    if ctx.mm is None:
        return False
    now = _now().isoformat()
    last = 0
    try:
        while not (stop is not None and stop.is_set()):
            batch = db.users_after(ctx.db, last, CHECK_BATCH)
            if not batch:
                break
            nicks = {u["id"]: username_from_email(u.get("email")) for u in batch}
            names = sorted({n for n in nicks.values() if n})
            found = {}
            if names:
                with throttle.slot(_channel(ctx, "tag")) as op, direct_429():
                    try:
                        found = {str(f.get("username") or "").lower(): f
                                 for f in ctx.mm.users_by_usernames(names)}
                    except Exception as ex:
                        throttle.judge(op, ex)
                        raise
                    op.ok()
            rows = []
            for u in batch:
                nick, email = nicks[u["id"]], (u.get("email") or "").strip().lower()
                tag = found.get(nick) if nick else None
                seen = str((tag or {}).get("email") or "").strip().lower()
                if not nick:
                    status = "no_email"
                elif tag is None or (seen and seen != email):
                    status = "missing"
                elif tag.get("delete_at"):
                    status = "inactive"
                else:
                    status = "active"
                rows.append((status, now, u["id"]))
            db.set_tag_statuses(ctx.db, rows)
            last = batch[-1]["id"]
    except throttle.Stopped:
        return False
    except Exception as ex:
        log.warning("проверка получателей в Tag не удалась: %s", err(ex))
        return False
    db.set_meta(ctx.db, CHECKED_META, now)
    log.info("проверка получателей в Tag окончена: %s", db.users_overview(
        ctx.db, need_tag=ctx.cfg.send_to_tag, need_mail=ctx.cfg.send_to_mail))
    return True


def _check_line(conn, cfg, ov=None):
    """Строка «проверка в Tag: есть …» для панели и сообщения «готова»."""
    if db.get_meta(conn, CHECK_REQUEST_META) == "1":
        return texts.MAILING_CHECK_PENDING
    when = parse_dt(db.get_meta(conn, CHECKED_META))
    if not when:
        return texts.MAILING_CHECK_NONE
    ov = ov or db.users_overview(conn, need_tag=cfg.send_to_tag, need_mail=cfg.send_to_mail)
    return texts.MAILING_CHECK.format(
        when=when.astimezone().strftime("%d.%m %H:%M"), n=_num(ov["active"]),
        held=_num(ov["inactive"]), left=_num(ov["missing"]), failing=_num(ov["no_email"]),
        total=_num(ov["unchecked"]))


def _mail_total(ctx, rehearsal):
    cfg = ctx.cfg
    if rehearsal:
        return db.users_count(ctx.db)
    return db.users_count(ctx.db, need_tag=cfg.send_to_tag, need_mail=cfg.send_to_mail)


def housekeeping(ctx, now=None):
    """Поток состояния, раз в STATE_TICK_SEC: состояние каналов — в meta (сообщение хода и
    панель); отметка демона у идущих кампаний; удаление: срок наступил — «готова», ничего не
    осталось — «готово»; напоминания о кампаниях, которые ждут кнопки."""
    now = now or _now()
    chans = {}
    if ctx.channels:
        chans = {name: ch.snapshot() for name, ch in ctx.channels.items()}
        db.set_meta(ctx.db, CHANNELS_META, json.dumps(chans, ensure_ascii=False))
        flush_stats(ctx, chans, now)
        log_summary(ctx, chans, now)
    paused = db.deletions_paused(ctx.db)
    if _held_seen.get("paused") and not paused and wake is not None:
        wake()                                      # стоп-кран сняли — удаления сразу, а не через 5 мин
    _held_seen["paused"] = paused
    for camp in db.campaigns_open(ctx.db):
        if camp["state"] == RUNNING:
            watch_progress(ctx, camp, chans, now)
        if camp["state"] == RUNNING:
            db.campaign_update(ctx.db, camp["id"], heartbeat=now.isoformat())
        if camp["kind"] == DELETE:
            _advance_delete(ctx, camp, now)
        elif camp["state"] == READY:
            _remind(ctx, camp, now)


def _advance_delete(ctx, camp, now):
    if camp["state"] == WAITING:
        ready_at = parse_dt(camp.get("ready_at"))
        if ready_at and ready_at <= now and db.campaign_update(
                ctx.db, camp["id"], expect_state=WAITING, state=READY, ready_at=now.isoformat()):
            log.info("кампания %d: срок удаления старых видео наступил — ждёт кнопки суперадмина",
                     camp["id"])
            _announce(ctx, db.campaign(ctx.db, camp["id"]))
        return
    if camp["state"] == READY:
        _remind(ctx, camp, now)
        return
    if camp["state"] != RUNNING:
        _running_seen.discard(camp["id"])
        return
    if camp["id"] not in _running_seen:             # запустили или продолжили — за работу сразу
        _running_seen.add(camp["id"])
        if wake is not None:
            wake()
    st = db.wave_stats(ctx.db, camp["id"])
    if st["left"] == 0 and db.campaign_update(ctx.db, camp["id"], expect_state=RUNNING,
                                               state=DONE, finished_at=now.isoformat()):
        db.wave_release(ctx.db, camp["id"])
        log.info("кампания %d: удаление старых видео окончено: %s", camp["id"], st)
        _tell(texts.ADMIN_DELETE_DONE.format(n=st["deleted"] + st["simulated"],
                                             older=st["external"], missed_n=st["held"]))


def _remind(ctx, camp, now):
    if not camp.get("reminded_at"):
        _announce(ctx, camp)                        # снова «готова» (включили REAL_DELETE)
        return
    last = parse_dt(camp.get("reminded_at")) or parse_dt(camp.get("ready_at"))
    if last and (now - last).total_seconds() < REMIND_SEC:
        return
    since = parse_dt(camp.get("ready_at"))
    if _tell(texts.ADMIN_CAMPAIGN_REMIND.format(
            what=texts.CAMPAIGN_NAMES[camp["kind"]],
            when=since.astimezone().strftime("%d.%m %H:%M") if since else "—"),
            only_super=True, campaign=camp):
        db.campaign_update(ctx.db, camp["id"], reminded_at=now.isoformat())


# ---- рассылка о старых записях ---------------------------------------------------------------

def _state(ctx, campaign_id):
    camp = db.campaign(ctx.db, campaign_id)
    return camp["state"] if camp else None


def _channel(ctx, name):
    return (ctx.channels or {}).get(name)


def _send_tag(ctx, camp, u, name, check_since):
    """ЛС о старых записях одному человеку через канал Tag: "ok" / "refused" (нет в Tag,
    учётка отключена) / ("error", текст)."""
    login = u["login"]
    if ctx.mm is None:
        return "error", "Tag недоступен"
    text = texts.OLD_RECORDS_MESSAGE.format(name=md(name))
    with throttle.slot(_channel(ctx, "tag")) as op, direct_429():
        try:
            ctx.mm.send_old_records_dm(login, text, email=u.get("email"), campaign=camp["id"],
                                       sent_since_ms=check_since)
        except UserUnavailable as ex:
            op.refused()
            log.info("  [old-records] Tag: @%s — %s", login, ex)
            return "refused"
        except Exception as ex:
            throttle.judge(op, ex)
            log.warning("  [old-records] Tag: не удалось @%s: %s", login, err(ex))
            return "error", f"Tag: {err(ex)}"
        op.ok()
    log.info("  [old-records] Tag: @%s — отправлено", login)
    return "ok"


def _send_mail(ctx, u, name):
    """Письмо о старых записях через канал почты: "ok" / ("error", текст)."""
    text = texts.OLD_RECORDS_MESSAGE.format(name=one_line(name))
    with throttle.slot(_channel(ctx, "mail")) as op:
        try:
            from mailer import send_email
            sent = bool(send_email(texts.MAIL_SUBJECT_OLD, text, u["email"]))
        except Exception as ex:
            op.error(ex)
            log.warning("  [old-records] почта: сбой на %s: %s", u["email"], err(ex))
            return "error", f"почта: {err(ex)}"
        if not sent:
            op.error("письмо не отправлено")
            return "error", "почта: не отправлено"
        op.ok()
    return "ok"


def _retry_gap(delays, attempt):
    """Через сколько повторить после attempt-го сбоя: лестница RETRY_DELAYS_MIN считается от
    первого сбоя, поэтому между повторами — разница соседних отметок. None — лестница пройдена."""
    if attempt > len(delays):
        return None
    return delays[attempt - 1] - (delays[attempt - 2] if attempt > 1 else 0)


def _deliver(ctx, camp, u, recipients, retry=False, check_since=None):
    """Одному пользователю — по каналам, где ему ещё нужно (Tag, почта), и отметка итога."""
    cfg = ctx.cfg
    login = u["login"]
    cursor = None if retry else u["id"]
    rehearsal = bool(camp["rehearsal"])
    nick = username_from_email(u.get("email")) or login     # ник в Tag = тело почты до «@»
    if rehearsal and nick not in recipients and login not in recipients:
        log.info("  [old-records:репетиция] @%s — пропущен (не в TAG_TEST_RECIPIENTS)", login)
        db.campaign_user_result(ctx.db, camp["id"], login, counters={"skipped": 1}, cursor=cursor)
        return
    had_tag = bool(u.get("notified_of_old_records_tag"))
    had_mail = bool(u.get("notified_of_old_records_mail"))
    tag_todo = cfg.send_to_tag and (rehearsal or (not had_tag and not u.get("old_records_unreachable")))
    mail_todo = cfg.send_to_mail and bool(u.get("email")) and (rehearsal or not had_mail)
    if not (tag_todo or mail_todo):
        db.campaign_user_result(ctx.db, camp["id"], login, cursor=cursor)   # уведомлён раньше
        return
    name = u.get("first_name") or login
    if tag_todo and not u.get("email"):
        # без почты человека в Tag не найти надёжно: по нику пришло бы тёзке (см. find_user)
        log.info("  [old-records] Tag: @%s — нет почты, писать некому", login)
        tag = "refused"
    else:
        tag = _send_tag(ctx, camp, u, name, check_since) if tag_todo else None
    mail = _send_mail(ctx, u, name) if mail_todo else None
    counters, user = {}, {}
    if tag == "ok":
        counters["ok"] = 1
        user["notified_of_old_records_tag"] = 1
    elif tag == "refused":
        counters["unreachable"] = 1
        user["old_records_unreachable"] = 1
    if mail == "ok":
        counters["mail_ok"] = 1
        user["notified_of_old_records_mail"] = 1
    if "ok" in (tag, mail) and not (had_tag or had_mail):
        counters["people"] = 1
    errors = [r[1] for r in (tag, mail) if isinstance(r, tuple)]
    if errors:
        attempt = (u.get("old_records_attempts") or 0) + 1
        gap = _retry_gap(cfg.retry_delays_sec, attempt)
        user.update(old_records_attempts=attempt, old_records_error="; ".join(errors)[:300],
                    old_records_retry_at=(_now() + timedelta(seconds=gap)).isoformat()
                    if gap is not None else None)
    elif u.get("old_records_attempts"):
        user.update(old_records_attempts=0, old_records_retry_at=None, old_records_error=None)
    db.campaign_user_result(ctx.db, camp["id"], login, user=None if rehearsal else user,
                            counters=counters, cursor=cursor)


def run_mail(ctx, camp, stop):
    """Вести рассылку, пока она идёт: основной проход по пользователям порциями, затем повторы
    по лестнице. Возвращается при паузе, конце или остановке демона (stop)."""
    cfg = ctx.cfg
    cid = camp["id"]
    recipients = set(cfg.tag_test_recipients)
    if not (cfg.send_to_tag or cfg.send_to_mail):
        # рассылку выключили в .env: слать некуда. Не «окончена»: иначе флаг «все уведомлены» и волна
        # удаления встали бы без единого сообщения — только пауза, «▶ Продолжить» после включения
        db.campaign_update(ctx.db, cid, expect_state=RUNNING, state=PAUSED,
                           paused_at=_now().isoformat(), last_error=texts.CAMPAIGN_CHANNELS_OFF)
        log.warning("кампания %d: %s", cid, texts.CAMPAIGN_CHANNELS_OFF)
        return
    if not camp["rehearsal"] and recipients:
        db.campaign_update(ctx.db, cid, expect_state=RUNNING, state=PAUSED,
                           paused_at=_now().isoformat(), last_error=texts.CAMPAIGN_REHEARSAL_STOP)
        log.warning("кампания %d: %s", cid, texts.CAMPAIGN_REHEARSAL_STOP)
        return
    if camp["rehearsal"] and not recipients:
        _finish_rehearsal(ctx, camp)                    # репетицию убрали из .env — она окончена
        return
    started = parse_dt(camp.get("started_at")) or _now()
    since_ms = int((started - timedelta(hours=1)).timestamp() * 1000)
    first = True            # первый после (пере)запуска: мог получить ЛС без отметки — ищем её
    need = {"need_tag": cfg.send_to_tag, "need_mail": cfg.send_to_mail}
    max_attempts = len(cfg.retry_delays_sec)
    log.info("кампания %d: рассылка о старых записях идёт (с пользователя после id %d%s)",
             cid, camp["cursor"], ", репетиция" if camp["rehearsal"] else "")

    def may_go():
        if stop.is_set() or _state(ctx, cid) != RUNNING:
            return False
        if not config.in_window(datetime.now().astimezone(), cfg.notify_window):
            return False
        return True

    while not stop.is_set():
        camp = db.campaign(ctx.db, cid)
        if not camp or camp["state"] != RUNNING:
            return
        now_local = datetime.now().astimezone()
        if not config.in_window(now_local, cfg.notify_window):
            opens = config.next_open_local(now_local, cfg.notify_window)
            stop.wait(min(60.0, max(1.0, (opens - now_local).total_seconds())) if opens else 60.0)
            continue                                    # ждём окна рассылки
        batch = db.users_after(ctx.db, camp["cursor"], BATCH)
        if batch:
            for u in batch:
                if not may_go():
                    break
                _deliver(ctx, camp, u, recipients, check_since=since_ms if first else None)
                first = False
            continue
        if camp["rehearsal"]:
            _finish_rehearsal(ctx, camp)
            return
        due = db.users_retry_due(ctx.db, _now().isoformat(), max_attempts, **need, limit=BATCH)
        if due:
            for u in due:
                if not may_go():
                    break
                _deliver(ctx, camp, u, recipients, retry=True, check_since=since_ms)
            continue
        waiting, nxt, gave_up = db.users_retry_stats(ctx.db, max_attempts, **need)
        if waiting:
            wait = (parse_dt(nxt) - _now()).total_seconds() if parse_dt(nxt) else MAIL_TICK_SEC
            stop.wait(min(60.0, max(1.0, wait)))        # повторы по лестнице ещё впереди
            continue
        finish_mail(ctx, camp, gave_up)
        return


def _finish_rehearsal(ctx, camp):
    if db.campaign_update(ctx.db, camp["id"], expect_state=RUNNING, state=DONE,
                          finished_at=_now().isoformat()):
        camp = db.campaign(ctx.db, camp["id"])
        who = ", ".join("@" + n for n in ctx.cfg.tag_test_recipients) or "—"
        log.info("кампания %d: репетиция рассылки окончена", camp["id"])
        _tell(texts.ADMIN_REHEARSAL_DONE.format(who=who, n=camp["skipped"]))


def finish_mail(ctx, camp, gave_up=0):
    """Рассылка окончена (camp=None — уведомлять было некого: всех уведомила прежняя версия):
    флаг «все уведомлены», волна удаления бэклога и кампания удаления «ждёт срока»."""
    cfg = ctx.cfg
    now = _now()
    if camp and gave_up and db.users_notified_count(ctx.db) == 0:
        # не дошла ни до кого, и дело в сбоях — это поломка рассылки: удалять видео, никого не
        # предупредив, нельзя
        users = [u for u in db.users_old_records_missed(ctx.db, need_tag=cfg.send_to_tag,
                                                         need_mail=cfg.send_to_mail)
                 if u.get("old_records_error")]
        error = (users[0]["old_records_error"] if users else None) or "—"
        db.campaign_update(ctx.db, camp["id"], expect_state=RUNNING, state=PAUSED,
                           paused_at=now.isoformat(), last_error=error)
        _tell(texts.ADMIN_CAMPAIGN_STUCK.format(n=gave_up, error=error))
        return
    cutoff = (now - timedelta(days=cfg.delete_video_age_days)).isoformat()
    delete_at = now + timedelta(seconds=cfg.delete_delay_sec)
    # волна могла начаться в прошлый раз (сбой посреди пометки) — продолжаем её, а не заводим вторую
    prev = db.campaign_last(ctx.db, DELETE)
    if prev and prev["state"] == WAITING:
        wave = prev["id"]
        db.campaign_update(ctx.db, wave, ready_at=delete_at.isoformat())
    else:
        wave = db.campaign_create(ctx.db, DELETE, WAITING, ready_at=delete_at.isoformat())
    db.mark_backlog_for_deletion(ctx.db, cutoff, delete_at.isoformat(), wave=wave)
    n = db.wave_stats(ctx.db, wave)["total"]
    db.campaign_update(ctx.db, wave, total=n, **({"state": DONE, "finished_at": now.isoformat()}
                                                 if not n else {}))
    db.set_meta(ctx.db, "old_records_notified_at", now.isoformat())
    db.set_meta(ctx.db, OLD_RECORDS_FLAG, "1")
    if camp:
        db.campaign_update(ctx.db, camp["id"], state=DONE, finished_at=now.isoformat())
        camp = db.campaign(ctx.db, camp["id"])
    missed = db.users_old_records_missed(ctx.db, need_tag=cfg.send_to_tag,
                                         need_mail=cfg.send_to_mail)
    unreachable = (camp or {}).get("unreachable", 0)
    log.info("рассылка о старых записях окончена: флаг выставлен, волна удаления %d — %d записей, "
             "удалять можно с %s", wave, n, delete_at.isoformat())
    _tell(texts.ADMIN_OLD_RECORDS_DONE_NEW.format(
        users=db.users_notified_count(ctx.db), tag=(camp or {}).get("ok", 0),
        mail=(camp or {}).get("mail_ok", 0), missed_n=gave_up + unreachable,
        missed=", ".join("@" + u["login"] for u in missed) or "—", records=n,
        delete_at=delete_at.astimezone().strftime("%d.%m.%Y %H:%M")))


# ---- самоконтроль: почасовые счётчики, сводка в лог, «нет прогресса», утренний отчёт ---------

_flushed = {}           # канал -> счётчики, уже записанные в ops_stats
_summary = {"at": None, "base": {}}
_progress_seen = {}     # id кампании -> {"done": сделано, "since": с какого момента, "alerted": bool}


def _hour(now):
    return now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H")


def flush_stats(ctx, chans, now=None):
    """Прирост счётчиков каналов с прошлого раза — в почасовую таблицу ops_stats."""
    now = now or _now()
    for name, snap in chans.items():
        totals = snap.get("totals") or {}
        last = _flushed.get(name, {})
        delta = {k: totals.get(k, 0) - last.get(k, 0) for k in totals}
        if any(v > 0 for v in delta.values()):
            db.ops_add(ctx.db, _hour(now), name, delta)
        _flushed[name] = dict(totals)
    if now.minute == 0 and now.second < STATE_TICK_SEC:         # раз в час — чистка старого
        db.ops_prune(ctx.db, _hour(now - timedelta(days=OPS_KEEP_DAYS)))


def log_summary(ctx, chans, now=None, force=False):
    """Раз в SUMMARY_SEC — строка в лог: что каналы сделали за это время, их паузы, очереди."""
    now = now or _now()
    at = _summary["at"]
    if not force and at is not None and (now - at).total_seconds() < SUMMARY_SEC:
        return
    base = _summary["base"]
    _summary["at"], _summary["base"] = now, {n: dict(s.get("totals") or {}) for n, s in chans.items()}
    if at is None and not force:
        return                                              # первая точка отсчёта
    parts = []
    for name, snap in chans.items():
        t, b = snap.get("totals") or {}, base.get(name, {})
        d = {k: t.get(k, 0) - b.get(k, 0) for k in ("ok", "refused", "limited", "error")}
        state = texts.CHANNEL_STATES.get(snap.get("state"), snap.get("state"))
        parts.append(f"{texts.CHANNEL_NAMES.get(name, name)} — ок {d['ok']}, недоступен адресат "
                     f"{d['refused']}, 429: {d['limited']}, сбоев {d['error']}, {state}, пауза "
                     f"{throttle.fmt_pace(snap.get('interval') or 0)}")
    now_iso = now.isoformat()
    notify_q = db.phase_count(ctx.db, now_iso, "notify")
    delete_q = db.phase_count(ctx.db, now_iso, "delete")
    parts.append(f"очереди: рассылка {notify_q}, удаление {delete_q}"
                 + (f" (≈ {duration_text(delete_eta(ctx.cfg, delete_q))})" if delete_q else ""))
    log.info("сводка каналов за %d мин: %s", round((now - (at or now)).total_seconds() / 60),
             "; ".join(parts))


def _stall_excused(ctx, camp, chans, now):
    """Причина, по которой у идущей кампании законно нет прогресса (вне окна, пауза канала,
    стоп-кран или предел, остались только повторы по лестнице); None — оправданий нет."""
    cfg = ctx.cfg
    local = now.astimezone()
    if camp["kind"] == MAIL:
        if not config.in_window(local, cfg.notify_window):
            return "окно"
        names = ["tag"] + (["mail"] if cfg.send_to_mail else [])
        if not camp["rehearsal"] and not db.users_count(
                ctx.db, camp["cursor"], need_tag=cfg.send_to_tag, need_mail=cfg.send_to_mail):
            return "повторы"
    else:
        if not config.in_window(local, cfg.delete_window):
            return "окно"
        if db.deletions_paused(ctx.db):
            return "стоп-кран"
        limit = cfg.delete_max_per_day if cfg.real_delete else 0
        if limit and db.deleted_since(ctx.db, _today_start_utc()) >= limit:
            return "предел"
        names = ["talk_delete"]
    if any((chans.get(n) or {}).get("state") in ("paused", "probing") for n in names):
        return "канал"
    return None


def watch_progress(ctx, camp, chans, now=None):
    """Идёт, а сделанное не растёт STALL_SEC при открытом окне и рабочем канале — тревога
    суперадмину (одна на эпизод; снова — когда прогресс пойдёт и снова встанет)."""
    now = now or _now()
    done = progress_numbers(ctx.db, ctx.cfg, camp)["processed"]
    seen = _progress_seen.get(camp["id"])
    if seen is None or done != seen["done"] or _stall_excused(ctx, camp, chans, now):
        _progress_seen[camp["id"]] = {"done": done, "since": now,
                                      "alerted": bool(seen and seen["alerted"] and done == seen["done"])}
        return
    stalled = (now - seen["since"]).total_seconds()
    if stalled >= STALL_SEC and not seen["alerted"]:
        seen["alerted"] = True
        log.warning("кампания %d идёт, а прогресса нет %d мин", camp["id"], stalled // 60)
        _tell(texts.ADMIN_CAMPAIGN_STALLED.format(what=texts.CAMPAIGN_NAMES[camp["kind"]],
                                                  mins=round(stalled / 60)), only_super=True)


def morning_lines(conn, cfg, now=None):
    """Строки утреннего отчёта о массовых действиях за сутки (пусто — их не было)."""
    now = now or _now()
    sums = db.ops_sum(conn, _hour(now - timedelta(hours=24)))
    out = []
    mail = {k: sums.get("tag", {}).get(k, 0) + sums.get("mail", {}).get(k, 0)
            for k in ("ok", "refused", "limited", "error")}
    if any(mail.values()):
        out.append(texts.ADMIN_MORNING_MAIL.format(sent=_num(mail["ok"]), older=_num(mail["refused"]),
                                                   n=_num(mail["limited"]), failing=_num(mail["error"])))
    talk = sums.get("talk_delete", {})
    deleted = db.deleted_since(conn, (now - timedelta(hours=24)).isoformat())
    if deleted or any(talk.values()):
        out.append(texts.ADMIN_MORNING_DELETE.format(deleted=_num(deleted), n=_num(talk.get("limited", 0)),
                                                     failing=_num(talk.get("error", 0))))
    for camp in db.campaigns_open(conn):
        out.append(texts.ADMIN_MORNING_CAMPAIGN.format(name=texts.CAMPAIGN_NAMES[camp["kind"]],
                                                       status=texts.CAMP_STATES[camp["state"]]))
    return out


def channel_lines(conn, chans, now=None):
    """Строки о каналах для раздела панели: состояние, пауза, итоги за час и сутки."""
    now = now or _now()
    hour = db.ops_sum(conn, _hour(now))
    day = db.ops_sum(conn, _hour(now - timedelta(hours=24)))
    out = []
    for name, snap in chans.items():
        h, d = hour.get(name, {}), day.get(name, {})
        out.append(texts.CAMPAIGNS_CHANNEL.format(
            name=texts.CHANNEL_NAMES.get(name, name),
            status=texts.CHANNEL_STATES.get(snap.get("state"), snap.get("state")),
            pace=throttle.fmt_pace(snap.get("interval") or 0), ok_h=_num(h.get("ok", 0)),
            lim_h=_num(h.get("limited", 0)), err_h=_num(h.get("error", 0)),
            ok_d=_num(d.get("ok", 0)), err_d=_num(d.get("error", 0))))
    return out


# ---- сводка «📣 Массовая рассылка» для админ-панели -----------------------------------------

def mailing_state(conn, cfg):
    """(кампания рассылки или None, состояние для людей)."""
    camp = db.campaign_last(conn, MAIL)
    if camp and camp["state"] != DONE:
        return camp, texts.CAMP_STATES[camp["state"]]
    if db.get_meta(conn, OLD_RECORDS_FLAG) == "1":
        done = parse_dt((camp or {}).get("finished_at"))
        return camp, texts.MAILING_DONE.format(when=done.astimezone().strftime("%d.%m.%Y") if done else "—")
    if not (cfg.send_to_tag or cfg.send_to_mail):
        return camp, texts.MAILING_NOT_READY["off"]
    if camp and camp["rehearsal"] and cfg.tag_test_recipients:
        return camp, texts.MAILING_NOT_READY["rehearsal"]
    return camp, texts.MAILING_NOT_READY["backlog"]


def mailing_text(conn, cfg, now=None):
    """Всё о рассылке о старых записях до её запуска и во время: состояние, режим, записи,
    получатели (с проверкой в Tag), сроки рассылки и удаления видео."""
    now = now or _now()
    camp, state = mailing_state(conn, cfg)
    cutoff = (now - timedelta(days=cfg.delete_video_age_days)).isoformat()
    bo = db.backlog_overview(conn, cutoff)
    ov = db.users_overview(conn, need_tag=cfg.send_to_tag, need_mail=cfg.send_to_mail)
    rehearsal = (" · РЕПЕТИЦИЯ: получат только " + ", ".join("@" + n for n in cfg.tag_test_recipients)
                 if cfg.tag_test_recipients else "")
    lines = [texts.MAILING_HEAD.format(status=state),
             texts.MAILING_MODE.format(tag=int(cfg.send_to_tag), mail=int(cfg.send_to_mail),
                                       n=int(cfg.real_delete), mode=rehearsal),
             texts.MAILING_RECORDS.format(
                 older=cfg.delete_video_age_days, total=_num(bo["total"]), sent=_num(bo["saved"]),
                 left=_num(bo["processing"]), failing=_num(bo["no_audio"]), held=_num(bo["held"]),
                 n=_num(bo["to_wave"]), external=_num(bo["protected"]), deleted=_num(bo["deleted"])),
             texts.MAILING_USERS.format(total=_num(ov["total"]), n=_num(ov["pending"]),
                                        sent=_num(ov["notified"]), older=_num(ov["unreachable"])),
             _check_line(conn, cfg, ov)]
    if cfg.send_to_tag or cfg.send_to_mail:
        lines.append(texts.MAILING_ETA.format(
            eta=duration_text(mail_eta(cfg, ov["pending"])),
            pace=throttle.fmt_pace(mail_seconds_per_user(cfg)), window=window_text(cfg.notify_window)))
    delay = cfg.delete_delay_sec
    limit = (f", не больше {_num(cfg.delete_max_per_day)} в сутки"
             if cfg.real_delete and cfg.delete_max_per_day else "")
    lines.append(texts.MAILING_DELETE.format(
        until=duration_text(delay), eta=duration_text(delete_eta(cfg, bo["to_wave"])),
        pace=throttle.fmt_pace(cfg.delete_channel.interval), limit=limit,
        window=window_text(cfg.delete_window),
        mode="удаление настоящее" if cfg.real_delete else "REAL_DELETE=0 — удаление будет имитацией"))
    if delay < 7 * 86400:
        lines.append(texts.MAILING_SHORT_DELAY.format(until=duration_text(delay)))
    if camp and camp["state"] != DONE and camp.get("last_error"):
        lines.append(texts.PROG_ERROR.format(error=md(one_line(camp["last_error"]))[:300]))
    return "\n".join(lines)


# ---- сообщение хода и окно подтверждения (их показывает бот) --------------------------------

def _num(n):
    return f"{int(n or 0):,}".replace(",", " ")


def _today_start_utc():
    day = datetime.now().astimezone().replace(hour=0, minute=0, second=0, microsecond=0)
    return day.astimezone(timezone.utc).isoformat()


def progress_numbers(conn, cfg, camp):
    """Счётчики хода: total, left (осталось), processed (сделано — по нему бот считает
    скорость) и подробности для текста."""
    if camp["kind"] == MAIL:
        need = {"need_tag": cfg.send_to_tag, "need_mail": cfg.send_to_mail}
        if camp["rehearsal"]:
            waiting, gave_up = 0, 0
            left = db.users_count(conn, camp["cursor"])
        else:
            waiting, _, gave_up = db.users_retry_stats(conn, len(cfg.retry_delays_sec), **need)
            left = db.users_count(conn, camp["cursor"], **need) + waiting
        if camp["state"] == DONE:
            left = 0
        total = max(camp["total"], left)            # люди из новых встреч добавляются в хвост
        return {"total": total, "left": left, "processed": max(0, total - left),
                "failing": waiting, "gave_up": gave_up}
    st = db.wave_stats(conn, camp["id"])
    return {**st, "processed": st["total"] - st["left"]}


def _pct(left, total):
    return f"{left / total * 100:.1f}%".replace(".", ",") if total else "0%"


def progress_text(conn, cfg, camp, nums, speed=None, channels=None, now=None):
    """Текст сообщения хода кампании. speed — сколько в минуту (бот считает по замерам);
    channels — состояние каналов из meta (CHANNELS_META)."""
    now = now or _now()
    local = now.astimezone()
    kind, state = camp["kind"], camp["state"]
    mode = (" (репетиция)" if camp["rehearsal"] else
            " (имитация: REAL_DELETE=0)" if kind == DELETE and not cfg.real_delete else "")
    lines = [texts.PROG_HEAD.format(name=texts.CAMPAIGN_NAMES[kind],
                                    status=texts.CAMP_STATES[state], mode=mode)]
    total, left = nums["total"], nums["left"]
    if kind == MAIL:
        lines.append(texts.PROG_MAIL.format(
            sent=_num(camp["ok"] + camp["mail_ok"]), tag=_num(camp["ok"]), mail=_num(camp["mail_ok"]),
            people=_num(camp["people"]), total=_num(total),
            missed_n=_num(camp["unreachable"] + nums["failing"] + nums["gave_up"]),
            older=_num(camp["unreachable"]), failing=_num(nums["failing"]),
            gave_up=_num(nums["gave_up"]), left=_num(left), pct=_pct(left, total)))
        if camp["rehearsal"]:
            lines.append(texts.PROG_REHEARSAL.format(n=_num(camp["skipped"])))
        window, names = cfg.notify_window, ["tag"] + (["mail"] if cfg.send_to_mail else [])
    else:
        limit = cfg.delete_max_per_day if cfg.real_delete else 0
        today_n = db.deleted_since(conn, _today_start_utc()) if limit else 0
        lines.append(texts.PROG_DELETE.format(
            deleted=_num(nums["deleted"] + nums["simulated"]), total=_num(total),
            external=_num(nums["external"]), failing=_num(nums["failing"]),
            held=_num(nums["held"]), left=_num(left), pct=_pct(left, total),
            today=texts.PROG_TODAY.format(n=_num(today_n), limit=_num(limit)) if limit else ""))
        window, names = cfg.delete_window, ["talk_delete"]
        if state == RUNNING and db.deletions_paused(conn):
            lines.append(texts.PROG_HELD.format(why=texts.DELETE_HELD["paused"]))
        elif state == RUNNING and limit and today_n >= limit:
            lines.append(texts.PROG_HELD.format(why=texts.DELETE_HELD["limit"]))
    if state == RUNNING:
        if speed:
            until = (local + timedelta(minutes=left / speed)).strftime("%d.%m %H:%M")
            lines.append(texts.PROG_SPEED.format(
                speed=_num(round(speed)) if speed >= 1 else f"{speed:.1f}".replace(".", ","),
                until=until))
        else:
            lines.append(texts.PROG_SPEED_NONE)
        if not config.in_window(local, window):
            opens = config.next_open_local(local, window)
            lines.append(texts.PROG_WINDOW.format(until=opens.strftime("%H:%M") if opens else "—"))
        for name in names:
            snap = (channels or {}).get(name)
            if not snap or snap.get("state") not in texts.PROG_CHANNEL:
                continue
            until = parse_dt(snap.get("paused_until"))
            lines.append(texts.PROG_CHANNEL[snap["state"]].format(
                name=texts.CHANNEL_NAMES.get(name, name), pace=throttle.fmt_pace(snap["interval"]),
                until=until.astimezone().strftime("%H:%M:%S") if until else "—",
                why=snap.get("why") or snap.get("last_error") or "—"))
        beat = parse_dt(camp.get("heartbeat")) or parse_dt(camp.get("started_at"))
        if beat and (now - beat).total_seconds() > STALE_SEC:
            lines.append(texts.PROG_STALE.format(mins=max(1, round((now - beat).total_seconds() / 60))))
    if camp.get("last_error") and state in (RUNNING, PAUSED):
        lines.append(texts.PROG_ERROR.format(error=md(one_line(camp["last_error"]))[:300]))
    lines.append(texts.PROG_UPDATED.format(when=local.strftime("%d.%m %H:%M:%S")))
    return "\n".join(lines)


def start_intro(conn, cfg, camp):
    """Текст окна подтверждения «Начать …»: цифры, скорость, сколько займёт, режим."""
    if camp["kind"] == MAIL:
        mode = (" — РЕПЕТИЦИЯ: сообщения получат только " + ", ".join(
            "@" + n for n in cfg.tag_test_recipients)) if camp["rehearsal"] else ""
        return texts.CAMP_START_INTRO_MAIL.format(
            n=_num(camp["total"]), mode=mode,
            pace=f"{throttle.fmt_pace(mail_seconds_per_user(cfg))} на человека",
            eta=duration_text(mail_eta(cfg, camp["total"])), window=window_text(cfg.notify_window))
    left = db.wave_stats(conn, camp["id"])["left"]
    return texts.CAMP_START_INTRO_DELETE.format(
        n=_num(left), mode="REAL_DELETE=1 — настоящее" if cfg.real_delete else "REAL_DELETE=0 — имитация",
        pace=throttle.fmt_pace(cfg.delete_channel.interval),
        limit=(f", не больше {cfg.delete_max_per_day} в сутки"
               if cfg.real_delete and cfg.delete_max_per_day else ""),
        eta=duration_text(delete_eta(cfg, left)), window=window_text(cfg.delete_window))


def start(conn, camp_id, by):
    """Кнопка «Начать» (подтверждена): «готова» -> «идёт». False — состояние уже другое."""
    return db.campaign_update(conn, camp_id, expect_state=READY, state=RUNNING,
                              started_at=_now().isoformat(), started_by=by, last_error=None)


def pause(conn, camp_id):
    return db.campaign_update(conn, camp_id, expect_state=RUNNING, state=PAUSED,
                              paused_at=_now().isoformat())


def resume(conn, cfg, camp_id):
    """«▶ Продолжить»: рассылке — ещё один заход тем, кто сдался после всей лестницы (обычно
    это поломка, из-за которой рассылка и встала)."""
    camp = db.campaign(conn, camp_id)
    if not camp or not db.campaign_update(conn, camp_id, expect_state=PAUSED, state=RUNNING,
                                          last_error=None):
        return False
    if camp["kind"] == MAIL and not camp["rehearsal"]:
        db.users_reset_attempts(conn, need_tag=cfg.send_to_tag, need_mail=cfg.send_to_mail)
    return True


# ---- потоки демона ---------------------------------------------------------------------------

def _running(ctx, kind):
    for camp in db.campaigns_open(ctx.db):
        if camp["kind"] == kind and camp["state"] == RUNNING:
            return camp
    return None


def mail_loop(ctx, stop):
    """Поток рассылки: заводит рассылку о старых записях, когда пора, и ведёт её, пока она идёт."""
    while not stop.is_set():
        try:
            _prepare_mail(ctx)
            if db.get_meta(ctx.db, CHECK_REQUEST_META) == "1" and not _running(ctx, MAIL):
                check_recipients(ctx, stop)         # админ попросил перепроверить (панель)
                db.set_meta(ctx.db, CHECK_REQUEST_META, "")
            camp = _running(ctx, MAIL)
            if camp:
                run_mail(ctx, camp, stop)
        except throttle.Stopped:
            return
        except Exception as ex:
            log.warning("рассылка о старых записях: сбой: %s", err(ex))
        stop.wait(MAIL_TICK_SEC)


def state_loop(ctx, stop):
    """Поток состояния: housekeeping раз в STATE_TICK_SEC (идёт и тогда, когда рассылка ждёт
    паузу канала: сообщение хода видит свежее состояние)."""
    while not stop.is_set():
        try:
            housekeeping(ctx)
        except Exception as ex:
            log.warning("кампании: сбой служебного прохода: %s", err(ex))
        stop.wait(STATE_TICK_SEC)

"""
notify.py — РАССЫЛКА УВЕДОМЛЕНИЙ участникам в Tag (Mattermost) и/или на почту.

Формирует текст сообщения ровно по ТЗ и рассылает его участникам записи. Каналы
независимы: Tag (ЛС с кнопками скачивания) и почта (SMTP). Если Tag выключен
(SEND_TO_TAG=0) — вместо ЛС пишем в лог, кому бы отправили (безопасный режим).

Кому доставить не удалось — возвращаем вызывающему: pipeline повторит по лестнице, а
остальным участникам в самом уведомлении называем тех, кто его не получит.

Скорость — каналы throttle (Tag и почта, общие на весь демон): каждое обращение к Tag и каждое
письмо ждут очереди канала. Единоразовую рассылку о старых записях ведёт campaigns.py.

Правило «username = тело почты до @» — в util.username_from_email.
"""

import logging
from dataclasses import dataclass, field

import throttle
from mm_client import UserUnavailable, direct_429
from texts import MESSAGE_TEMPLATE, MAIL_SUBJECT, UNREACHABLE_NOTE
from util import err as _err, md, one_line, username_from_email

log = logging.getLogger("notify")

_NOTE_MAX_NAMES = 10      # сколько недоступных участников перечислять в уведомлении поимённо


def build_message(name, title, date_str, minutes, delete_dt_str, markdown=True):
    """Текст уведомления. markdown=True — для Tag: имя и название (чужой текст из Толка и
    профилей) обезврежены (util.md); False — для письма, как есть."""
    fix = md if markdown else one_line
    return MESSAGE_TEMPLATE.format(name=fix(name), title=fix(title), date=date_str,
                                   minutes=minutes, delete_dt=delete_dt_str)


def _mail_subject(title, date_str):
    # одной строкой: перевод строки в названии встречи дописал бы в письмо чужой заголовок
    return one_line(MAIL_SUBJECT.format(title=title, date=date_str))


def _note(labels, markdown=True):
    """Приписка к уведомлению: кому его отправить не удалось (или '' — если таких нет)."""
    if not labels:
        return ""
    fix = md if markdown else one_line
    who = ", ".join(fix(x) for x in labels[:_NOTE_MAX_NAMES])
    if len(labels) > _NOTE_MAX_NAMES:
        who += f" и ещё {len(labels) - _NOTE_MAX_NAMES}"
    return UNREACHABLE_NOTE.format(who=who)


@dataclass
class NotifyResult:
    """Итог одного прохода рассылки по записи."""
    tag_sent: list = field(default_factory=list)    # usernames: в этот проход доставлено в Tag
    mail_sent: list = field(default_factory=list)   # usernames: в этот проход ушло письмо
    pending: list = field(default_factory=list)     # кому доставлено НЕ по всем каналам: описания
    unreachable: list = field(default_factory=list)  # кто не получил уведомление НИКАК (подписи)
    has_errors: bool = False     # среди неудач есть сбои связи (а не «нет в Tag/нет почты»)
    reached_any: bool = False    # хоть один участник реально получил уведомление
    skipped: list = field(default_factory=list)     # репетиция: кого пропустили (не в списке)

    @property
    def complete(self):
        """Всем, кому было куда слать, доставлено по всем включённым каналам."""
        return not self.pending


def send_archive_notifications(participants, *, title, date_str, minutes, delete_dt_str,
                               recording_key, mm=None, tag_enabled=False, send_mail=False,
                               tag_done=None, mail_done=None, on_sent=None, when=None,
                               sent_since_ms=None, throttles=None, only=None):
    """
    Разослать уведомления участникам записи. ИДЕМПОТЕНТНО по каждому каналу: кому уже
    доставлено в Tag (tag_done) или письмом (mail_done) — повторно не шлём, так что при
    повторе стадии дублей нет.

    Каналы: Tag — если tag_enabled (mm=None при этом значит «Tag сейчас недоступен» —
    сбой); почта — если send_mail. При tag_enabled=False ЛС заменяет строка в логе
    (заглушка, считается доставленной). Участник без почты уведомлён быть не может: стадию
    он не держит, но попадает в список неполучивших.

    Порядок важен: сначала выясняем, кого удастся достать в Tag, и только потом шлём —
    тогда в самом уведомлении можно назвать тех, кто его не получит.

    participants — [{"name":..., "email":...}]. Возвращает NotifyResult.
    on_sent(канал «tag»/«mail», ник) — сразу после каждой доставки: вызывающий отмечает её в БД,
    и если процесс упадёт посреди рассылки, при повторе уже получившим не придёт дубль.
    when — срок удаления (ISO, он в тексте): метка уведомления в Tag. sent_since_ms — рассылка
    по этой записи уже начиналась: перед отправкой в Tag ищем уведомление в личке (ответ Tag
    мог потеряться, или процесс упал между отправкой и отметкой), см. MMClient.post_archive.
    throttles — каналы {"tag", "mail"} (throttle.build): очередь и скорость; None — без них.
    only — репетиция (TAG_TEST_RECIPIENTS): реально получают (и Tag, и письмо) только эти ники,
    остальным — строка в лог; они попадают в NotifyResult.skipped, а не в доставленные.
    """
    tag_ch = (throttles or {}).get("tag")
    mail_ch = (throttles or {}).get("mail")
    def delivered(channel, username):
        if on_sent:
            on_sent(channel, username)

    tag_done, mail_done = set(tag_done or []), set(mail_done or [])
    subject = _mail_subject(title, date_str)

    people, no_address, seen, skipped = [], [], set(), []
    for p in participants:
        email = p.get("email")
        if not email:
            log.warning("  [notify] у участника %r нет почты — уведомить некуда", p.get("name"))
            no_address.append(p.get("name") or "?")
            continue
        username = username_from_email(email)
        if username in seen:
            continue
        seen.add(username)
        if only is not None and username not in only:
            log.info("  [notify:РЕПЕТИЦИЯ] @%s (%s) по записи %s — пропущен: не в TAG_TEST_RECIPIENTS",
                     username, email, recording_key)
            skipped.append(username)
            continue
        people.append({"name": p.get("name") or username, "email": email, "username": username})

    def text_for(person, note, markdown=True):
        return build_message(person["name"], title, date_str, minutes, delete_dt_str,
                             markdown) + note

    def label(person):
        return f"{person['name']} (@{person['username']})"

    fails = {}                  # username -> [(сбой связи?, причина)]

    def failed(person, is_error, reason):
        fails.setdefault(person["username"], []).append((is_error, reason))

    # --- шаг 1: кого можно достать в Tag (канал ЛС) ---
    channels = {}               # username -> channel_id
    if tag_enabled:
        for person in people:
            u = person["username"]
            if u in tag_done:
                continue
            if mm is None:
                failed(person, True, "Tag недоступен")
                continue
            with throttle.slot(tag_ch) as op, direct_429():
                try:
                    channels[u] = mm.dm_channel(u, person["email"])
                except UserUnavailable as ex:
                    op.refused()                     # адресат недоступен — не сбой канала
                    failed(person, False, str(ex))
                    continue
                except Exception as ex:
                    throttle.judge(op, ex)
                    failed(person, True, f"Tag: {_err(ex)}")
                    continue
                op.ok()

    # --- шаг 2: почта (SMTP) ---
    mail_sent = []
    if send_mail:
        note = _note(no_address, markdown=False)
        for person in people:
            if person["username"] in mail_done:
                continue
            with throttle.slot(mail_ch) as op:
                try:
                    from mailer import send_email
                    sent = bool(send_email(subject, text_for(person, note, markdown=False),
                                           person["email"]))
                except Exception as ex:
                    sent = False
                    log.warning("  [notify] почта: не удалось отправить на %s: %s",
                                person["email"], _err(ex))
                    op.error(ex)
                if sent:
                    op.ok()
                else:
                    op.error("письмо не отправлено")
            if sent:
                mail_sent.append(person["username"])
                delivered("mail", person["username"])
            else:
                failed(person, True, "почта не отправлена")
    mailed = mail_done | set(mail_sent) if send_mail else set()

    # --- шаг 3: ЛС в Tag; в тексте называем тех, кто не получит уведомление никак ---
    lost = [p for p in people if p["username"] in fails and p["username"] not in channels
            and p["username"] not in tag_done and p["username"] not in mailed]
    note = _note(no_address + [label(p) for p in lost])
    tag_sent = []
    for person in people:
        u = person["username"]
        if u in tag_done:
            continue
        text = text_for(person, note)
        if not tag_enabled:
            log.info("  [notify:ЗАГЛУШКА Tag] -> @%s (%s) по записи %s\n%s",
                     u, person["email"], recording_key, text)
            tag_sent.append(u)
            delivered("tag", u)
        elif u in channels:
            with throttle.slot(tag_ch) as op, direct_429():
                try:
                    mm.post_archive(channels[u], text, recording_key, when=when,
                                    sent_since_ms=sent_since_ms)
                except Exception as ex:
                    throttle.judge(op, ex)
                    failed(person, True, f"Tag: {_err(ex)}")
                    log.warning("  [notify] Tag: не удалось отправить @%s: %s", u, _err(ex))
                    continue
                op.ok()
            tag_sent.append(u)
            delivered("tag", u)
            log.info("  [notify] Tag: уведомление об удалении записи %s отправлено @%s",
                     recording_key, u)

    # --- итог ---
    res = NotifyResult(tag_sent=tag_sent, mail_sent=mail_sent, skipped=skipped)
    in_tag = (tag_done | set(tag_sent)) if tag_enabled else set()
    res.reached_any = bool(in_tag or mailed)
    res.unreachable = list(no_address)
    for person in people:
        u = person["username"]
        tag_ok = (not tag_enabled) or u in in_tag
        mail_ok = (not send_mail) or u in mailed
        if tag_ok and mail_ok:
            continue
        reasons = fails.get(u) or [(True, "не доставлено")]
        res.has_errors = res.has_errors or any(is_error for is_error, _ in reasons)
        res.pending.append(f"@{u}: " + "; ".join(reason for _, reason in reasons))
        if u not in in_tag and u not in mailed:
            res.unreachable.append(label(person))
    if res.pending:
        log.warning("  [notify] не всем доставлено: %s", " | ".join(res.pending))
    return res

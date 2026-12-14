"""Тесты подготовки к проду: массовые рассылка и удаление (свои пулы, окна, скорость каналов,
кампании по кнопке, суточный предел удалений, репетиция).

Запуск: tests/run_all.sh (копирует код во временную папку без .env и гоняет там).
"""

import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from unittest import mock
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fakes  # noqa: E402,F401  (до модулей архиватора: окружение)
from fakes import ADMIN_BOT_ID, BOT_ID, GATEWAY, MM, ROOT, TALK, dm_id, env, wait_for  # noqa: E402

import admin  # noqa: E402
import campaigns  # noqa: E402
import config  # noqa: E402
import db  # noqa: E402
import main  # noqa: E402
import mm_client  # noqa: E402
import pipeline  # noqa: E402
import talk_api  # noqa: E402
import texts  # noqa: E402
import throttle  # noqa: E402
from config import ChannelCfg  # noqa: E402
from llm import MagnitLLM  # noqa: E402


def iso(days_ago=0):
    d = datetime.now(timezone.utc) - timedelta(days=days_ago)
    return d.replace(hour=10, minute=0, second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_ctx(**cfg_kw):
    cfg = config.load_cfg()
    work = tempfile.mkdtemp(dir=fakes.TMP)
    cfg = replace(cfg, out_dir=os.path.join(work, "Transcripts"),
                  db_path=os.path.join(work, "recordings.db"), **cfg_kw)
    conn = db.connect(cfg.db_path)
    mm = mm_client.MMClient(cfg.mm, verify=False)
    mm.login()
    ctx = pipeline.Ctx(client=talk_api.TalkClient(), asr=fakes.FakeASR(), llm=MagnitLLM(),
                       cfg=cfg, db=conn, mm=mm)
    db.set_meta(conn, pipeline.OLD_RECORDS_FLAG, "1")     # единоразовая рассылка уже прошла
    return ctx


ALWAYS = ((0, 0), (0, 0))                                  # окно круглые сутки


def closed_window():
    h = (datetime.now().hour + 12) % 24
    return ((h, 0), (h, 1))


class Base(unittest.TestCase):
    def setUp(self):
        TALK.reset()
        GATEWAY.reset()
        MM.reset()
        pipeline.OUTAGE = pipeline.Outage()

    def add(self, ctx, key, days_ago=400, stages=None):
        """Завести запись Толка; stages — какие стадии сразу пройти (None — никаких)."""
        TALK.add(key, created=iso(days_ago))
        main._enroll(ctx, key, TALK.records[key])
        if stages:
            pipeline.process(ctx, key, stages)
            db.update(ctx.db, key, next_due_at=None)      # пора следующей фазе


# =============================================================================
#  1. Настройки массовых действий: свои, строгие, с пределами
# =============================================================================

class ProdSettings(unittest.TestCase):
    def assertRejected(self, **kw):
        with env(**kw):
            with self.assertRaises(SystemExit, msg=str(kw)):
                config.load_cfg()

    def test_defaults(self):
        cfg = config.load_cfg()
        self.assertEqual((cfg.notify_workers, cfg.delete_workers), (1, 1))
        # окна не заданы — LLM-окно
        self.assertEqual(cfg.notify_window, cfg.llm_window)
        self.assertEqual(cfg.delete_window, cfg.llm_window)
        tag, mail, talk = cfg.tag_channel, cfg.mail_channel, cfg.delete_channel
        self.assertEqual((tag.name, tag.interval, tag.interval_max), ("tag", 0.2, 5.0))
        self.assertEqual((mail.name, mail.interval, mail.interval_max), ("mail", 1.0, 30.0))
        self.assertEqual((talk.name, talk.interval, talk.interval_max), ("talk_delete", 10, 120))
        for ch in (tag, mail, talk):
            self.assertEqual((ch.fail_streak, ch.pause_step, ch.pause_max), (10, 60, 1800))
        self.assertEqual(cfg.delete_max_per_day, 0)
        self.assertTrue(cfg.delete_verify)
        self.assertEqual(cfg.tag_test_recipients, ())
        self.assertEqual(cfg.progress_update_sec, 30)

    def test_own_values_do_not_depend_on_asr_llm_workers(self):
        with env(RECORD_WORKERS_ASR="40", RECORD_WORKERS_LLM="50", NOTIFY_WORKERS="3",
                 DELETE_WORKERS="1", TIME_START_NOTIFY="10:00", TIME_END_NOTIFY="18:00",
                 TIME_START_DELETE="22:00", TIME_END_DELETE="06:00",
                 TAG_SEND_INTERVAL_MS="250", TAG_SEND_INTERVAL_MAX_MS="4000",
                 MAIL_SEND_INTERVAL_MS="2000", TALK_DELETE_INTERVAL_SEC="5",
                 TALK_DELETE_INTERVAL_MAX_SEC="60", CHANNEL_FAIL_STREAK="5",
                 CHANNEL_PAUSE_STEP_SEC="2", CHANNEL_PAUSE_MAX_SEC="10",
                 DELETE_MAX_PER_DAY="1000", DELETE_VERIFY="нет",
                 TAG_TEST_RECIPIENTS=" @Boss , tester,boss ", PROGRESS_UPDATE_SEC="10"):
            cfg = config.load_cfg()
        self.assertEqual((cfg.record_workers_llm, cfg.notify_workers, cfg.delete_workers), (50, 3, 1))
        self.assertEqual(cfg.notify_window, ((10, 0), (18, 0)))
        self.assertEqual(cfg.delete_window, ((22, 0), (6, 0)))
        self.assertEqual((cfg.tag_channel.interval, cfg.tag_channel.interval_max), (0.25, 4.0))
        self.assertEqual((cfg.mail_channel.interval, cfg.mail_channel.interval_max), (2.0, 30.0))
        self.assertEqual((cfg.delete_channel.interval, cfg.delete_channel.interval_max), (5, 60))
        self.assertEqual((cfg.delete_channel.fail_streak, cfg.delete_channel.pause_step,
                          cfg.delete_channel.pause_max), (5, 2, 10))
        self.assertEqual(cfg.delete_max_per_day, 1000)
        self.assertFalse(cfg.delete_verify)
        self.assertEqual(cfg.tag_test_recipients, ("boss", "tester"))
        self.assertEqual(cfg.progress_update_sec, 10)

    def test_typos_and_out_of_range_rejected(self):
        for kw in (
            {"NOTIFY_WORKERS": "0"}, {"NOTIFY_WORKERS": "9"}, {"NOTIFY_WORKERS": "2x"},
            {"DELETE_WORKERS": "5"},                       # удаление — по одному, не больше 4
            {"TALK_DELETE_INTERVAL_SEC": "0"},             # без паузы — снова «всё разом»
            {"TALK_DELETE_INTERVAL_SEC": "10s"},
            {"TAG_SEND_INTERVAL_MS": "5"},
            {"TAG_SEND_INTERVAL_MS": "200", "TAG_SEND_INTERVAL_MAX_MS": "100"},
            {"MAIL_SEND_INTERVAL_MS": "1,5"},
            {"CHANNEL_FAIL_STREAK": "1"},
            {"CHANNEL_PAUSE_STEP_SEC": "60", "CHANNEL_PAUSE_MAX_SEC": "30"},
            {"DELETE_MAX_PER_DAY": "-1"},
            {"DELETE_VERIFY": "может быть"},
            {"PROGRESS_UPDATE_SEC": "5"},
            {"TIME_START_NOTIFY": "10:00"},                # вторая граница забыта
            {"TIME_END_DELETE": "06:00"},
            {"TIME_START_NOTIFY": "10:00", "TIME_END_NOTIFY": "25:00"},
            {"TAG_TEST_RECIPIENTS": "boss; tester"},       # не тот разделитель
            {"TAG_TEST_RECIPIENTS": "иванов"},
            {"TAG_TEST_RECIPIENTS": "boss,,tester"},
        ):
            self.assertRejected(**kw)

    def test_ceiling_follows_raised_base(self):
        # подняли базовую паузу выше потолка по умолчанию, потолок не трогали — не ошибка
        with env(TAG_SEND_INTERVAL_MS="10000", TALK_DELETE_INTERVAL_SEC="600",
                 CHANNEL_PAUSE_STEP_SEC="3600"):
            cfg = config.load_cfg()
        self.assertEqual((cfg.tag_channel.interval, cfg.tag_channel.interval_max), (10.0, 10.0))
        self.assertEqual((cfg.delete_channel.interval, cfg.delete_channel.interval_max), (600, 600))
        self.assertEqual((cfg.tag_channel.pause_step, cfg.tag_channel.pause_max), (3600, 3600))

    def test_every_key_of_env_example_is_read(self):
        """Ключ из .env.example, которого нет в talk_api._KNOWN_KEYS, из окружения не читается
        (docker compose передаёт .env окружением) — настройка молча не работала бы."""
        compose_only = {"TZ", "BOT_HOST_PORT", "NGINX_HTTPS_PORT"}    # их читает docker compose
        with open(os.path.join(ROOT, ".env.example"), encoding="utf-8") as f:
            keys = set(re.findall(r"^#? ?([A-Z][A-Z0-9_]+)=", f.read(), re.M))
        self.assertIn("TALK_DELETE_INTERVAL_SEC", keys)
        self.assertEqual(sorted(keys - compose_only - set(talk_api._KNOWN_KEYS)), [])


# =============================================================================
#  2. Регулятор каналов: общая скорость, замедление, пауза 1 → 2 → 3 мин, остановка
# =============================================================================

class Clock:
    """Монотонные часы теста: время двигает сам тест."""

    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def make_channel(interval=0.2, interval_max=0.6, streak=3, step=60, pause_max=180, **kw):
    clock, events = Clock(), []
    ch = throttle.Channel(ChannelCfg("tag", interval, interval_max, streak, step, pause_max),
                          clock=clock, wall=lambda: 1_800_000_000 + clock.t,
                          on_event=lambda kind, info: events.append((kind, info)), **kw)
    return ch, clock, events


class Throttle(unittest.TestCase):
    def take(self, ch):
        ticket = ch.try_acquire()
        self.assertIsNotNone(ticket, "очередь канала должна была подойти")
        return ticket

    def test_threads_share_one_pace(self):
        """Сколько бы ни было потоков, запросы идут не чаще паузы канала."""
        ch = throttle.Channel(ChannelCfg("tag", 0.05, 0.5, 10, 60, 600))
        stamps, lock = [], threading.Lock()

        def worker():
            for _ in range(5):
                with ch.slot() as op:
                    with lock:
                        stamps.append(time.monotonic())
                    op.ok()

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(10)
        stamps.sort()
        self.assertEqual(len(stamps), 20)
        self.assertGreaterEqual(min(b - a for a, b in zip(stamps, stamps[1:])), 0.045)
        self.assertGreaterEqual(stamps[-1] - stamps[0], 19 * 0.05 - 0.01)
        self.assertEqual(ch.totals["ok"], 20)

    def test_pace_and_retry_after(self):
        ch, clock, _ = make_channel(streak=100)
        self.take(ch).ok()
        self.assertIsNone(ch.try_acquire())              # пауза между запросами — 200 мс
        clock.t += 0.21
        self.take(ch).limited(retry_after=3)             # 429: ждать 3 с всем потокам
        clock.t += 2.5
        self.assertIsNone(ch.try_acquire())
        clock.t += 0.6
        self.take(ch)
        self.assertAlmostEqual(ch.interval, 0.4)         # и пауза между запросами выросла

    def test_slowdown_is_linear_and_comes_back(self):
        ch, clock, _ = make_channel(interval=0.2, interval_max=1.0, streak=100)
        for expected in (0.4, 0.6, 0.8, 1.0, 1.0):       # + базовая, не вдвое; не выше потолка
            clock.t += 5
            self.take(ch).error("HTTP 503")
            self.assertAlmostEqual(ch.interval, expected)
        for expected in (0.8, 0.6, 0.4, 0.2, 0.2):       # 50 успехов подряд — минус базовая
            for _ in range(50):
                clock.t += 1
                self.take(ch).ok()
            self.assertAlmostEqual(ch.interval, expected)

    def test_pause_one_two_three_minutes_then_resumes(self):
        ch, clock, events = make_channel(streak=3, step=60, pause_max=300)
        for _ in range(3):
            clock.t += 1
            self.take(ch).error(ConnectionError("нет связи"))
        self.assertEqual([k for k, _ in events], ["paused"])
        text = throttle.event_text(*events[0])
        for part in ("канал Tag на паузе", "3 сбоев подряд", "ConnectionError: нет связи",
                     "ещё на 1 мин", "не больше 5 мин"):
            self.assertIn(part, text)
        snap = ch.snapshot()
        self.assertEqual((snap["state"], snap["pause"]), ("paused", 60))
        self.assertTrue(snap["paused_until"])
        clock.t += 59
        self.assertIsNone(ch.try_acquire())              # пауза — 1 мин
        clock.t += 1.5
        probe = self.take(ch)
        self.assertTrue(probe.probe)
        clock.t += 10
        self.assertIsNone(ch.try_acquire())              # остальные ждут итога пробы
        self.assertEqual(ch.snapshot()["state"], "probing")
        for pause in (120, 180, 240, 300, 300):          # проба не прошла: +1 мин (не вдвое), до 5 мин
            probe.error("HTTP 502")
            self.assertEqual(ch.snapshot()["pause"], pause)
            clock.t += pause - 1
            self.assertIsNone(ch.try_acquire())
            clock.t += 1.5
            probe = self.take(ch)
            self.assertTrue(probe.probe)
        self.assertEqual([k for k, _ in events], ["paused"])     # тревога — одна на эпизод
        probe.ok()
        self.assertEqual([k for k, _ in events], ["paused", "resumed"])
        self.assertIn("простой ~20 мин", throttle.event_text(*events[1]))
        clock.t += 1
        self.assertFalse(self.take(ch).probe)            # канал снова работает
        snap = ch.snapshot()
        self.assertEqual((snap["streak"], snap["pause"], snap["paused_until"]), (0, 0, None))

    def test_failure_share_pauses_without_streak(self):
        ch, clock, events = make_channel(streak=10)
        for i in range(60):                              # каждый 4-й — сбой (25%), подряд не больше 1
            clock.t += 1
            ticket = ch.try_acquire()
            if ticket is None:
                break
            ticket.error("HTTP 500") if i % 4 == 3 else ticket.ok()
        self.assertEqual([k for k, _ in events], ["paused"])
        self.assertIn("из последних 20", events[0][1]["why"])
        ch, clock, events = make_channel(streak=10)
        for i in range(200):                             # каждый 10-й — сбой (10%): работаем
            clock.t += 1
            ticket = self.take(ch)
            ticket.error("HTTP 500") if i % 10 == 9 else ticket.ok()
        self.assertEqual(events, [])

    def test_refused_recipient_is_not_a_channel_failure(self):
        ch, clock, events = make_channel(streak=3)
        for _ in range(30):
            clock.t += 1
            self.take(ch).refused()
        self.assertEqual(events, [])
        self.assertAlmostEqual(ch.interval, 0.2)
        self.assertEqual((ch.snapshot()["state"], ch.totals["refused"]), ("ok", 30))

    def test_exception_in_slot_is_failure_and_unused_probe_is_released(self):
        ch, clock, events = make_channel(streak=1)
        with self.assertRaises(RuntimeError):
            with ch.slot():
                raise RuntimeError("Tag упал")
        self.assertEqual((ch.totals["error"], [k for k, _ in events]), (1, ["paused"]))
        clock.t += 61
        with ch.slot() as op:                            # проба выдана, но операцию не делали
            self.assertTrue(op.probe)
        clock.t += 1
        self.assertTrue(self.take(ch).probe)             # проба досталась следующему
        self.assertEqual(sum(ch.totals.values()), 1)

    def test_429_from_response_is_limited(self):
        class Resp:
            status_code = 429
            headers = {"Retry-After": "7"}

        class HTTPError(Exception):
            response = Resp()

        ch, clock, _ = make_channel(streak=100)
        throttle.judge(self.take(ch), HTTPError("429"))
        self.assertEqual(ch.totals["limited"], 1)
        clock.t += 6.5
        self.assertIsNone(ch.try_acquire())              # Retry-After: 7 с
        throttle.judge(ch.try_acquire() or self._wait(ch, clock), ConnectionError("таймаут"))
        self.assertEqual(ch.totals["error"], 1)

    def _wait(self, ch, clock):
        clock.t += 1
        return self.take(ch)

    def test_slow_alert_once(self):
        ch, clock, events = make_channel(interval=0.1, interval_max=1.0, streak=100)
        for _ in range(6):
            clock.t += 2
            self.take(ch).error("HTTP 503")
        self.assertEqual([k for k, _ in events], ["slow"])
        text = throttle.event_text(*events[0])
        for part in ("канал Tag замедлился в 4 раза", "400 мс вместо 100 мс", "HTTP 503"):
            self.assertIn(part, text)

    def test_stop_interrupts_wait_and_waiting_beats_watchdog(self):
        stop, beats, result = threading.Event(), [], {}
        ch = throttle.Channel(ChannelCfg("talk_delete", 30, 120, 10, 60, 600), stop=stop,
                              beat=lambda: beats.append(1))
        ch.acquire().ok()                                # следующее удаление — через 30 с

        def waiter():
            try:
                ch.acquire()
                result["got"] = True
            except throttle.Stopped:
                result["stopped"] = True

        th = threading.Thread(target=waiter)
        th.start()
        time.sleep(1.3)
        stop.set()
        ch.wake()
        th.join(2)
        self.assertFalse(th.is_alive())
        self.assertEqual(result, {"stopped": True})
        self.assertTrue(beats)

    def test_three_channels_from_settings(self):
        with env(TAG_SEND_INTERVAL_MS="300", TALK_DELETE_INTERVAL_SEC="5"):
            chans = throttle.build(config.load_cfg())
        self.assertEqual(sorted(chans), ["mail", "tag", "talk_delete"])
        self.assertEqual((chans["tag"].interval, chans["talk_delete"].interval), (0.3, 5))
        self.assertEqual(texts.problems(), [])


# =============================================================================
#  3. Диспетчер: четыре независимых пула, свои окна у рассылки и удаления
# =============================================================================

ARCHIVE = pipeline.PHASE_STAGES["asr"] | pipeline.PHASE_STAGES["llm"]


class Dispatcher(Base):
    def add(self, ctx, key, days_ago=400, stages=ARCHIVE):
        super().add(ctx, key, days_ago, stages)

    def test_phases_split_due_records_without_overlap(self):
        ctx = make_ctx()
        ready = {"transcribed": 1, "improved": 1, "summarized": 1, "saved_to_db": 1}
        cases = {
            "new": ({}, "asr", "asr"),
            "transcribed": ({"transcribed": 1}, "llm", "llm"),
            "saved_llm_later": ({"transcribed": 1, "saved_to_db": 1}, "llm", "notify"),
            "ready": (ready, "notify", "notify"),
            "notified": ({**ready, "messages_sent": 1}, "delete", "delete"),
            "video_gone": ({**ready, "messages_sent": 1, "deleted": 1}, "delete", "delete"),
            "protected": ({**ready, "protected": 1}, "llm", "llm"),    # делать нечего — перепланирует
            "simulated": ({**ready, "messages_sent": 1, "delete_simulated": 1}, "llm", "llm"),
            "no_audio": ({"no_audio": 1}, None, None),
        }
        for key, (flags, _, _) in cases.items():
            db.enroll(ctx.db, key, created_date=iso(400), rec_dir=ctx.cfg.out_dir)
            if flags:
                db.update(ctx.db, key, **flags)
        for llm_ok, col in ((True, 1), (False, 2)):
            got = {ph: {r["recording_key"] for r in db.due_records(ctx.db, iso(-1), phase=ph,
                                                                     llm_ok=llm_ok)}
                   for ph in db.PHASES}
            for key, case in cases.items():
                where = [ph for ph in db.PHASES if key in got[ph]]
                self.assertEqual(where, [case[col]] if case[col] else [], f"{key}, LLM={llm_ok}")

    def test_llm_workers_do_not_wait_for_slow_tag(self):
        """Пока Tag долго принимает уведомление, LLM-пул правит другие записи."""
        ctx = make_ctx(record_workers_llm=1, notify_workers=1)
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        self.add(ctx, "pA")                                # готова к рассылке
        self.add(ctx, "pB", 399, stages=pipeline.PHASE_STAGES["asr"])   # ждут правки LLM
        self.add(ctx, "pC", 398, stages=pipeline.PHASE_STAGES["asr"])
        seen = {}

        def slow_post(payload):                            # уведомление «висит», пока не…
            end = time.monotonic() + 8
            while time.monotonic() < end:
                if all(db.get(ctx.db, k)["summarized"] for k in ("pB", "pC")):
                    seen["llm_done_meanwhile"] = True
                    return
                time.sleep(0.05)

        MM.on_post = slow_post
        main._run_active(ctx)
        self.assertTrue(seen.get("llm_done_meanwhile"), "LLM-пул ждал, пока Tag примет уведомление")
        self.assertTrue(db.get(ctx.db, "pA")["messages_sent"])
        for key in ("pB", "pC"):
            self.assertTrue(db.get(ctx.db, key)["saved_to_db"], key)

    def test_one_delete_thread_with_many_llm_workers(self):
        ctx = make_ctx(record_workers_llm=8, delete_workers=1, delete_delay_sec=0)
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        keys = [f"d{i}" for i in range(5)]
        for i, key in enumerate(keys):
            self.add(ctx, key, 400 - i, stages=ARCHIVE | pipeline.PHASE_STAGES["notify"])
            self.assertTrue(db.get(ctx.db, key)["messages_sent"], key)
        TALK.delete_delay = 0.3
        main._run_active(ctx)
        self.assertEqual(sorted(TALK.deleted), keys)
        self.assertEqual(TALK.max_deleting, 1, "удаления в Толке шли параллельно")

    def test_notify_window_works_when_asr_and_llm_windows_are_closed(self):
        closed = closed_window()
        ctx = make_ctx(notify_window=closed, delete_window=closed)
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        TALK.add("n1", created=iso(400))
        main._enroll(ctx, "n1", TALK.records["n1"])
        pipeline.process(ctx, "n1", ARCHIVE)
        # окно рассылки закрыто — запись ждёт его открытия (а не LLM-окна)
        expect = config.next_open_local(datetime.now().astimezone(), closed)
        self.assertEqual(db.get(ctx.db, "n1")["next_due_at"],
                         expect.astimezone(timezone.utc).isoformat())
        db.update(ctx.db, "n1", next_due_at=None)
        ctx.cfg = replace(ctx.cfg, asr_window=closed, llm_window=closed, notify_window=ALWAYS)
        self.assertTrue(main._any_open(ctx.cfg, main._local_now()))
        main._run_active(ctx)
        self.assertTrue(db.get(ctx.db, "n1")["messages_sent"])
        self.assertEqual(len(MM.posts_in(dm_id(BOT_ID, "u1"))), 1)
        # все четыре окна закрыты — демон спит до ближайшего открытия
        ctx.cfg = replace(ctx.cfg, notify_window=closed)
        self.assertFalse(main._any_open(ctx.cfg, main._local_now()))
        self.assertEqual(main._run_active(ctx), 0)

    def test_asr_worker_with_llm_off_does_not_save_or_notify(self):
        closed = closed_window()
        ctx = make_ctx(llm_window=closed, notify_window=closed, delete_window=closed)
        ctx.llm = None                                     # LLM выключен
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        self.add(ctx, "a1", stages=None)
        main._run_active(ctx)
        row = db.get(ctx.db, "a1")
        self.assertTrue(row["transcribed"])
        self.assertFalse(row["saved_to_db"], "ASR-воркер сохранил запись вне LLM-окна")
        self.assertEqual(MM.posts_in(dm_id(BOT_ID, "u1")), [])


# =============================================================================
#  4. Удаление в Толке: по одному с паузой, ответ 200/204, проверка, предел, стоп-кран
# =============================================================================

NOTIFIED = ARCHIVE | pipeline.PHASE_STAGES["notify"]
DELETE = pipeline.PHASE_STAGES["delete"]


class Deletion(Base):
    def setUp(self):
        super().setUp()
        pipeline.QUOTA = pipeline.DeleteQuota()          # суточный предел — с чистого листа
        pipeline.VERIFY_AGAIN_SEC = 0
        self.alerts = []
        pipeline.alert = lambda kind, text: self.alerts.append((kind, text))

    def tearDown(self):
        pipeline.alert = None

    def ready(self, n=1, **cfg_kw):
        """n записей, участники уведомлены, срок удаления наступил."""
        ctx = make_ctx(delete_delay_sec=0, **cfg_kw)
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        keys = [f"del{i}" for i in range(n)]              # не «v2»: это адрес списка записей Толка
        for i, key in enumerate(keys):
            self.add(ctx, key, 400 - i, stages=NOTIFIED)
            self.assertTrue(db.get(ctx.db, key)["messages_sent"], key)
        return ctx, keys

    def test_one_by_one_with_pause_whatever_the_threads(self):
        ctx, keys = self.ready(3, delete_workers=2)
        ctx.channels = {"talk_delete": throttle.Channel(ChannelCfg("talk_delete", 0.4, 2, 10, 60, 600))}
        main._run_active(ctx)
        self.assertEqual(sorted(TALK.deleted), keys)
        stamps = sorted(TALK.delete_times)
        self.assertGreaterEqual(min(b - a for a, b in zip(stamps, stamps[1:])), 0.38)
        self.assertEqual(ctx.channels["talk_delete"].totals["ok"], 3)

    def test_only_200_and_204_mean_deleted(self):
        ctx, keys = self.ready(4)
        TALK.delete_statuses = [200, 202, 500, 404]
        for key in keys:
            pipeline.process(ctx, key, DELETE)
        rows = [db.get(ctx.db, k) for k in keys]
        self.assertEqual(rows[0]["deleted_by"], "auto")
        for row, code in ((rows[1], "202"), (rows[2], "500")):
            self.assertFalse(row["deleted"], code)
            self.assertEqual(row["fail_stage"], "delete", code)
            self.assertIn(code, row["last_error"])
        self.assertEqual(rows[3]["deleted_by"], "external")   # 404: в Толке уже нет

    def test_verify_catches_video_left_in_talk(self):
        ctx, keys = self.ready(1)
        TALK.delete_keeps = True                         # «удалено», а видео на месте
        pipeline.process(ctx, keys[0], DELETE)
        row = db.get(ctx.db, keys[0])
        self.assertFalse(row["deleted"])
        self.assertEqual(row["fail_stage"], "delete")
        self.assertIn("на месте", row["last_error"])
        self.assertEqual([k for k, _ in self.alerts], ["delete_verify"])
        self.assertIn(keys[0], self.alerts[0][1])
        ctx.cfg = replace(ctx.cfg, delete_verify=False)  # проверка выключена — верим ответу
        pipeline.process(ctx, keys[0], DELETE)
        self.assertEqual(db.get(ctx.db, keys[0])["deleted_by"], "auto")

    def test_daily_limit_counts_today_and_waits_for_midnight(self):
        ctx, keys = self.ready(4, delete_max_per_day=3)
        db.enroll(ctx.db, "earlier", created_date=iso(500), rec_dir=ctx.cfg.out_dir)
        db.update(ctx.db, "earlier", done=1, **db.deleted_fields("auto", None))  # сегодня уже 1
        main._run_active(ctx)
        self.assertEqual(len(TALK.deleted), 2)
        self.assertEqual(pipeline.deletions_held(ctx)[0], "limit")
        left = [k for k in keys if k not in TALK.deleted]
        for key in left:
            row = db.get(ctx.db, key)
            self.assertFalse(row["deleted"], key)
            self.assertFalse(row["fail_count"], "предел — не сбой: попытки не тратятся")
        pipeline.process(ctx, left[0], DELETE)           # запись, уже взятая в работу, — ждёт полуночи
        row = db.get(ctx.db, left[0])
        self.assertFalse(row["deleted"])
        self.assertFalse(row["fail_count"])
        midnight = (datetime.now().astimezone() + timedelta(days=1)).replace(
            hour=0, minute=0, second=0, microsecond=0)
        self.assertGreaterEqual(datetime.fromisoformat(row["next_due_at"]), midnight)

    def test_parallel_deleters_do_not_step_over_the_limit(self):
        ctx = make_ctx()
        quota = pipeline.DeleteQuota()
        self.assertTrue(quota.take(ctx.db, 2))           # два потока заняли места…
        self.assertTrue(quota.take(ctx.db, 2))
        self.assertFalse(quota.take(ctx.db, 2))          # …третьему уже нельзя, хотя удалений ещё нет
        quota.give_back(False)                           # первое не удалось — место свободно
        self.assertTrue(quota.take(ctx.db, 2))
        quota.give_back(True)
        quota.give_back(True)
        self.assertEqual(quota.used(ctx.db), 2)
        self.assertFalse(quota.take(ctx.db, 2))
        self.assertTrue(quota.take(ctx.db, 0))           # 0 — без предела

    def test_stop_switch_holds_every_automatic_deletion(self):
        ctx, keys = self.ready(2, min_duration=60)
        admin.set_deletions_paused(ctx.db, True, "boss")
        self.assertIn("deletions_pause", [r["action"] for r in db.admin_log(ctx.db)])
        main._run_active(ctx)
        self.assertEqual(TALK.deleted, [])
        pipeline.process(ctx, keys[0], DELETE)           # запись, уже взятая в работу
        row = db.get(ctx.db, keys[0])
        self.assertFalse(row["deleted"])
        self.assertFalse(row["fail_count"])
        self.assertTrue(row["next_due_at"])
        TALK.add("short1", created=iso(10), duration=10)  # короткая запись при подхвате
        main._handle_short(ctx, "short1", TALK.records["short1"], 10)
        row = db.get(ctx.db, "short1")
        self.assertFalse(row["deleted"])
        self.assertEqual((row["fail_stage"], row["fail_count"] or 0), ("delete", 0))
        self.assertEqual(TALK.deleted, [])
        admin.set_deletions_paused(ctx.db, False, "boss")
        db.update(ctx.db, keys[0], next_due_at=None)
        main._run_active(ctx)
        self.assertEqual(sorted(TALK.deleted), keys)
        db.update(ctx.db, "short1", next_due_at=iso(1))
        main._retry_short(ctx)
        self.assertEqual(db.get(ctx.db, "short1")["deleted_by"], "short")

    def test_stop_switch_pressed_while_waiting_for_queue(self):
        ctx, keys = self.ready(3, delete_workers=2)
        ctx.channels = {"talk_delete": throttle.Channel(ChannelCfg("talk_delete", 1.5, 3, 10, 60, 600))}
        run = threading.Thread(target=main._run_active, args=(ctx,))
        run.start()
        self.assertTrue(wait_for(lambda: TALK.deleted, timeout=5))
        admin.set_deletions_paused(ctx.db, True, "boss")  # второй поток ждёт очереди канала
        run.join(15)
        self.assertFalse(run.is_alive())
        self.assertEqual(len(TALK.deleted), 1, "удалили после нажатия стоп-крана")

    def test_channel_pause_and_resume_alerts_always_go(self):
        sent = []
        main._alert_at.clear()
        with mock.patch.object(main, "_notify_admins", lambda **kw: sent.append(kw["text"])):
            for _ in range(2):
                main._channel_event(None, "resumed", {"channel": "talk_delete", "downtime": 120})
                main._channel_event(None, "slow", {"channel": "tag", "interval": 0.8, "base": 0.2,
                                                   "error": "HTTP 429"})
            self.assertTrue(wait_for(lambda: len(sent) >= 3))
            time.sleep(0.2)
        self.assertEqual(sum("снова работает" in t for t in sent), 2)
        self.assertEqual(sum("замедлился" in t for t in sent), 1)    # замедление — раз в 6 ч


# =============================================================================
#  5а. Кампании: рассылка о старых записях по кнопке, ход, пауза, без дублей, волна удаления
# =============================================================================

def fast_channels(tag=0.01, mail=0.01, talk=0.01):
    return {"tag": throttle.Channel(ChannelCfg("tag", tag, 1, 10, 60, 600)),
            "mail": throttle.Channel(ChannelCfg("mail", mail, 1, 10, 60, 600)),
            "talk_delete": throttle.Channel(ChannelCfg("talk_delete", talk, 1, 10, 60, 600))}


class Campaigns(Base):
    def setUp(self):
        super().setUp()
        self.told = []
        campaigns.tell = lambda text, only_super=False, campaign=None: self.told.append(
            (text, only_super, campaign["id"] if campaign else None))
        pipeline.QUOTA = pipeline.DeleteQuota()

    def tearDown(self):
        campaigns.tell = None

    def setup_ctx(self, users=(("u1", "ivan"), ("u2", "petr"), ("u3", "olga")), in_tag=None,
                  **cfg_kw):
        ctx = make_ctx(**cfg_kw)
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        ctx.channels = fast_channels()
        for uid, login in users:
            db.upsert_user(ctx.db, login=login, email=f"{login}@corp.ru", first_name=login.title())
            if in_tag is None or uid in in_tag:
                MM.add_user(uid, login, f"{login}@corp.ru", login.title())
        return ctx

    def start(self, ctx):
        camp = db.campaign_last(ctx.db, campaigns.MAIL)
        db.campaign_update(ctx.db, camp["id"], state=campaigns.RUNNING,
                           started_at=datetime.now(timezone.utc).isoformat(), started_by="boss")
        return db.campaign(ctx.db, camp["id"])

    def dms(self, uid):
        return [p for p in MM.posts_in(dm_id(BOT_ID, uid)) if p["props"].get("old_records_campaign")]

    def test_ready_only_after_backlog_and_nothing_sent_before_button(self):
        ctx = self.setup_ctx()
        self.add(ctx, "old1", stages=pipeline.PHASE_STAGES["asr"])     # бэклог ещё не сохранён
        campaigns._prepare_mail(ctx)
        self.assertIsNone(db.campaign_last(ctx.db, campaigns.MAIL))
        pipeline.process(ctx, "old1", ARCHIVE)
        campaigns._prepare_mail(ctx)
        campaigns._prepare_mail(ctx)                                   # второй раз — не заводит
        camp = db.campaign_last(ctx.db, campaigns.MAIL)
        self.assertEqual((camp["state"], camp["total"], camp["id"]), ("ready", 3, 1))
        self.assertEqual([(only, cid) for _, only, cid in self.told], [(True, 1)])
        self.assertIn("получателей **3**", self.told[0][0])
        for uid in ("u1", "u2", "u3"):
            self.assertEqual(self.dms(uid), [], "разослано без кнопки")

    def test_run_counts_and_finishes_with_delete_wave(self):
        ctx = self.setup_ctx(in_tag={"u1", "u3"}, delete_delay_sec=0)
        self.add(ctx, "old1", stages=ARCHIVE)
        campaigns._prepare_mail(ctx)
        camp = self.start(ctx)
        campaigns.run_mail(ctx, camp, threading.Event())
        camp = db.campaign(ctx.db, camp["id"])
        self.assertEqual((camp["state"], camp["ok"], camp["unreachable"], camp["people"]),
                         ("done", 2, 1, 2))
        for uid in ("u1", "u3"):
            self.assertEqual(len(self.dms(uid)), 1, uid)
        self.assertEqual(db.get_meta(ctx.db, pipeline.OLD_RECORDS_FLAG), "1")
        wave = db.campaign_last(ctx.db, campaigns.DELETE)
        self.assertEqual((wave["state"], wave["total"]), ("waiting", 1))
        row = db.get(ctx.db, "old1")
        self.assertEqual((row["wave"], row["messages_sent"]), (wave["id"], 1))
        self.assertIn("рассылка о старых записях окончена", self.told[-1][0])

    def test_pause_after_current_and_resume_without_duplicates(self):
        users = [(f"u{i}", f"user{i}") for i in range(5)]
        ctx = self.setup_ctx(users=users)
        ctx.channels["tag"] = throttle.Channel(ChannelCfg("tag", 0.3, 1, 10, 60, 600))
        self.add(ctx, "old1", stages=ARCHIVE)
        campaigns._prepare_mail(ctx)
        camp = self.start(ctx)
        run = threading.Thread(target=campaigns.run_mail, args=(ctx, camp, threading.Event()))
        run.start()
        self.assertTrue(wait_for(lambda: sum(len(self.dms(u)) for u, _ in users) >= 2))
        db.campaign_update(ctx.db, camp["id"], state=campaigns.PAUSED)
        run.join(10)
        self.assertFalse(run.is_alive())
        sent = sum(len(self.dms(u)) for u, _ in users)
        self.assertLess(sent, 5)
        self.assertEqual(db.campaign(ctx.db, camp["id"])["state"], "paused")
        db.campaign_update(ctx.db, camp["id"], state=campaigns.RUNNING)
        campaigns.run_mail(ctx, db.campaign(ctx.db, camp["id"]), threading.Event())
        for uid, _ in users:
            self.assertEqual(len(self.dms(uid)), 1, uid)
        self.assertEqual(db.campaign(ctx.db, camp["id"])["ok"], 5)

    def test_lost_answer_and_crash_before_mark_do_not_duplicate(self):
        ctx = self.setup_ctx()
        self.add(ctx, "old1", stages=ARCHIVE)
        campaigns._prepare_mail(ctx)
        camp = self.start(ctx)
        # «демон упал после отправки u1, но до отметки»: сообщение в личке есть, отметки нет
        ctx.mm.send_old_records_dm("ivan", "ранее", email="ivan@corp.ru", campaign=camp["id"])
        MM.lose_next_post = 1                         # и ответ на одно из следующих потерялся
        campaigns.run_mail(ctx, camp, threading.Event())
        for uid in ("u1", "u2", "u3"):
            self.assertEqual(len(self.dms(uid)), 1, uid)
        self.assertEqual(db.campaign(ctx.db, camp["id"])["ok"], 3)

    def test_failures_go_to_ladder_then_get_delivered(self):
        ctx = self.setup_ctx(retry_delays_sec=(1, 2))
        self.add(ctx, "old1", stages=ARCHIVE)
        campaigns._prepare_mail(ctx)
        camp = self.start(ctx)
        MM.fail_post_status = 503
        run = threading.Thread(target=campaigns.run_mail, args=(ctx, camp, threading.Event()))
        run.start()
        self.assertTrue(wait_for(lambda: all((db.get_user(ctx.db, n) or {}).get("old_records_attempts")
                                             for n in ("ivan", "petr", "olga"))))
        self.assertEqual(db.campaign(ctx.db, camp["id"])["state"], "running")
        MM.fail_post_status = None
        run.join(20)
        self.assertFalse(run.is_alive())
        for uid in ("u1", "u2", "u3"):
            self.assertEqual(len(self.dms(uid)), 1, uid)
        self.assertEqual(db.campaign(ctx.db, camp["id"])["state"], "done")

    def test_nobody_reached_pauses_and_alerts(self):
        ctx = self.setup_ctx(retry_delays_sec=(1,))
        self.add(ctx, "old1", stages=ARCHIVE)
        campaigns._prepare_mail(ctx)
        camp = self.start(ctx)
        MM.fail_post_status = 503
        campaigns.run_mail(ctx, camp, threading.Event())
        camp = db.campaign(ctx.db, camp["id"])
        self.assertEqual(camp["state"], "paused")
        self.assertIn("503", camp["last_error"])
        self.assertIn("не дошла ни до кого", self.told[-1][0])
        self.assertNotEqual(db.get_meta(ctx.db, pipeline.OLD_RECORDS_FLAG), "1")
        self.assertIsNone(db.campaign_last(ctx.db, campaigns.DELETE))

    def test_delete_wave_waits_for_its_button(self):
        ctx = self.setup_ctx(delete_delay_sec=0)
        self.add(ctx, "old1", stages=ARCHIVE)
        campaigns.finish_mail(ctx, None)                  # рассылка прошла (волна, срок — сейчас)
        wave = db.campaign_last(ctx.db, campaigns.DELETE)
        self.assertEqual(db.get(ctx.db, "old1")["done"], 1, "видео волны не «припарковано»")
        later = iso(-1)
        self.assertEqual(db.due_records(ctx.db, later, phase="delete"), [])
        self.assertEqual([r["recording_key"] for p in db.PHASES
                          for r in db.due_records(ctx.db, later, phase=p)], [], "кто-то взял волну")
        campaigns.housekeeping(ctx)
        self.assertEqual(db.campaign(ctx.db, wave["id"])["state"], "ready")
        self.assertIn("`old1`", self.told[-1][0])                 # первые записи — в сводке
        self.assertEqual(self.told[-1][2], wave["id"])            # с кнопкой «Начать удаление»
        main._run_active(ctx)
        self.assertEqual(TALK.deleted, [], "удалено без кнопки")
        db.campaign_update(ctx.db, wave["id"], state=campaigns.RUNNING)
        woken = []
        campaigns.wake = lambda: woken.append(1)
        try:
            campaigns.housekeeping(ctx)
        finally:
            campaigns.wake = None
        self.assertEqual(woken, [1], "главный цикл не разбужен — удаления ждали бы до 5 мин")
        main._run_active(ctx)
        self.assertEqual(TALK.deleted, ["old1"])
        campaigns.housekeeping(ctx)
        self.assertEqual(db.campaign(ctx.db, wave["id"])["state"], "done")
        self.assertIn("удаление старых видео окончено", self.told[-1][0])

    def test_record_notifications_go_through_tag_channel_without_client_retries(self):
        ctx = make_ctx()
        ctx.channels = fast_channels()
        TALK.add("n1", created=iso(400), people=(("ivan", "Иван", "П", "ivan@corp.ru"),
                                                 ("petr", "Пётр", "С", "petr@corp.ru")))
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        MM.add_user("u2", "petr", "petr@corp.ru")
        main._enroll(ctx, "n1", TALK.records["n1"])
        MM.post_statuses = [429]                          # первое уведомление — «слишком часто»
        pipeline.process(ctx, "n1")
        posts = [c for c in MM.calls if c == ("POST", "/api/v4/posts")]
        self.assertEqual(len(posts), 2, "клиент Tag повторял 429 сам, мимо канала")
        tag = ctx.channels["tag"].totals
        self.assertEqual((tag["limited"], tag["ok"]), (1, 3))     # 2 поиска ЛС + 1 сообщение


# =============================================================================
#  5б. Бот: запуск по кнопке суперадмина, окно с цифрами, сообщение хода, пауза, стоп-кран
# =============================================================================

from test_review import bot, press, submit  # noqa: E402  (бот уже поднят набором ревью)


class CampaignBot(Base):
    def setUp(self):
        super().setUp()
        c = bot.conn
        c.execute("DELETE FROM campaigns")
        c.execute("UPDATE admins SET user_id=NULL WHERE username IN ('boss', 'deputy')")
        c.commit()
        db.add_admin(c, "boss", "system")
        db.set_superadmin(c, "boss")
        db.add_admin(c, "deputy", "system")
        db.set_deletions_paused(c, False)
        MM.add_user("uboss", "boss", "boss@corp.ru")
        MM.add_user("udep", "deputy", "deputy@corp.ru")
        bot._users.clear()
        self.boss, self.dep = dm_id(ADMIN_BOT_ID, "uboss"), dm_id(ADMIN_BOT_ID, "udep")

    def texts_in(self, channel):
        out = []
        for p in MM.posts_in(channel):
            out.append(p["message"])
            out += [a.get("text") or "" for a in p["props"].get("attachments") or []]
        return "\n".join(out)

    def test_start_only_by_superadmin_after_confirmation(self):
        cid = db.campaign_create(bot.conn, campaigns.MAIL, campaigns.READY, total=3)
        press("udep", self.dep, bot.amm.button("x", "admcampstart", id=cid))
        self.assertTrue(wait_for(lambda: "только суперадмин" in self.texts_in(self.dep)))
        self.assertEqual(MM.dialogs, [])
        press("uboss", self.boss, bot.amm.button("x", "admcampstart", id=cid))
        self.assertTrue(wait_for(lambda: MM.dialogs))
        dialog = MM.dialogs[-1]
        self.assertIn("Получателей: **3**", dialog["dialog"]["introduction_text"])
        self.assertEqual(db.campaign(bot.conn, cid)["state"], "ready", "запуск без подтверждения")
        self.assertEqual(submit("uboss", dialog, {}), {})
        camp = db.campaign(bot.conn, cid)
        self.assertEqual((camp["state"], camp["started_by"]), ("running", "boss"))
        self.assertIn("Рассылка о старых записях — идёт", self.texts_in(self.boss))
        self.assertEqual(len(json.loads(camp["progress"])), 1)
        self.assertIn("campaign_start", [r["action"] for r in db.admin_log(bot.conn)])

    def test_pause_and_resume_by_superadmin_refresh_by_any_admin(self):
        cid = db.campaign_create(bot.conn, campaigns.MAIL, campaigns.RUNNING, total=3)
        bot._post_progress(self.boss, db.campaign(bot.conn, cid))
        pause = bot.amm.button("x", "admcamppause", id=cid)
        press("udep", self.dep, pause)
        self.assertTrue(wait_for(lambda: "только суперадмин" in self.texts_in(self.dep)))
        self.assertEqual(db.campaign(bot.conn, cid)["state"], "running")
        r = press("uboss", self.boss, pause).get_json()
        self.assertIn("на паузе", r["update"]["props"]["attachments"][0]["text"])
        self.assertEqual(db.campaign(bot.conn, cid)["state"], "paused")
        r = press("udep", self.dep, bot.amm.button("x", "admcamprefresh", id=cid)).get_json()
        self.assertIn("на паузе", r["update"]["props"]["attachments"][0]["text"])
        press("uboss", self.boss, bot.amm.button("x", "admcampresume", id=cid))
        self.assertEqual(db.campaign(bot.conn, cid)["state"], "running")

    def test_progress_message_updates_itself_says_daemon_silent_and_final(self):
        cid = db.campaign_create(bot.conn, campaigns.MAIL, campaigns.RUNNING, total=3)
        old = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        db.campaign_update(bot.conn, cid, heartbeat=old, started_at=old)
        bot._post_progress(self.boss, db.campaign(bot.conn, cid))
        post = json.loads(db.campaign(bot.conn, cid)["progress"])[0]["post"]
        bot._refresh_progress()
        att = MM.posts[post]["props"]["attachments"][0]
        self.assertIn("Демон не отвечает 10 мин", att["text"])
        db.campaign_update(bot.conn, cid, state=campaigns.DONE)
        bot._refresh_progress()
        att = MM.posts[post]["props"]["attachments"][0]
        self.assertIn("— готово", att["text"])
        self.assertEqual(att["actions"], [])
        patches = len([c for c in MM.calls if c[0] == "PUT"])
        bot._refresh_progress()                             # итог показан — больше не трогаем
        self.assertEqual(len([c for c in MM.calls if c[0] == "PUT"]), patches)

    def test_stop_switch_any_admin_stops_only_superadmin_resumes(self):
        r = press("udep", self.dep, bot.amm.button("x", "admdelstop")).get_json()
        self.assertTrue(db.deletions_paused(bot.conn))
        self.assertIn("ВКЛЮЧЁН", " ".join(a.get("text") or "" for a in r["update"]["props"]["attachments"]))
        self.assertTrue(wait_for(lambda: "остановил все автоматические удаления" in self.texts_in(self.boss)))
        press("udep", self.dep, bot.amm.button("x", "admdelgo"))
        self.assertTrue(db.deletions_paused(bot.conn), "обычный админ снял стоп-кран")
        press("uboss", self.boss, bot.amm.button("x", "admdelgo"))
        self.assertFalse(db.deletions_paused(bot.conn))

    def test_panel_section_lists_campaigns_with_buttons(self):
        db.campaign_create(bot.conn, campaigns.MAIL, campaigns.READY, total=7)
        press("udep", self.dep, bot.amm.button("x", "admcampaigns"))
        self.assertTrue(wait_for(lambda: "готова, ждёт кнопки суперадмина" in self.texts_in(self.dep)))
        posts = MM.posts_in(self.dep)
        actions = [a["integration"]["context"]["action"] for p in posts
                   for att in p["props"].get("attachments") or [] for a in att.get("actions") or []]
        self.assertIn("admcampstart", actions)
        self.assertIn("admdelstop", actions)
        panel = admin.panel(bot.conn, bot.cfg, bot.amm)[0]["actions"]
        self.assertIn("admmailing", [a["integration"]["context"]["action"] for a in panel])

    def test_progress_text_shows_counts_speed_and_channel(self):
        cfg = replace(bot.cfg, send_to_mail=False)
        camp = {"id": 1, "kind": campaigns.MAIL, "state": "running", "rehearsal": 0, "ok": 120,
                "mail_ok": 0, "people": 120, "unreachable": 3, "skipped": 0,
                "heartbeat": datetime.now(timezone.utc).isoformat(), "last_error": None}
        nums = {"total": 1000, "left": 600, "processed": 400, "failing": 2, "gave_up": 1}
        until = (datetime.now(timezone.utc) + timedelta(minutes=2)).isoformat()
        chans = {"tag": {"state": "paused", "interval": 0.4, "paused_until": until,
                         "why": "10 сбоев подряд"}}
        text = campaigns.progress_text(bot.conn, cfg, camp, nums, speed=300, channels=chans)
        for part in ("Разослано сообщений: **120**", "Получили: **120** человек из 1 000",
                     "Не доставлено: 6 (нет в Tag 3 · сбой, идут повторы 2 · после всех повторов 1)",
                     "Осталось: **600** — 60,0%", "Скорость: 300 в мин · закончится ≈",
                     "Канал Tag: ⏸ стоит до", "10 сбоев подряд"):
            self.assertIn(part, text)


# =============================================================================
#  6. Репетиция (TAG_TEST_RECIPIENTS) в уведомлениях по записям
# =============================================================================

class RecordRehearsal(Base):
    PEOPLE = (("ivan", "Иван", "П", "ivan@corp.ru"), ("petr", "Пётр", "С", "petr@corp.ru"))

    def setup_record(self, **cfg_kw):
        ctx = make_ctx(**cfg_kw)
        TALK.add("r1", created=iso(400), people=self.PEOPLE)
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        MM.add_user("u2", "petr", "petr@corp.ru")
        main._enroll(ctx, "r1", TALK.records["r1"])
        return ctx

    def test_only_listed_get_it_and_record_waits_without_deletion_date(self):
        ctx = self.setup_record(tag_test_recipients=("ivan",))
        pipeline.process(ctx, "r1")
        self.assertEqual(len(MM.posts_in(dm_id(BOT_ID, "u1"))), 1)
        self.assertEqual(MM.posts_in(dm_id(BOT_ID, "u2")), [], "репетиция написала не из списка")
        row = db.get(ctx.db, "r1")
        self.assertFalse(row["messages_sent"])
        self.assertIsNone(row["delete_scheduled_at"], "срок удаления при репетиции")
        self.assertEqual(row["notified_usernames"], ["ivan"])
        self.assertFalse(row["fail_count"])
        wait = datetime.fromisoformat(row["next_due_at"]) - datetime.now(timezone.utc)
        self.assertGreater(wait.total_seconds(), 3000)
        ctx.cfg = replace(ctx.cfg, tag_test_recipients=())          # репетицию убрали
        db.update(ctx.db, "r1", next_due_at=None)
        pipeline.process(ctx, "r1")
        self.assertEqual(len(MM.posts_in(dm_id(BOT_ID, "u1"))), 1, "дубль тому, кто уже получил")
        self.assertEqual(len(MM.posts_in(dm_id(BOT_ID, "u2"))), 1)
        row = db.get(ctx.db, "r1")
        self.assertTrue(row["messages_sent"])
        self.assertTrue(row["delete_scheduled_at"])

    def test_mail_only_to_listed(self):
        ctx = self.setup_record(tag_test_recipients=("ivan",), send_to_tag=False, send_to_mail=True)
        sent = []
        with mock.patch("mailer.send_email", lambda subj, text, to: sent.append(to) or True):
            pipeline.process(ctx, "r1")
        self.assertEqual(sent, ["ivan@corp.ru"])


# =============================================================================
#  7. Самоконтроль: почасовые счётчики, сводка в лог, «нет прогресса», утренний отчёт, панель
# =============================================================================

class SelfControl(Base):
    def setUp(self):
        super().setUp()
        campaigns._flushed.clear()
        campaigns._summary.update(at=None, base={})
        campaigns._progress_seen.clear()
        self.told = []
        campaigns.tell = lambda text, only_super=False, campaign=None: self.told.append(text)

    def tearDown(self):
        campaigns.tell = None

    def ops(self, ch, ok=0, refused=0, limited=0, error=0):
        for kind, n in (("ok", ok), ("refused", refused), ("limited", limited), ("error", error)):
            for _ in range(n):
                t = ch.acquire()
                getattr(t, kind)()

    def snaps(self, ctx):
        return {n: c.snapshot() for n, c in ctx.channels.items()}

    def test_hourly_stats_are_not_counted_twice(self):
        ctx = make_ctx()
        ctx.channels = fast_channels(tag=0.0001)
        self.ops(ctx.channels["tag"], ok=3, refused=2, limited=1)
        campaigns.flush_stats(ctx, self.snaps(ctx))
        campaigns.flush_stats(ctx, self.snaps(ctx))              # ничего нового — не прибавляет
        self.ops(ctx.channels["tag"], ok=2)
        campaigns.flush_stats(ctx, self.snaps(ctx))
        sums = db.ops_sum(ctx.db, campaigns._hour(datetime.now(timezone.utc)))
        self.assertEqual(sums["tag"], {"ok": 5, "refused": 2, "limited": 1, "error": 0})
        self.ops(ctx.channels["tag"], error=1)
        campaigns.housekeeping(ctx)                              # демон пишет их сам раз в 10 с
        sums = db.ops_sum(ctx.db, campaigns._hour(datetime.now(timezone.utc)))
        self.assertEqual(sums["tag"]["error"], 1)

    def test_log_summary_every_five_minutes(self):
        ctx = make_ctx()
        ctx.channels = fast_channels(tag=0.0001)
        now = datetime.now(timezone.utc)
        campaigns.log_summary(ctx, self.snaps(ctx), now)        # точка отсчёта
        self.ops(ctx.channels["tag"], ok=4, error=1)
        with self.assertLogs("talk", "INFO") as cm:
            campaigns.log_summary(ctx, self.snaps(ctx), now + timedelta(minutes=5))
        self.assertIn("Tag — ок 4, недоступен адресат 0, 429: 0, сбоев 1", "\n".join(cm.output))
        with self.assertNoLogs("talk", "INFO"):
            campaigns.log_summary(ctx, self.snaps(ctx), now + timedelta(minutes=7))

    def test_stalled_campaign_alerts_once_and_not_when_channel_paused(self):
        ctx = make_ctx()
        ctx.channels = fast_channels()
        db.upsert_user(ctx.db, login="ivan", email="ivan@corp.ru")
        cid = db.campaign_create(ctx.db, campaigns.MAIL, campaigns.RUNNING, total=1)
        camp = db.campaign(ctx.db, cid)
        t0 = datetime.now(timezone.utc)
        ok = {"tag": {"state": "ok"}}
        campaigns.watch_progress(ctx, camp, ok, t0)
        campaigns.watch_progress(ctx, camp, ok, t0 + timedelta(minutes=10))
        self.assertEqual(self.told, [])
        campaigns.watch_progress(ctx, camp, ok, t0 + timedelta(minutes=16))
        self.assertEqual(len(self.told), 1)
        self.assertIn("прогресса нет уже 16 мин", self.told[0])
        campaigns.watch_progress(ctx, camp, ok, t0 + timedelta(minutes=30))
        self.assertEqual(len(self.told), 1, "тревога повторилась")
        campaigns._progress_seen.clear()
        paused = {"tag": {"state": "paused"}}
        campaigns.watch_progress(ctx, camp, paused, t0)
        campaigns.watch_progress(ctx, camp, paused, t0 + timedelta(minutes=40))
        self.assertEqual(len(self.told), 1, "тревога при паузе канала")

    def test_morning_report_and_panel_show_the_day(self):
        ctx = make_ctx()
        hour = campaigns._hour(datetime.now(timezone.utc))
        db.ops_add(ctx.db, hour, "tag", {"ok": 120, "refused": 3, "limited": 2})
        db.ops_add(ctx.db, hour, "talk_delete", {"ok": 7, "error": 1})
        db.enroll(ctx.db, "gone1", created_date=iso(500), rec_dir=ctx.cfg.out_dir)
        db.update(ctx.db, "gone1", done=1, **db.deleted_fields("auto", None))
        db.campaign_create(ctx.db, campaigns.DELETE, campaigns.READY, total=5)
        lines = "\n".join(campaigns.morning_lines(ctx.db, ctx.cfg))
        for part in ("отправлено 120, адресат недоступен 3, «слишком часто» 2",
                     "Удаление видео за сутки: удалено 1", "Удаление старых видео — готова"):
            self.assertIn(part, lines)
        sent = []
        with mock.patch.object(main, "_notify_admins", lambda c, text, **kw: sent.append(text) or True):
            main._morning_check(ctx)
        self.assertIn("Рассылка за сутки", "\n".join(sent), "строк нет в самом утреннем отчёте")
        db.set_meta(ctx.db, campaigns.CHANNELS_META, json.dumps(
            {"tag": {"state": "slow", "interval": 0.4}}))
        head = "\n".join(a.get("text") or "" for a in admin.campaigns_view(ctx.db, ctx.cfg, ctx.mm).atts)
        self.assertIn("Канал Tag: замедлен, пауза между запросами 400 мс · за час: ок 120", head)


# =============================================================================
#  8. Мягкая остановка: начатое доводится и отмечается, после запуска — без дублей
# =============================================================================

class SoftStop(Base):
    def tearDown(self):
        main._STOP.clear()

    def test_stop_mid_mailing_then_restart_without_duplicates(self):
        users = [(f"s{i}", f"stop{i}") for i in range(5)]
        ctx = make_ctx()
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        for uid, login in users:
            db.upsert_user(ctx.db, login=login, email=f"{login}@corp.ru")
            MM.add_user(uid, login, f"{login}@corp.ru")
        stop = threading.Event()
        ctx.channels = {"tag": throttle.Channel(ChannelCfg("tag", 0.4, 1, 10, 60, 600), stop=stop)}
        cid = db.campaign_create(ctx.db, campaigns.MAIL, campaigns.RUNNING, total=5)
        db.campaign_update(ctx.db, cid, started_at=datetime.now(timezone.utc).isoformat())

        def dms():
            return {u: len([p for p in MM.posts_in(dm_id(BOT_ID, u))
                            if p["props"].get("old_records_campaign")]) for u, _ in users}

        run = threading.Thread(target=campaigns.run_mail, args=(ctx, db.campaign(ctx.db, cid), stop))
        run.start()
        self.assertTrue(wait_for(lambda: sum(dms().values()) >= 2))
        stop.set()                                         # SIGTERM посреди рассылки
        ctx.channels["tag"].wake()
        run.join(3)
        self.assertFalse(run.is_alive(), "рассылка не остановилась")
        self.assertLess(sum(dms().values()), 5)
        self.assertEqual(db.campaign(ctx.db, cid)["state"], "running")   # не пауза: продолжит сама
        ctx.channels = {"tag": throttle.Channel(ChannelCfg("tag", 0.01, 1, 10, 60, 600))}
        campaigns.run_mail(ctx, db.campaign(ctx.db, cid), threading.Event())   # запуск после
        self.assertEqual(set(dms().values()), {1}, dms())

    def test_dispatcher_finishes_current_record_and_takes_no_new(self):
        ctx = make_ctx(notify_workers=1)
        ctx.channels = {"tag": throttle.Channel(ChannelCfg("tag", 0.01, 1, 10, 60, 600), stop=main._STOP)}
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        keys = ["st0", "st1", "st2"]
        for i, key in enumerate(keys):
            self.add(ctx, key, 400 - i, stages=ARCHIVE)
        MM.on_post = lambda payload: (None if main._STOP.is_set() else main._on_stop_signal(ctx))
        main._run_active(ctx)
        sent = [k for k in keys if db.get(ctx.db, k)["messages_sent"]]
        self.assertEqual(sent, ["st0"], "после сигнала взяты новые записи или брошена начатая")
        for key in keys[1:]:
            row = db.get(ctx.db, key)
            self.assertFalse(row["fail_count"], key)
            self.assertIsNone(row["next_due_at"], f"{key}: после сигнала запись взята в работу")

    def test_sigterm_daemon_process_exits_cleanly(self):
        work = tempfile.mkdtemp(dir=fakes.TMP)
        (h, m), _ = closed_window()                       # вне окон: демон спит до открытия
        closed = {f"TIME_{edge}_{ph}": f"{h:02d}:{m + (1 if edge == 'END' else 0):02d}"
                  for edge in ("START", "END") for ph in ("ASR", "LLM")}
        env = {**os.environ, **closed, "DB_PATH": os.path.join(work, "recordings.db")}
        proc = subprocess.Popen([sys.executable, "main.py"], cwd=ROOT, env=env, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        out = []
        reader = threading.Thread(target=lambda: out.extend(proc.stdout), daemon=True)
        reader.start()
        try:
            self.assertTrue(wait_for(lambda: any("вне рабочих окон" in line for line in out), 20))
            time.sleep(1)
            proc.send_signal(signal.SIGTERM)
            self.assertEqual(proc.wait(timeout=30), 0, "".join(out[-20:]))
        finally:
            if proc.poll() is None:
                proc.kill()
        reader.join(5)
        text = "".join(out)
        self.assertIn("сигнал остановки", text)
        self.assertIn("демон остановлен", text)


# =============================================================================
#  9. Объём: выборки идут по индексу, пометка волны — пачками
# =============================================================================

class Volume(Base):
    def test_due_records_take_empty_and_past_terms_but_not_future(self):
        ctx = make_ctx()
        for key, due, days in (("a_null", None, 30), ("b_past", iso(1), 20), ("c_future", iso(-1), 10)):
            db.enroll(ctx.db, key, created_date=iso(days), rec_dir=ctx.cfg.out_dir)
            db.update(ctx.db, key, next_due_at=due)
        got = [r["recording_key"] for r in db.due_records(ctx.db, datetime.now(timezone.utc).isoformat())]
        self.assertEqual(got, ["a_null", "b_past"])
        self.assertEqual(db.phase_count(ctx.db, datetime.now(timezone.utc).isoformat(), "asr"), 2)

    def test_backlog_marked_in_batches_and_parked(self):
        ctx = make_ctx()
        for i in range(5):
            key = f"bk{i}"
            db.enroll(ctx.db, key, created_date=iso(400 + i), rec_dir=ctx.cfg.out_dir)
            db.update(ctx.db, key, transcribed=1, saved_to_db=1)
        db.enroll(ctx.db, "young", created_date=iso(5), rec_dir=ctx.cfg.out_dir)
        db.update(ctx.db, "young", transcribed=1, saved_to_db=1)
        wave = db.campaign_create(ctx.db, campaigns.DELETE, campaigns.WAITING)
        n = db.mark_backlog_for_deletion(ctx.db, iso(90), iso(1), wave=wave, batch=2)
        self.assertEqual(n, 5)
        rows = [db.get(ctx.db, f"bk{i}") for i in range(5)]
        self.assertEqual({(r["wave"], r["done"], r["messages_sent"]) for r in rows}, {(wave, 1, 1)})
        self.assertIsNone(db.get(ctx.db, "young")["wave"])
        now_iso = datetime.now(timezone.utc).isoformat()
        self.assertEqual(db.wave_due(ctx.db, now_iso, 10), [], "волна берётся без запуска кампании")
        db.campaign_update(ctx.db, wave, state=campaigns.RUNNING)
        self.assertEqual([r["recording_key"] for r in db.wave_due(ctx.db, now_iso, 3)],
                         ["bk4", "bk3", "bk2"])                 # от старых к новым, не больше limit


# =============================================================================
#  Ревью 17.12: весь путь записи через четыре пула; найденное в ревью ветки
# =============================================================================

class ReviewFlow(Base):
    def test_full_flow_through_four_pools(self):
        """Старая запись проходит все стадии своими пулами; молодая ждёт своего возраста."""
        ctx = make_ctx(delete_delay_sec=0)
        ctx.channels = fast_channels()
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        for key, days in (("flow_old", 400), ("flow_young", 10)):
            TALK.add(key, created=iso(days))
            main._enroll(ctx, key, TALK.records[key])
        for _ in range(6):                               # пулы передают запись друг другу
            main._run_active(ctx)
            if db.get(ctx.db, "flow_old")["deleted"]:
                break
        old = db.get(ctx.db, "flow_old")
        for flag in ("transcribed", "improved", "summarized", "saved_to_db", "messages_sent", "deleted"):
            self.assertTrue(old[flag], flag)
        self.assertEqual((old["deleted_by"], TALK.deleted), ("auto", ["flow_old"]))
        self.assertEqual(len(MM.posts_in(dm_id(BOT_ID, "u1"))), 1)
        young = db.get(ctx.db, "flow_young")
        self.assertTrue(young["saved_to_db"])
        self.assertFalse(young["messages_sent"])
        self.assertGreater(datetime.fromisoformat(young["next_due_at"]),
                           datetime.now(timezone.utc) + timedelta(days=300))



SIMULATE = {"real_delete": False, "simulate_delete": True}


class ReviewFindings(Base):
    def setUp(self):
        super().setUp()
        pipeline.QUOTA = pipeline.DeleteQuota()
        campaigns._held_seen.clear()
        self.told = []
        campaigns.tell = lambda text, only_super=False, campaign=None: self.told.append(
            (text, campaign["id"] if campaign else None))

    def tearDown(self):
        campaigns.tell = None
        campaigns.wake = None

    def real(self, ctx):
        ctx.cfg = replace(ctx.cfg, real_delete=True, simulate_delete=False)

    def test_real_delete_flip_deletes_what_was_only_simulated(self):
        ctx = make_ctx(delete_delay_sec=0, **SIMULATE)
        ctx.channels = fast_channels()
        MM.add_user("u1", "ivan", "ivan@corp.ru")
        self.add(ctx, "sim1", stages=None)
        main._run_active(ctx)
        main._run_active(ctx)
        row = db.get(ctx.db, "sim1")
        self.assertEqual((row["delete_simulated"], row["done"], TALK.deleted), (1, 1, []))
        self.real(ctx)
        self.assertEqual(db.revive_simulated(ctx.db), (1, 0, 0))
        main._run_active(ctx)
        self.assertEqual(TALK.deleted, ["sim1"], "после REAL_DELETE=1 видео так и не удалили бы")

    def test_simulated_wave_reopens_its_campaign_for_the_button(self):
        ctx = make_ctx(delete_delay_sec=0, **SIMULATE)
        ctx.channels = fast_channels()
        self.add(ctx, "simw", stages=ARCHIVE)
        campaigns.finish_mail(ctx, None)
        wave = db.campaign_last(ctx.db, campaigns.DELETE)
        db.campaign_update(ctx.db, wave["id"], state=campaigns.RUNNING)
        main._run_active(ctx)
        campaigns.housekeeping(ctx)
        self.assertEqual(db.campaign(ctx.db, wave["id"])["state"], "done")
        self.assertTrue(db.get(ctx.db, "simw")["delete_simulated"])
        self.real(ctx)
        self.assertEqual(db.revive_simulated(ctx.db), (0, 1, 0))
        self.assertEqual(db.campaign(ctx.db, wave["id"])["state"], "ready")
        campaigns.housekeeping(ctx)
        self.assertIn("пора удалять", self.told[-1][0])
        self.assertEqual(self.told[-1][1], wave["id"])           # снова с кнопкой
        main._run_active(ctx)
        self.assertEqual(TALK.deleted, [], "волна удалена без кнопки")
        db.campaign_update(ctx.db, wave["id"], state=campaigns.RUNNING)
        main._run_active(ctx)
        self.assertEqual(TALK.deleted, ["simw"])

    def test_simulated_short_record_is_deleted_after_flip(self):
        ctx = make_ctx(min_duration=60, **SIMULATE)
        TALK.add("simshort", created=iso(10), duration=10)
        main._handle_short(ctx, "simshort", TALK.records["simshort"], 10)
        self.assertTrue(db.get(ctx.db, "simshort")["delete_simulated"])
        self.real(ctx)
        self.assertEqual(db.revive_simulated(ctx.db), (0, 0, 1))
        main._retry_short(ctx)
        self.assertEqual(db.get(ctx.db, "simshort")["deleted_by"], "short")

    def test_daemon_revives_simulated_at_start_with_real_delete(self):
        work = tempfile.mkdtemp(dir=fakes.TMP)
        path = os.path.join(work, "recordings.db")
        c = db.connect(path)
        db.enroll(c, "simd", created_date=iso(400), rec_dir=work)
        db.update(c, "simd", transcribed=1, saved_to_db=1, messages_sent=1, delete_simulated=1,
                  done=1, delete_scheduled_at=iso(1))
        c.close()
        (h, m), _ = closed_window()
        closed = {f"TIME_{edge}_{ph}": f"{h:02d}:{m + (1 if edge == 'END' else 0):02d}"
                  for edge in ("START", "END") for ph in ("ASR", "LLM")}
        proc = subprocess.Popen([sys.executable, "main.py"], cwd=ROOT, text=True,
                                env={**os.environ, **closed, "DB_PATH": path, "REAL_DELETE": "1"},
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        out = []
        threading.Thread(target=lambda: out.extend(proc.stdout), daemon=True).start()
        try:
            self.assertTrue(wait_for(lambda: any("вне рабочих окон" in line for line in out), 20),
                            "".join(out[-10:]))
        finally:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)
        row = db.get(db.connect(path), "simd")
        self.assertEqual((row["delete_simulated"], row["done"]), (0, 0))

    def test_short_record_does_not_wait_for_paused_delete_channel(self):
        """Короткие удаляются в главном потоке: пауза канала Толка не должна останавливать демон."""
        ctx = make_ctx(min_duration=60)
        ch = throttle.Channel(ChannelCfg("talk_delete", 0.01, 1, 1, 30, 600))
        ch.acquire().error("HTTP 503")                    # канал встал на паузу 30 с
        ctx.channels = {"talk_delete": ch}
        TALK.add("busyshort", created=iso(10), duration=10)
        run = threading.Thread(target=main._handle_short, daemon=True,
                               args=(ctx, "busyshort", TALK.records["busyshort"], 10))
        run.start()
        run.join(3)
        self.assertFalse(run.is_alive(), "главный поток ждёт паузу канала")
        row = db.get(ctx.db, "busyshort")
        self.assertEqual((row["deleted"], row["fail_stage"], row["fail_count"] or 0), (0, "delete", 0))
        self.assertTrue(row["next_due_at"])

    def test_ready_message_retried_while_tag_is_down(self):
        ctx = make_ctx()
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        db.upsert_user(ctx.db, login="ivan", email="ivan@corp.ru")
        sent = []
        campaigns.tell = lambda text, only_super=False, campaign=None: (sent.append(text), False)[1]
        campaigns._prepare_mail(ctx)                       # Tag лежит — «готова» не дошло
        campaigns.tell = lambda text, only_super=False, campaign=None: sent.append(text) or True
        campaigns.housekeeping(ctx)                        # через 10 с — снова, а не через сутки
        self.assertEqual(len(sent), 2)
        self.assertIn("готова рассылка", sent[-1])
        campaigns.housekeeping(ctx)
        self.assertEqual(len(sent), 2, "дошедшее «готова» повторилось")

    def test_wave_marking_resumed_after_failure_not_doubled(self):
        ctx = make_ctx(delete_delay_sec=0)
        for i in range(3):
            self.add(ctx, f"wf{i}", 400 + i, stages=ARCHIVE)
        real_mark = db.mark_backlog_for_deletion

        def broken(conn, cutoff, delete_at, wave=None, batch=1000):
            real_mark(conn, cutoff, delete_at, wave=wave, batch=1)   # одна пачка…
            raise RuntimeError("database is locked")                   # …и сбой

        with mock.patch.object(db, "mark_backlog_for_deletion", side_effect=lambda *a, **k: broken(*a, **k), autospec=False):
            with self.assertRaises(RuntimeError):
                campaigns.finish_mail(ctx, None)
        campaigns.finish_mail(ctx, None)                   # повтор после сбоя
        waves = [c for c in db.campaigns_recent(ctx.db, 10) if c["kind"] == campaigns.DELETE]
        self.assertEqual(len(waves), 1, "вторая волна удаления")
        self.assertEqual(waves[0]["total"], 3)

    def test_campaign_pauses_when_sending_is_turned_off(self):
        """SEND_TO_TAG=0 и SEND_TO_MAIL=0 посреди кампании — пауза, а не «окончена» с волной удаления."""
        ctx = make_ctx(send_to_tag=False, send_to_mail=False, delete_delay_sec=0)
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        self.add(ctx, "off1", stages=ARCHIVE)
        db.upsert_user(ctx.db, login="ivan", email="ivan@corp.ru")
        cid = db.campaign_create(ctx.db, campaigns.MAIL, campaigns.RUNNING, total=1)
        campaigns.run_mail(ctx, db.campaign(ctx.db, cid), threading.Event())
        camp = db.campaign(ctx.db, cid)
        self.assertEqual(camp["state"], "paused")
        self.assertIn("SEND_TO_TAG=0", camp["last_error"])
        self.assertNotEqual(db.get_meta(ctx.db, pipeline.OLD_RECORDS_FLAG), "1")
        self.assertIsNone(db.campaign_last(ctx.db, campaigns.DELETE), "волна удаления без рассылки")

    def test_rehearsal_recipients_are_tag_nicks_not_talk_logins(self):
        ctx = make_ctx(tag_test_recipients=("tester",))
        ctx.channels = fast_channels()
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        db.upsert_user(ctx.db, login="t1", email="tester@corp.ru")     # логин Толка ≠ ник Tag
        db.upsert_user(ctx.db, login="ivan", email="ivan@corp.ru")
        MM.add_user("u1", "tester", "tester@corp.ru")
        MM.add_user("u2", "ivan", "ivan@corp.ru")
        cid = db.campaign_create(ctx.db, campaigns.MAIL, campaigns.RUNNING, total=2, rehearsal=True)
        campaigns.run_mail(ctx, db.campaign(ctx.db, cid), threading.Event())
        self.assertEqual(len(MM.posts_in(dm_id(BOT_ID, "u1"))), 1, "репетиция не дошла до тестера")
        self.assertEqual(MM.posts_in(dm_id(BOT_ID, "u2")), [])

    def test_user_without_email_is_not_looked_up_by_nick(self):
        ctx = make_ctx()
        ctx.channels = fast_channels()
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        db.upsert_user(ctx.db, login="sidorov", email=None)
        MM.add_user("u3", "sidorov", "sidorov@other.io")              # тёзка с тем же ником
        cid = db.campaign_create(ctx.db, campaigns.MAIL, campaigns.RUNNING, total=1)
        campaigns.run_mail(ctx, db.campaign(ctx.db, cid), threading.Event())
        self.assertEqual(MM.posts_in(dm_id(BOT_ID, "u3")), [], "тёзке ушло чужое сообщение")
        self.assertEqual(db.campaign(ctx.db, cid)["unreachable"], 1)

    def test_deleted_progress_message_is_not_patched_forever(self):
        from test_review import bot
        bot.conn.execute("DELETE FROM campaigns")
        bot.conn.commit()
        cid = db.campaign_create(bot.conn, campaigns.MAIL, campaigns.RUNNING, total=1)
        MM.add_user("uboss", "boss", "boss@corp.ru")
        bot._post_progress(dm_id(ADMIN_BOT_ID, "uboss"), db.campaign(bot.conn, cid))
        post = json.loads(db.campaign(bot.conn, cid)["progress"])[0]["post"]
        del MM.posts[post]                                          # админ удалил сообщение хода
        bot._refresh_progress()
        puts = len([c for c in MM.calls if c[0] == "PUT"])
        bot._refresh_progress()
        self.assertEqual(len([c for c in MM.calls if c[0] == "PUT"]), puts)

    def test_releasing_stop_switch_wakes_main_loop(self):
        ctx = make_ctx()
        woken = []
        campaigns.wake = lambda: woken.append(1)
        db.set_deletions_paused(ctx.db, True)
        campaigns.housekeeping(ctx)
        db.set_deletions_paused(ctx.db, False)
        campaigns.housekeeping(ctx)
        self.assertEqual(woken, [1])

    def test_progress_total_counts_users_added_later(self):
        ctx = make_ctx()
        for i in range(15):
            db.upsert_user(ctx.db, login=f"late{i}", email=f"late{i}@corp.ru")
        cid = db.campaign_create(ctx.db, campaigns.MAIL, campaigns.RUNNING, total=10)
        nums = campaigns.progress_numbers(ctx.db, ctx.cfg, db.campaign(ctx.db, cid))
        self.assertGreaterEqual(nums["total"], nums["left"])
        self.assertGreaterEqual(nums["processed"], 0)

    def test_start_succeeds_even_if_progress_message_fails(self):
        from test_review import bot, press, submit
        bot.conn.execute("DELETE FROM campaigns")
        bot.conn.execute("UPDATE admins SET user_id=NULL WHERE username='boss'")
        bot.conn.commit()
        db.add_admin(bot.conn, "boss", "system")
        db.set_superadmin(bot.conn, "boss")
        MM.add_user("uboss", "boss", "boss@corp.ru")
        bot._users.clear()
        cid = db.campaign_create(bot.conn, campaigns.MAIL, campaigns.READY, total=1)
        ch = dm_id(ADMIN_BOT_ID, "uboss")
        press("uboss", ch, bot.amm.button("x", "admcampstart", id=cid))
        self.assertTrue(wait_for(lambda: MM.dialogs))
        with mock.patch.object(bot, "_post_progress", side_effect=RuntimeError("Tag 503")):
            self.assertEqual(submit("uboss", MM.dialogs[-1], {}), {})
        self.assertEqual(db.campaign(bot.conn, cid)["state"], "running")



# =============================================================================
#  Доработка 17.12: «📣 Массовая рассылка» в панели, проверка получателей в Tag
# =============================================================================

class MailingPanel(Base):
    def setUp(self):
        super().setUp()
        self.told = []
        campaigns.tell = lambda text, only_super=False, campaign=None: self.told.append(text) or True

    def tearDown(self):
        campaigns.tell = None

    def people(self, ctx):
        for login, email in (("act", "act@corp.ru"), ("off", "off@corp.ru"), ("none", "none@corp.ru"),
                             ("twin", "twin@corp.ru"), ("noemail", None)):
            db.upsert_user(ctx.db, login=login, email=email)
        MM.add_user("ua", "act", "act@corp.ru")
        MM.add_user("uo", "off", "off@corp.ru", deleted=True)
        MM.add_user("ut", "twin", "twin@other.io")              # тот же ник, другая почта
        MM.add_user("un", "noemail", "noemail@corp.ru")          # ник как логин, но почты у нас нет

    def test_recipients_checked_in_tag_in_batches(self):
        ctx = make_ctx()
        ctx.channels = fast_channels()
        self.people(ctx)
        MM.usernames_calls = 0
        self.assertTrue(campaigns.check_recipients(ctx))
        got = {u["login"]: u["tag_status"] for u in db.list_users(ctx.db)}
        self.assertEqual(got, {"act": "active", "off": "inactive", "none": "missing",
                               "twin": "missing", "noemail": "no_email"})
        self.assertEqual(MM.usernames_calls, 1, "по одному запросу на человека")
        ov = db.users_overview(ctx.db, need_tag=True, need_mail=False)
        self.assertEqual((ov["active"], ov["inactive"], ov["missing"], ov["no_email"], ov["unchecked"]),
                         (1, 1, 2, 1, 0))
        self.assertTrue(db.get_meta(ctx.db, campaigns.CHECKED_META))

    def test_mailing_text_tells_everything_before_start(self):
        ctx = make_ctx(delete_delay_sec=3600)
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        self.add(ctx, "m_saved", 400, stages=ARCHIVE)
        self.add(ctx, "m_busy", 401, stages=pipeline.PHASE_STAGES["asr"])
        self.add(ctx, "m_prot", 402, stages=ARCHIVE)
        db.update(ctx.db, "m_prot", protected=1)
        self.people(ctx)
        text = campaigns.mailing_text(ctx.db, ctx.cfg)
        for part in ("не готова: старые записи ещё обрабатываются", "всего 3", "тексты готовы 2",
                     "ещё обрабатываются 1", "уйдут в удаление: **1**", "под запретом (админа или Толка) 1",
                     "получат сообщение **6**", "Проверка в Tag ещё не проводилась", "**Рассылка:** ≈",
                     "**Видео удалятся через 1 ч**", "только по кнопке «▶ Начать удаление»",
                     "меньше недели"):
            self.assertIn(part, text)
        ctx.cfg = replace(ctx.cfg, delete_delay_sec=7 * 86400)
        text = campaigns.mailing_text(ctx.db, ctx.cfg)
        self.assertIn("**Видео удалятся через 7 сут**", text)
        self.assertNotIn("меньше недели", text)

    def test_ready_message_includes_tag_check(self):
        ctx = make_ctx()
        ctx.channels = fast_channels()
        db.set_meta(ctx.db, pipeline.OLD_RECORDS_FLAG, "0")
        self.people(ctx)
        campaigns._prepare_mail(ctx)
        self.assertIn("Проверка в Tag", self.told[-1])
        self.assertIn("есть **1** · отключены 1 · нет в Tag 2 · без почты 1", self.told[-1])

    def test_recheck_requested_from_panel_is_done_by_daemon(self):
        ctx = make_ctx()
        ctx.channels = fast_channels()
        self.people(ctx)
        db.set_meta(ctx.db, campaigns.CHECK_REQUEST_META, "1")
        self.assertIn("запрошена", campaigns.mailing_text(ctx.db, ctx.cfg))
        stop = threading.Event()
        loop = threading.Thread(target=campaigns.mail_loop, args=(ctx, stop), daemon=True)
        loop.start()
        try:
            self.assertTrue(wait_for(lambda: db.get_meta(ctx.db, campaigns.CHECK_REQUEST_META) == ""))
        finally:
            stop.set()
            loop.join(10)
        self.assertEqual(db.get_user(ctx.db, "off")["tag_status"], "inactive")

    def test_panel_button_posts_mailing_summary_with_controls(self):
        from test_review import bot, press
        bot.conn.execute("DELETE FROM campaigns")
        bot.conn.execute("UPDATE admins SET user_id=NULL WHERE username='deputy'")
        bot.conn.commit()
        db.add_admin(bot.conn, "deputy", "system")
        MM.add_user("udep", "deputy", "deputy@corp.ru")
        bot._users.clear()
        cid = db.campaign_create(bot.conn, campaigns.MAIL, campaigns.READY, total=3)
        ch = dm_id(ADMIN_BOT_ID, "udep")
        panel = admin.panel(bot.conn, bot.cfg, bot.amm)[0]["actions"]
        button = [a for a in panel if a["integration"]["context"]["action"] == "admmailing"][0]
        self.assertEqual(button["name"], "📣 Массовая рассылка")
        press("udep", ch, button)

        def summary():
            return [p for p in MM.posts_in(ch) if not p["root_id"] and
                    "Массовая рассылка о старых записях" in json.dumps(p["props"], ensure_ascii=False)]

        self.assertTrue(wait_for(summary), "сводка не пришла отдельным сообщением")
        posts = summary()
        acts = [a["integration"]["context"] for att in posts[-1]["props"]["attachments"]
                for a in att.get("actions") or []]
        names = {a["action"] for a in acts}
        self.assertTrue({"admcampstart", "admcheckrcpt", "admmailing", "admdelstop"} <= names, names)
        self.assertIn(str(cid), [a.get("id") for a in acts if a["action"] == "admcampstart"])
        check = [a for att in posts[-1]["props"]["attachments"] for a in att.get("actions") or []
                 if a["integration"]["context"]["action"] == "admcheckrcpt"][0]
        r = press("udep", ch, check).get_json()
        self.assertEqual(db.get_meta(bot.conn, campaigns.CHECK_REQUEST_META), "1")
        self.assertIn("запрошена", r["update"]["props"]["attachments"][0]["text"])
        db.set_meta(bot.conn, campaigns.CHECK_REQUEST_META, "")


if __name__ == "__main__":
    unittest.main()

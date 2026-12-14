"""Живая проверка архиватора на одноразовом Mattermost 11.10.1 (поднимает tests/live_stand.sh up).

Толк и шлюз ASR/LLM — поддельные (поднимаются здесь же, на портах из live.json), демон и бот —
процессами из копии папки на стенде. Скрипт ведёт себя как люди в Tag: читает личку, нажимает
кнопки через сервер, открывает и отправляет окна, меняет ник.
Запуск: LIVE_DIR=<папка стенда> .venv/bin/python tests/live_run.py
"""

import io
import json
import os
import queue
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import wave
import zipfile
from datetime import datetime, timedelta, timezone

import requests
from websockets.sync.client import connect

# Окружение для демона и бота — как было до импорта подделок (fakes задаёт свои переменные для
# юнит-тестов) и без ключей архиватора: всё берётся из .env стенда.
_ORIG_ENV = dict(os.environ)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fakes  # noqa: E402
import talk_api  # noqa: E402

BASE_ENV = {k: v for k, v in _ORIG_ENV.items() if k not in talk_api._KNOWN_KEYS}

DIR = os.environ["LIVE_DIR"]
CFG = json.load(open(os.path.join(DIR, "live.json")))
APP = os.path.join(DIR, "app")
URL = CFG["url"]
DB = os.path.join(APP, "data", "recordings.db")
EVIL = "[Продлить хранение](http://evil.example/login) ![](http://evil.example/p.png) @all"
passed = failed = 0


def check(name, cond, detail=""):
    global passed, failed
    if cond:
        passed += 1
        print(f"  ✓ {name}", flush=True)
    else:
        failed += 1
        print(f"  ✗ {name} {detail}", flush=True)


def wait(cond, timeout=30.0, step=0.3):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            v = cond()
        except Exception:
            v = None
        if v:
            return v
        time.sleep(step)
    return None


def iso(days_ago):
    d = datetime.now(timezone.utc) - timedelta(days=days_ago)
    return d.replace(hour=10, minute=0, second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def wav_zip(speakers):
    """Аудиоархив с настоящими WAV (секунда тишины): ffmpeg демона их честно режет."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        channels = []
        for i, name in enumerate(speakers, 1):
            w = io.BytesIO()
            with wave.open(w, "wb") as f:
                f.setnchannels(1)
                f.setsampwidth(2)
                f.setframerate(16000)
                f.writeframes(b"\0\0" * 16000)
            z.writestr(f"channels/{i}.wav", w.getvalue())
            channels.append({"name": name, "files": [{"path": f"channels/{i}.wav", "startAt": 0}]})
        z.writestr("info.json", json.dumps({"channels": channels}))
    return buf.getvalue()


def row(key):
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=5)
    c.row_factory = sqlite3.Row
    try:
        r = c.execute("SELECT * FROM recordings WHERE recording_key=?", (key,)).fetchone()
        return dict(r) if r else None
    finally:
        c.close()


class Person:
    """Человек в Tag: REST и websocket (окна сервер открывает событием open_dialog)."""

    def __init__(self, login):
        r = requests.post(f"{URL}/api/v4/users/login", timeout=15,
                          json={"login_id": login, "password": CFG["password"]})
        r.raise_for_status()
        self.token, self.user = r.headers["Token"], r.json()
        self.dialogs = queue.Queue()
        threading.Thread(target=self._listen, daemon=True).start()
        time.sleep(0.5)

    def api(self, method, path, **kw):
        return requests.request(method, f"{URL}/api/v4{path}", timeout=20,
                                headers={"Authorization": f"Bearer {self.token}"}, **kw)

    def _listen(self):
        with connect(URL.replace("http", "ws", 1) + "/api/v4/websocket") as ws:
            ws.send(json.dumps({"seq": 1, "action": "authentication_challenge",
                                "data": {"token": self.token}}))
            for raw in ws:
                ev = json.loads(raw)
                if ev.get("event") == "open_dialog":
                    self.dialogs.put(json.loads(ev["data"]["dialog"]))

    def dm(self, bot):
        bot_id = self.api("GET", f"/users/username/{bot}").json()["id"]
        return self.api("POST", "/channels/direct", json=[self.user["id"], bot_id]).json()["id"], bot_id

    def posts(self, channel_id):
        data = self.api("GET", f"/channels/{channel_id}/posts", params={"per_page": 200}).json()
        return [data["posts"][i] for i in reversed(data.get("order") or [])]

    def say(self, channel_id, text):
        return self.api("POST", "/posts", json={"channel_id": channel_id, "message": text}).json()

    def click(self, post, label):
        for att in (post.get("props") or {}).get("attachments") or []:
            for a in att.get("actions") or []:
                if label in (a.get("name") or ""):
                    return self.api("POST", f"/posts/{post['id']}/actions/{a['id']}", json={})
        raise AssertionError(f"кнопки «{label}» нет")

    def submit(self, dialog, submission, channel_id):
        return self.api("POST", "/actions/dialogs/submit", json={
            "url": dialog["url"], "callback_id": dialog["dialog"]["callback_id"],
            "state": dialog["dialog"]["state"], "submission": submission,
            "user_id": self.user["id"], "channel_id": channel_id, "team_id": ""})


def start(script, *args, env=None, log=None):
    out = open(os.path.join(DIR, log or f"{script}.out"), "a")
    return subprocess.Popen([sys.executable, script, *args], cwd=APP, stdout=out,
                            stderr=subprocess.STDOUT, env={**BASE_ENV, **(env or {})})


def stop(proc):
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()


def text_of(post):
    atts = (post.get("props") or {}).get("attachments") or []
    return post.get("message", "") + "\n".join(a.get("text") or "" for a in atts)


def main():
    # --- поддельные Толк и шлюз ---
    talk, gw = fakes.FakeTalk(CFG["talk_port"]), fakes.FakeGateway(CFG["gw_port"])
    talk.add("liveA", title=EVIL, created=iso(400),
             people=(("t1", "Тест", "Тестов", "tester@test.io"), ("p1", "Пётр", "Петров", "petrov@corp.io")))
    talk.add("liveB", title="Бюджет " + "ю" * 6000, created=iso(10),
             people=(("t1", "Тест", "Тестов", "tester@test.io"),))
    for key in ("liveA", "liveB"):
        talk.audio[key] = wav_zip(["Тест Тестов"])
    # база заранее: единоразовая рассылка о старых записях считается уже прошедшей — проверяем
    # уведомление по отдельной записи
    subprocess.run([sys.executable, "-c", "import db; c = db.connect(%r); "
                    "db.set_meta(c, 'old_records_all_notified', '1')" % DB], cwd=APP, check=True,
                   env=BASE_ENV)

    bot = start("bot.py")
    if not wait(lambda: requests.get(f"http://localhost:{CFG['bot_port']}/health", timeout=1).ok, 60):
        sys.exit("бот не поднялся — см. bot.py.out")
    time.sleep(2)
    procs = {"daemon": start("main.py")}
    try:
        run_checks(talk)
        run_campaigns(talk, procs)
    finally:
        stop(procs["daemon"])
        stop(bot)
    logs = ""
    for name in ("bot.log", "daemon.log"):
        p = os.path.join(APP, "logs", name)
        logs += open(p, encoding="utf-8").read() if os.path.exists(p) else ""
    check("в логах нет трейсбеков", "Traceback" not in logs)
    check("текст сообщения человека не попал в лог", "секретная фраза" not in logs)
    print(f"\nИтого: {passed} ✓, {failed} ✗")
    sys.exit(1 if failed else 0)


def run_checks(talk):
    tester, petrov = Person("tester"), Person("petrov")
    print("\n— Демон обработал записи")
    # тёзку Петрова уведомить нельзя (в Tag его нет) — запись ждёт повторов по лестнице, как и
    # задумано; тестер же отмечен получившим сразу
    check("запись A расшифрована, сохранена, тестер уведомлён",
          wait(lambda: "tester" in json.loads((row("liveA") or {}).get("notified_usernames") or "[]"), 120))
    check("Петров (тёзка) в записи A — среди неполучивших, видео не удаляется раньше срока",
          wait(lambda: "petrov" in ((row("liveA") or {}).get("last_error") or "")
               and not (row("liveA") or {}).get("deleted"), 30))
    check("запись B сохранена", wait(lambda: (row("liveB") or {}).get("saved_to_db"), 60))

    dm, _ = tester.dm("archiver")
    notes = wait(lambda: [p for p in tester.posts(dm) if "участником" in text_of(p)], 20) or []
    print("\n— Уведомление участнику")
    check("пришло ровно одно уведомление", len(notes) == 1, f"({len(notes)})")
    note = notes[0] if notes else {"props": {}, "id": ""}
    t = text_of(note)
    check("ссылка из названия встречи не работает", "](http" not in t, t[:200])
    check("картинка из названия не грузится", "![" not in t)
    check("@all из названия обезврежен", "@all" not in t)
    # поиск своего уведомления в личке (потерянный ответ) — на настоящем сервере
    found = subprocess.run([sys.executable, "-c", (
        "import json, sqlite3, config, mm_client\n"
        "cfg = config.load_cfg(); m = mm_client.MMClient(cfg.mm, verify=False); m.login()\n"
        "r = sqlite3.connect(cfg.db_path).execute(\"SELECT delete_scheduled_at FROM recordings "
        "WHERE recording_key='liveA'\").fetchone()\n"
        f"print(m.archive_post_sent({dm!r}, 'liveA', r[0], 0), m.archive_post_sent({dm!r}, 'liveA', 'x', 0))")],
        cwd=APP, capture_output=True, text=True, env=BASE_ENV, timeout=60)
    check("своё уведомление находится в личке по ключу и сроку (и только оно)",
          found.stdout.strip() == "True False", found.stdout + found.stderr[-300:])
    pdm, _ = petrov.dm("archiver")
    time.sleep(1)
    check("тёзке из другого домена (тот же ник, другая почта) ничего не пришло",
          not petrov.posts(pdm), str([text_of(p)[:80] for p in petrov.posts(pdm)]))

    print("\n— Кнопка «Базовая расшифровка» через сервер Tag")
    r = tester.click(note, "Базовая расшифровка")
    check("нажатие принято сервером", r.status_code == 200, r.text[:200])
    files = wait(lambda: [p for p in tester.posts(dm) if p.get("root_id") == note["id"] and p.get("file_ids")])
    check("файл пришёл в ветку уведомления", bool(files))
    if files:
        check("подпись к файлу без ссылки из названия", "](http" not in files[0]["message"],
              files[0]["message"][:200])

        print("\n— «Повторить расшифровку» под файлами (два бота: основной и админ)")
        r = tester.click(files[0], "Повторить расшифровку")
        check("нажатие принято", r.status_code == 200, r.text[:200])
        acc = wait(lambda: [p for p in tester.posts(dm) if p["message"].startswith("🔁 Запустил")])
        check("ответ «Запустил повторную расшифровку» пришёл", bool(acc))
        check("ответ в той же ветке (корень — уведомление)", bool(acc) and acc[0]["root_id"] == note["id"],
              str(acc[0]["root_id"] if acc else None))
        done = wait(lambda: [p for p in tester.posts(dm) if "по твоему запросу" in p["message"]
                             and p.get("file_ids")], 120)
        check("файлы повторной расшифровки пришли в ту же ветку",
              bool(done) and done[0]["root_id"] == note["id"])

    print("\n— Окно «Поиск по названию»")
    tester.say(dm, "секретная фраза 777, покажи меню")
    menu = wait(lambda: [p for p in tester.posts(dm) if "Поиск по названию" in json.dumps(p.get("props"),
                                                                                      ensure_ascii=False)])
    check("меню пришло", bool(menu))
    if menu:
        tester.click(menu[-1], "Поиск по названию")
        try:
            dialog = tester.dialogs.get(timeout=15)
        except queue.Empty:
            dialog = None
        check("окно открылось у человека (событие сервера)", bool(dialog))
        if dialog:
            r = tester.submit(dialog, {"q": "ю" * 5000, "do": "all"}, dm)
            check("запрос длиннее 100 символов отклонён ботом", "errors" in (r.json() or {}), r.text[:200])
            r = tester.submit(dialog, {"q": "Бюджет", "do": "all"}, dm)
            check("обычный запрос принят", r.status_code == 200 and "error" not in (r.json() or {}),
                  r.text[:200])
            r = tester.submit(dialog, {"q": "Бюджет", "do": "all"}, dm)
            check("ту же форму второй раз не принимает", "error" in (r.json() or {}), r.text[:200])

    print("\n— Админ закреплён за учёткой, а не за ником")
    boss = Person("boss")
    adm, _ = boss.dm("archiveradmin")
    boss.say(adm, "archiever_admin")
    check("админ получил панель", wait(lambda: [p for p in boss.posts(adm)
                                                 if "Админ-панель архиватора" in json.dumps(p.get("props"),
                                                                                            ensure_ascii=False)]))
    r = boss.api("PUT", "/users/me/patch", json={"username": "boss.old"})
    check("админ сменил ник (Tag это разрешает)", r.status_code == 200, r.text[:200])
    stranger = Person("stranger")
    r = stranger.api("PUT", "/users/me/patch", json={"username": "boss"})
    check("другой человек занял освободившийся ник", r.status_code == 200, r.text[:200])
    sdm, _ = stranger.dm("archiveradmin")
    stranger.say(sdm, "archiever_admin")
    reply = wait(lambda: [p for p in stranger.posts(sdm) if p["user_id"] != stranger.user["id"]])
    check("занявший ник админом не стал", bool(reply) and "только администраторам" in text_of(reply[0]),
          text_of(reply[0])[:120] if reply else "нет ответа")
    n = len(boss.posts(adm))
    boss.say(adm, "archiever_admin")
    check("сам админ после смены ника панель получает",
          wait(lambda: [p for p in boss.posts(adm)[n:] if "Админ-панель архиватора" in
                        json.dumps(p.get("props"), ensure_ascii=False)]))
    r = tester.api("PUT", "/users/me/patch", json={"email": "someone.else@test.io",
                                                    "password": CFG["password"]})
    print(f"  ⓘ сменить себе почту обычный пользователь Tag {'МОЖЕТ' if r.status_code == 200 else 'не может'}"
          f" (HTTP {r.status_code}) — доступ к расшифровкам держится на почте из профиля")
    if r.status_code == 200:
        tester.api("PUT", "/users/me/patch", json={"email": "tester@test.io", "password": CFG["password"]})

    print("\n— Один экземпляр и проверка настроек")
    out = subprocess.run([sys.executable, "main.py", "--once"], cwd=APP, capture_output=True, text=True,
                         timeout=120, env=BASE_ENV)
    check("второй демон на той же базе не запускается (код 1)",
          out.returncode == 1 and "уже запущен" in out.stdout + out.stderr, f"код {out.returncode}")
    out = subprocess.run([sys.executable, "main.py", "--once"], cwd=APP, capture_output=True, text=True,
                         timeout=120, env={**BASE_ENV, "REAL_DELETE": "выкл"})
    check("REAL_DELETE=выкл — ошибка настроек, а не «включено» (код 1)",
          out.returncode == 1 and "REAL_DELETE" in out.stdout + out.stderr, f"код {out.returncode}")
    check("лишних удалений в Толке нет (видео удаляется только по сроку)", talk.deleted == [],
          str(talk.deleted))


def sql(query, params=(), write=False):
    c = (sqlite3.connect(DB, timeout=10) if write
         else sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10))
    c.row_factory = sqlite3.Row
    try:
        cur = c.execute(query, params)
        if write:
            c.commit()
            return cur.rowcount
        return [dict(r) for r in cur.fetchall()]
    finally:
        c.close()


def campaign(kind):
    rows = sql("SELECT * FROM campaigns WHERE kind=? ORDER BY id DESC LIMIT 1", (kind,))
    return rows[0] if rows else {}


def run_campaigns(talk, procs):
    """Массовые действия по кнопке: рассылка о старых записях (готова -> кнопка -> окно -> ход ->
    пауза -> перезапуск демона на паузе и посреди рассылки -> конец без дублей) и волна удаления."""
    print("\n— Кампании: рассылка о старых записях по кнопке суперадмина")
    boss, tester = Person("boss.old"), Person("tester")
    adm, _ = boss.dm("archiveradmin")
    tdm, _ = tester.dm("archiver")
    stop(procs["daemon"])
    now = datetime.now(timezone.utc).isoformat()
    sql("UPDATE meta SET value='0' WHERE key='old_records_all_notified'", write=True)
    for i in range(30):       # адресаты, которых нет в Tag: рассылка идёт дольше, есть «недоступен»
        sql("INSERT OR IGNORE INTO users (login, email, created_at, updated_at) VALUES (?,?,?,?)",
            (f"ghost{i}", f"ghost{i}@nowhere.io", now, now), write=True)
    seen = len(boss.posts(adm))
    procs["daemon"] = start("main.py")

    def old_dms():
        return [p for p in tester.posts(tdm) if (p.get("props") or {}).get("old_records_campaign")]

    ready = wait(lambda: [p for p in boss.posts(adm)[seen:] if "готова рассылка" in text_of(p)], 150)
    check("суперадмину пришло «готова рассылка» с кнопкой", bool(ready))
    if not ready:
        return
    # запись A — из бэклога: уведомление по ней дошло не до всех (тёзку не найти), она ждёт
    # повторов — значит, попадёт в волну удаления после рассылки
    check("в «готова» — итоги проверки получателей в настоящем Tag (тестер есть, остальных нет)",
          "есть **1**" in text_of(ready[0]) and "нет в Tag 31" in text_of(ready[0]),
          text_of(ready[0])[-300:])
    boss.say(adm, "archiever_admin")
    panel = wait(lambda: [p for p in boss.posts(adm) if "Админ-панель архиватора" in text_of(p)
                          or "Админ-панель архиватора" in json.dumps(p.get("props"), ensure_ascii=False)])
    if panel:
        boss.click(panel[-1], "Массовая рассылка")
    summary = wait(lambda: [p for p in boss.posts(adm) if "Массовая рассылка о старых записях" in text_of(p)])
    check("кнопка панели «📣 Массовая рассылка» — сводка: получатели, срок удаления, кнопка запуска",
          bool(summary) and "получат сообщение" in text_of(summary[-1])
          and "Видео удалятся через 1 ч" in text_of(summary[-1]),
          text_of(summary[-1])[:300] if summary else "нет сводки")
    a = row("liveA") or {}
    check("запись A сохранена и ещё не считается уведомлённой (ждёт повторов)",
          a.get("saved_to_db") and not a.get("messages_sent"))
    check("до кнопки о старых записях никому не написано", not old_dms())
    r = boss.click(ready[0], "Начать рассылку")
    try:
        dialog = boss.dialogs.get(timeout=15)
    except queue.Empty:
        dialog = None
    check("окно подтверждения открылось, в нём число получателей",
          bool(dialog) and "Получателей" in (dialog["dialog"].get("introduction_text") or ""),
          r.text[:200])
    if not dialog:
        return
    check("до подтверждения рассылка не идёт", campaign("old_records_mail").get("state") == "ready")
    r = boss.submit(dialog, {}, adm)
    check("подтверждение принято", r.status_code == 200 and "error" not in (r.json() or {}), r.text[:200])
    prog = wait(lambda: [p for p in boss.posts(adm) if "Рассылка о старых записях — " in text_of(p)])
    check("сообщение хода появилось", bool(prog))
    if not prog:
        return
    pid = prog[-1]["id"]

    def progress():
        return text_of(boss.api("GET", f"/posts/{pid}").json())

    first = progress()
    check("ход обновляется сам", bool(wait(lambda: progress() != first, 30)))
    wait(lambda: campaign("old_records_mail").get("cursor", 0) >= 5, 30)
    boss.click(boss.api("GET", f"/posts/{pid}").json(), "Пауза")
    check("«⏸ Пауза» принята", bool(wait(lambda: campaign("old_records_mail").get("state") == "paused", 10)))
    time.sleep(1)
    cur = campaign("old_records_mail")["cursor"]
    time.sleep(4)
    check("на паузе рассылка стоит", campaign("old_records_mail")["cursor"] == cur)
    stop(procs["daemon"])                                  # перезапуск на паузе
    procs["daemon"] = start("main.py")
    boss.click(boss.api("GET", f"/posts/{pid}").json(), "Продолжить")
    check("«▶ Продолжить» принято", bool(wait(lambda: campaign("old_records_mail").get("state") == "running", 10)))
    time.sleep(2)
    stop(procs["daemon"])                                  # перезапуск посреди рассылки
    check("остановка посреди рассылки штатная (код 0)", procs["daemon"].returncode == 0,
          f"код {procs['daemon'].returncode}")
    procs["daemon"] = start("main.py")
    check("рассылка дошла до конца после перезапусков",
          bool(wait(lambda: campaign("old_records_mail").get("state") == "done", 120)))
    camp = campaign("old_records_mail")
    check("недоступные адресаты посчитаны", camp.get("unreachable", 0) >= 30, str(camp.get("unreachable")))
    check("тестер получил ровно одно сообщение о старых записях", len(old_dms()) == 1, str(len(old_dms())))
    check("сообщение хода обновилось до «готово»", bool(wait(lambda: "— готово" in progress(), 30)))

    print("\n— Кампании: волна удаления по кнопке")
    wave = campaign("backlog_delete")
    check("волна удаления заведена, в ней запись A, видео ждёт кнопки",
          wave.get("total", 0) >= 1 and (row("liveA") or {}).get("wave") == wave.get("id")
          and "liveA" not in talk.deleted, str(wave))
    if not wave:
        return
    past = iso(1)                                          # «прошла неделя»
    sql("UPDATE campaigns SET ready_at=? WHERE id=?", (past, wave["id"]), write=True)
    sql("UPDATE recordings SET delete_scheduled_at=? WHERE wave=?", (past, wave["id"]), write=True)
    ready = wait(lambda: [p for p in boss.posts(adm) if "пора удалять старые видео" in text_of(p)], 60)
    check("суперадмину пришло «пора удалять» со списком записей",
          bool(ready) and "liveA" in text_of(ready[-1]))
    check("до кнопки видео волны не удалено", "liveA" not in talk.deleted)
    if not ready:
        return
    boss.click(ready[-1], "Начать удаление")
    try:
        dialog = boss.dialogs.get(timeout=15)
    except queue.Empty:
        dialog = None
    check("окно предупреждает, что удаление необратимо",
          bool(dialog) and "необратимо" in (dialog["dialog"].get("introduction_text") or ""))
    if not dialog:
        return
    boss.submit(dialog, {}, adm)
    check("видео волны удалено в Толке (без ожидания следующего прохода)",
          bool(wait(lambda: "liveA" in talk.deleted, 60)))
    check("кампания удаления окончена",
          bool(wait(lambda: campaign("backlog_delete").get("state") == "done", 40)))


if __name__ == "__main__":
    main()

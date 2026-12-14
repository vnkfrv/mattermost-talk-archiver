"""Поддельные Толк, шлюз ASR/LLM и Tag (Mattermost) для тестов архиватора. Импортировать ДО
модулей архиватора: здесь задаются переменные окружения (все известные ключи — явно, чтобы
рабочий .env, если он лежит рядом, не подмешался) и временные папки.

Каждый сервис — настоящий HTTP-сервер на 127.0.0.1 в отдельном потоке: архиватор ходит к нему
через requests так же, как к настоящему. Состояние и «поломки» задаются полями объектов.
"""

import io
import json
import os
import re
import sys
import tempfile
import threading
import time
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
TMP = tempfile.mkdtemp(prefix="archiver_test_")


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _go(self, method):
        parts = urlsplit(self.path)
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else b""
        try:
            status, payload, headers = self.server.app.handle(
                method, unquote(parts.path), parse_qs(parts.query), body, self.headers)
        except Exception as ex:          # ошибка в подделке — видно в тесте, а не тишина
            status, payload, headers = 500, {"error": repr(ex)}, {}
        data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self._go("GET")

    def do_POST(self):
        self._go("POST")

    def do_PUT(self):
        self._go("PUT")

    def do_DELETE(self):
        self._go("DELETE")


class _Server:
    def __init__(self, port=0):
        self.httpd = ThreadingHTTPServer(("127.0.0.1", port), _Handler)
        self.httpd.app = self
        self.port = self.httpd.server_address[1]
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.port}"


# =============================================================================
#  Толк
# =============================================================================

def audio_zip(speakers=("Иван",)):
    """Аудиоархив, как у Толка: info.json с каналами и файлы дорожек (содержимое не важно —
    распознаёт поддельный ASR)."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        channels = []
        for i, name in enumerate(speakers, 1):
            z.writestr(f"channels/{i}.webm", b"fake-audio")
            channels.append({"name": name, "files": [{"path": f"channels/{i}.webm", "startAt": 0}]})
        z.writestr("info.json", json.dumps({"channels": channels}))
    return buf.getvalue()


class FakeTalk(_Server):
    def __init__(self, port=0):
        super().__init__(port)
        self.reset()

    def reset(self):
        self.records = {}         # key -> meta (как элемент списка v2)
        self.hidden = set()       # ключи, которых пока нет в списке (запись ещё «готовится»)
        self.participants = {}    # key -> [{"userInfo": {...}}]
        self.users = {}           # login -> {"email", "disabled"}
        self.audio = {}           # key -> bytes архива (нет ключа — 404 «аудио нет»)
        self.deleted = []         # ключи, удалённые через API
        self.calls = []           # (метод, путь)
        self.on_detail = None     # хук: вызвать при GET деталей записи (ключ)
        self.on_participants = None
        self.delete_delay = 0.0   # удаление «думает» столько секунд
        self.deleting = 0         # удалений идёт сейчас…
        self.max_deleting = 0     # …и больше всего одновременно
        self.delete_times = []    # когда пришёл каждый запрос удаления (monotonic)
        self.delete_statuses = [] # очередь кодов ответа на удаление (пусто — 204); 200/204 удаляют
        self.delete_keeps = False # ответить «удалено» (204), но запись оставить
        self._lock = threading.Lock()

    def add(self, key, title="Встреча", created="2025-01-10T10:00:00Z", duration=1800,
            people=(("ivan", "Иван", "Петров", "ivan@corp.ru"),), can_remove=True):
        self.records[key] = {"key": key, "title": title, "createdDate": created,
                             "duration": duration, "canBeRemoved": can_remove}
        self.participants[key] = [{"userInfo": {"login": login, "firstname": first, "surname": last}}
                                  for login, first, last, _ in people]
        for login, _, _, email in people:
            self.users[login] = {"email": email, "disabled": False}
        self.audio[key] = audio_zip([f"{f} {l}" for _, f, l, _ in people])

    def handle(self, method, path, query, body, headers):
        self.calls.append((method, path))
        if headers.get("X-Auth-Token") != "talk-token":
            return 401, {"errorMessage": "unauthorized"}, {}
        if method == "GET" and path == "/api/Domain/recordings/v2":
            since = (query.get("startFrom") or [None])[0]
            items = [m for k, m in self.records.items() if k not in self.hidden]
            if since:
                from util import parse_dt
                items = [m for m in items if parse_dt(m["createdDate"]) >= parse_dt(since)]
            items.sort(key=lambda m: m["createdDate"])
            return 200, {"entities": items, "nextPageToken": None}, {}
        m = re.fullmatch(r"/api/Domain/recordings/([^/]+)(/participants)?", path)
        if m and method == "GET":
            key = m.group(1)
            if key not in self.records:
                return 404, {"errorMessage": "not found"}, {}
            if m.group(2):
                if self.on_participants:
                    self.on_participants(key)
                skip = int((query.get("skip") or ["0"])[0])
                top = int((query.get("top") or ["100"])[0])
                return 200, self.participants.get(key, [])[skip:skip + top], {}
            if self.on_detail:
                self.on_detail(key)
            return 200, self.records[key], {}
        m = re.fullmatch(r"/api/users/([^/]+)", path)
        if m and method == "GET":
            u = self.users.get(m.group(1))
            return (200, u, {}) if u else (404, {"errorMessage": "no user"}, {})
        m = re.fullmatch(r"/api/recordings/([^/]+)/audio", path)
        if m and method == "GET":
            data = self.audio.get(m.group(1))
            if data is None:
                return 404, {"errorMessage": "Recording has no audio record"}, {}
            return 200, data, {"Content-Type": "application/octet-stream"}
        if re.fullmatch(r"/api/Recordings/([^/]+)/file(/.*)?", path):
            return 404, {"errorMessage": "no video"}, {}
        m = re.fullmatch(r"/api/Recordings/([^/]+)", path)
        if m and method == "DELETE":
            key = m.group(1)
            self.delete_times.append(time.monotonic())
            if key not in self.records:
                return 404, {"errorMessage": "not found"}, {}
            code = self.delete_statuses.pop(0) if self.delete_statuses else 204
            if code not in (200, 204):
                return code, {"errorMessage": f"status {code}"}, {}
            if self.delete_keeps:
                return code, b"", {}
            with self._lock:
                self.deleting += 1
                self.max_deleting = max(self.max_deleting, self.deleting)
            try:
                time.sleep(self.delete_delay)
            finally:
                with self._lock:
                    self.deleting -= 1
            self.deleted.append(key)
            self.records.pop(key, None)
            return code, b"", {}
        return 404, {"errorMessage": f"no route {method} {path}"}, {}


# =============================================================================
#  Шлюз ASR / LLM
# =============================================================================

class FakeGateway(_Server):
    def __init__(self, port=0):
        super().__init__(port)
        self.reset()

    def reset(self):
        self.asr_statuses = []     # очередь кодов ответа ASR (пусто — 200)
        self.llm_statuses = []     # то же для LLM
        self.llm_requests = []     # тела запросов к чату
        self.asr_calls = 0
        self.llm_reply = None      # функция(system, user) -> текст ответа; None — эхо данных

    def handle(self, method, path, query, body, headers):
        if path.endswith("/audio/transcriptions"):
            self.asr_calls += 1
            if self.asr_statuses:
                code = self.asr_statuses.pop(0)
                if code != 200:
                    return code, {"error": "busy"}, {"Retry-After": "1"}
            return 200, {"text": "привет мир", "words": [
                {"word": "привет", "start": 0.0, "end": 0.5}, {"word": "мир", "start": 0.6, "end": 1.0}]}, {}
        if path.endswith("/chat/completions"):
            req = json.loads(body or b"{}")
            self.llm_requests.append(req)
            if self.llm_statuses:
                code = self.llm_statuses.pop(0)
                if code != 200:
                    return code, {"error": "busy"}, {"Retry-After": "1"}
            system = req["messages"][0]["content"]
            user = req["messages"][1]["content"]
            if self.llm_reply:
                text = self.llm_reply(system, user)
            else:          # «правка» — сам текст встречи без меток; «выжимка» — короткая строка
                inner = user.split("<<<ТЕКСТ ВСТРЕЧИ", 1)[-1].rsplit("ТЕКСТ ВСТРЕЧИ>>>", 1)[0].strip()
                text = ("Резюме встречи: обсудили всё." if "выжимк" in system.lower() else inner)
            return 200, {"choices": [{"message": {"content": text}, "finish_reason": "stop"}]}, {}
        return 404, {"error": "no route"}, {}


# =============================================================================
#  Tag (Mattermost)
# =============================================================================

BOT_ID = "botid000000000000000000001"
ADMIN_BOT_ID = "botid000000000000000000002"
TOKENS = {"bot-token": BOT_ID, "admin-bot-token": ADMIN_BOT_ID}


def dm_id(a, b):
    return "dm__" + "__".join(sorted((a, b)))


class FakeMM(_Server):
    def __init__(self):
        super().__init__()
        self.reset()

    def reset(self):
        self.users = {BOT_ID: {"id": BOT_ID, "username": "archiver", "email": "", "is_bot": True,
                               "delete_at": 0},
                      ADMIN_BOT_ID: {"id": ADMIN_BOT_ID, "username": "archiver-admin", "email": "",
                                     "is_bot": True, "delete_at": 0}}
        self.posts = {}            # id -> пост
        self.order = []            # id постов по порядку создания
        self.dialogs = []          # открытые окна
        self.files = {}
        self.users_fail = 0        # сколько следующих запросов профиля ответить 500
        self.lose_next_post = 0    # следующий пост создать, но ответить 504 (потерянный ответ)
        self.fail_post_status = None   # ответить этим кодом на создание поста (поста нет)
        self.on_post = None        # хук: вызвать до создания поста (тело запроса)
        self.post_statuses = []    # очередь кодов ответа на создание поста (429 — с Retry-After: 1)
        self.calls = []
        self._n = 0
        self._lock = threading.Lock()

    def add_user(self, uid, username, email, first="", deleted=False):
        self.users[uid] = {"id": uid, "username": username, "email": email, "first_name": first,
                           "last_name": "", "delete_at": 1 if deleted else 0, "is_bot": False}

    def posts_in(self, channel_id):
        return [self.posts[i] for i in self.order if self.posts[i]["channel_id"] == channel_id]

    def _member(self, bot, channel_id):
        return not channel_id.startswith("dm__") or bot in channel_id.split("__")[1:]

    def handle(self, method, path, query, body, headers):
        self.calls.append((method, path))
        bot = TOKENS.get((headers.get("Authorization") or "").replace("Bearer ", ""))
        if not bot:
            return 401, {"id": "api.context.session_expired.app_error"}, {}
        if not path.startswith("/api/v4/"):
            return 404, {}, {}
        p = path[len("/api/v4"):]
        payload = json.loads(body) if body and headers.get("Content-Type", "").startswith(
            "application/json") else None
        if p == "/users/me":
            return 200, self.users[bot], {}
        if p == "/users/usernames" and method == "POST":
            names = {str(n).lower() for n in payload or []}
            self.usernames_calls = getattr(self, "usernames_calls", 0) + 1
            return 200, [dict(u) for u in self.users.values() if u.get("username") in names], {}
        m = re.fullmatch(r"/users/(username|email)/(.+)", p)
        if m and method == "GET":
            field = m.group(1)
            for u in self.users.values():
                if str(u.get(field, "")).lower() == m.group(2).lower():
                    return 200, dict(u), {}
            return 404, {"id": "store.sql_user.missing"}, {}
        m = re.fullmatch(r"/users/([a-z0-9]+)", p)
        if m and method == "GET":
            if self.users_fail:
                self.users_fail -= 1
                return 500, {"id": "app.internal"}, {}
            u = self.users.get(m.group(1))
            return (200, dict(u), {}) if u else (404, {}, {})
        if p == "/channels/direct" and method == "POST":
            return 201, {"id": dm_id(*payload)}, {}
        if p == "/posts" and method == "POST":
            return self._create_post(bot, payload)
        m = re.fullmatch(r"/posts/([a-z0-9]+)", p)
        if m and method == "GET":
            post = self.posts.get(m.group(1))
            if not post:
                return 404, {}, {}
            if not self._member(bot, post["channel_id"]):
                return 403, {"id": "api.context.permissions.app_error"}, {}
            return 200, post, {}
        m = re.fullmatch(r"/posts/([a-z0-9]+)/patch", p)
        if m and method == "PUT":
            post = self.posts.get(m.group(1))
            if not post:
                return 404, {}, {}
            post.update({k: v for k, v in payload.items() if k in ("message", "props")})
            return 200, post, {}
        m = re.fullmatch(r"/channels/([^/]+)/posts", p)
        if m and method == "GET":
            since = int((query.get("since") or ["0"])[0])
            found = {i: self.posts[i] for i in self.order
                     if self.posts[i]["channel_id"] == m.group(1) and self.posts[i]["create_at"] >= since}
            return 200, {"order": list(found), "posts": found}, {}
        if p == "/files" and method == "POST":
            with self._lock:
                self._n += 1
                fid = f"file{self._n}"
            name = re.search(rb'filename="([^"]+)"', body)
            self.files[fid] = name.group(1).decode() if name else "?"
            return 201, {"file_infos": [{"id": fid}]}, {}
        if p == "/actions/dialogs/open" and method == "POST":
            self.dialogs.append(payload)
            return 200, {}, {}
        return 404, {"id": f"no route {method} {p}"}, {}

    def _create_post(self, bot, payload):
        if self.on_post:
            self.on_post(payload)
        if self.post_statuses:
            code = self.post_statuses.pop(0)
            if code not in (200, 201):
                return code, {"id": "fail"}, ({"Retry-After": "1"} if code == 429 else {})
        if self.fail_post_status:
            return self.fail_post_status, {"id": "fail"}, {}
        channel = payload.get("channel_id") or ""
        if not self._member(bot, channel):
            return 403, {"id": "api.context.permissions.app_error"}, {}
        root = payload.get("root_id") or ""
        if root:
            parent = self.posts.get(root)
            if not parent or parent["channel_id"] != channel or parent.get("root_id"):
                return 400, {"id": "api.post.create_post.root_id.app_error"}, {}
        with self._lock:
            self._n += 1
            pid = f"post{self._n:06d}"
        post = {"id": pid, "channel_id": channel, "user_id": bot, "root_id": root,
                "message": payload.get("message", ""), "props": payload.get("props") or {},
                "file_ids": payload.get("file_ids") or [], "create_at": int(time.time() * 1000),
                "delete_at": 0}
        self.posts[pid] = post
        self.order.append(pid)
        if self.lose_next_post:
            self.lose_next_post -= 1
            return 504, {"id": "gateway timeout"}, {}
        return 201, post, {}


# =============================================================================
#  Окружение архиватора
# =============================================================================

TALK = FakeTalk()
GATEWAY = FakeGateway()
MM = FakeMM()
SECRET = "test-button-secret-0123456789"

ENV = {
    "TALK_BASE_URL": TALK.url, "TALK_API_TOKEN": "talk-token", "TALK_VERIFY_SSL": "0",
    "MAGNITGPT_API_KEY": "asr-key", "MAGNITGPT_BASE_URL": GATEWAY.url + "/v1",
    "MAGNITGPT_MODEL": "asr", "MAGNITGPT_VERIFY_SSL": "0",
    "MAGNITGPT_LLM_API_KEY": "llm-key", "MAGNITGPT_LLM_MODEL": "llm",
    "MAGNITGPT_LLM_BASE_URL": GATEWAY.url + "/v1", "ASR_LLM_RPM": "100000",
    "TIME_START_ASR": "00:00", "TIME_END_ASR": "00:00", "TIME_START_LLM": "00:00",
    "TIME_END_LLM": "00:00", "RECORD_WORKERS": "2", "DISK_MAX_USED_PCT": "0", "RAM_ALERT_PCT": "0",
    "DB_PATH": os.path.join(TMP, "data", "recordings.db"), "DELETE_VIDEO_AGE_DAYS": "365",
    "MIN_DURATION": "60", "REAL_DELETE": "1", "DELETE_AFTER_NOTIFICATION": "3600",
    "SEND_TO_TAG": "1", "SEND_TO_MAIL": "0",
    "URL": "127.0.0.1", "SCHEME": "http", "PORT": str(MM.port), "MM_VERIFY_SSL": "0",
    "BOT_TOKEN": "bot-token", "ADMIN_BOT_TOKEN": "admin-bot-token",
    "BOT_PUBLIC_URL": "http://127.0.0.1:1", "BUTTON_PORT": "18999", "BUTTON_SECRET": SECRET,
    "ADMIN_USERNAME": "boss", "ADMIN_CHANGE_DELAY_HOURS": "24", "LOG_TRACEBACKS": "0",
}


def setup_env():
    import talk_api
    for key in talk_api._KNOWN_KEYS:      # ничего из рабочего .env: все ключи — явно
        os.environ[key] = ""
    os.environ.update(ENV)


setup_env()


class env:
    """with env(KEY="value"): — временно поменять переменные окружения."""

    def __init__(self, **kw):
        self.kw, self.old = kw, {}

    def __enter__(self):
        for k, v in self.kw.items():
            self.old[k] = os.environ.get(k)
            os.environ[k] = v
        return self

    def __exit__(self, *a):
        for k, v in self.old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


class FakeASR:
    """ASR без ffmpeg и шлюза: каждой дорожке — «привет мир»."""

    def transcribe_file(self, path, language="ru", offset=0.0):
        return [(offset + 0.0, offset + 0.5, "привет"), (offset + 0.6, offset + 1.0, "мир")]


def wait_for(cond, timeout=10.0, step=0.05):
    """Ждать, пока cond() не станет истинным (фоновые потоки бота)."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(step)
    return bool(cond())

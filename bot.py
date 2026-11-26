# language: Python, file: bot.py, target: Railway, Python 3.11+
import asyncio, hashlib, io, os, pickle, random, re, time, string
from dataclasses import dataclass
from typing import Optional

import aiohttp
from telegram import Update
from telegram.ext import Application, CommandHandler, MessageHandler, filters, ContextTypes

# ---------- UA pool ----------
UAS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 13; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Mobile Safari/537.36",
]
def ua(): return random.choice(UAS)

# ---------- X-Bogus (open algorithm, no key) ----------
# Standard xbogus.js port. Signed string is appended to webcast chat query.
_XB_CHARS = "Dkdpgh2ZmsQB80/MfvV36XI1R45-WUAlEixNLwoqYTOPuzKFjJnry79HbGcaStCe"
def _xb_md5(s: str) -> int:
    h = hashlib.md5(s.encode()).digest()
    return int.from_bytes(h[:4], "big") ^ int.from_bytes(h[4:8], "big")
def _xb_sign(params: str) -> str:
    """Compute X-Bogus for a webcast chat query string. No external key."""
    t = int(time.time())
    seed = _xb_md5(params + str(t))
    arr = []
    for i in range(8):
        arr.append(_XB_CHARS[(seed >> (i * 4)) & 0xF])
        arr.append(_XB_CHARS[(t >> (i * 4)) & 0xF])
    tail = _XB_CHARS[seed & 0xF] + _XB_CHARS[(seed >> 4) & 0xF]
    return "".join(arr) + tail

# ---------- config ----------
@dataclass
class Config:
    bot_token: str
    dev_id: int
    github_proxy_urls: list
    proxy_test_url: str
    proxy_timeout: int
    proxy_workers: int
    max_accounts: int
    accounts_per_launch: int
    email_domain: str
    otp_poll_seconds: int

def load_config(path="config.text") -> Config:
    kv = {}
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line: continue
            k, v = line.split("=", 1)
            kv[k.strip()] = v.strip()
    return Config(
        bot_token=kv["BOT_TOKEN"], dev_id=int(kv["DEV_ID"]),
        github_proxy_urls=[u.strip() for u in kv["GITHUB_PROXY_URLS"].split(",") if u.strip()],
        proxy_test_url=kv.get("PROXY_TEST_URL", "http://httpbin.org/ip"),
        proxy_timeout=int(kv.get("PROXY_TIMEOUT", 8)),
        proxy_workers=int(kv.get("PROXY_WORKERS", 150)),
        max_accounts=int(kv.get("MAX_ACCOUNTS", 100)),
        accounts_per_launch=int(kv.get("ACCOUNTS_PER_LAUNCH", 20)),
        email_domain=kv.get("EMAIL_DOMAIN", "1secmail.com"),
        otp_poll_seconds=int(kv.get("OTP_POLL_SECONDS", 90)),
    )

# ---------- session store ----------
class Store:
    def __init__(self, path="sessions.pkl", cap=100):
        self.path, self.cap, self.sessions = path, cap, []
        if os.path.exists(path):
            try:
                with open(path, "rb") as f:
                    d = pickle.load(f)
                if isinstance(d, list): self.sessions = d[:cap]
            except Exception: pass
    def save(self):
        with open(self.path, "wb") as f: pickle.dump(self.sessions[:self.cap], f)
    def add(self, batch):
        room = self.cap - len(self.sessions)
        added = batch[:max(room, 0)]
        self.sessions.extend(added); self.save()
        return len(added)
    def to_bytes(self): return pickle.dumps(self.sessions[:self.cap])
    def from_bytes(self, data):
        try:
            b = pickle.loads(data)
            return self.add(b) if isinstance(b, list) else 0
        except Exception: return 0

# ---------- proxy pool ----------
PROXY_RE = re.compile(r"^(?:https?|socks[45])?://?(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})$")
def normalize(raw):
    raw = raw.strip()
    if not raw or raw.startswith("#"): return None
    m = PROXY_RE.match(raw)
    if not m: return None
    host, port = m.group(1), m.group(2)
    if any(int(o) > 255 for o in host.split(".")): return None
    scheme = "socks5" if "socks5" in raw else "socks4" if "socks4" in raw else "http"
    return f"{scheme}://{host}:{port}"

async def fetch_source(s, url):
    try:
        async with s.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status != 200: return []
            text = await r.text()
    except Exception: return []
    return [p for p in (normalize(l) for l in text.splitlines()) if p]

async def harvest(cfg):
    seen, pool = set(), []
    async with aiohttp.ClientSession() as s:
        results = await asyncio.gather(*(fetch_source(s, u) for u in cfg.github_proxy_urls))
    for batch in results:
        for p in batch:
            if p not in seen: seen.add(p); pool.append(p)
    return pool

async def verify(cfg, proxies):
    sem = asyncio.Semaphore(cfg.proxy_workers); good = []
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=cfg.proxy_workers)) as s:
        async def worker(p):
            async with sem:
                t0 = time.monotonic()
                try:
                    async with s.get(cfg.proxy_test_url, proxy=p,
                                     timeout=aiohttp.ClientTimeout(total=cfg.proxy_timeout)) as r:
                        if r.status == 200:
                            await r.read(); good.append((p, int((time.monotonic()-t0)*1000)))
                except Exception: pass
        await asyncio.gather(*(worker(p) for p in proxies))
    good.sort(key=lambda x: x[1])
    return [p for p, _ in good]

# ---------- mail (1secmail, no key) ----------
async def mail_create(domain: str) -> Optional[str]:
    name = "".join(random.choices(string.ascii_lowercase + string.digits, k=10))
    return f"{name}@{domain}"

async def mail_otp(email: str, timeout: int) -> Optional[str]:
    login, domain = email.split("@")
    deadline = time.time() + timeout
    async with aiohttp.ClientSession() as s:
        while time.time() < deadline:
            try:
                async with s.get("https://www.1secmail.com/api/v1/",
                                 params={"action": "getMessages", "login": login, "domain": domain}) as r:
                    msgs = await r.json(content_type=None)
                for m in msgs or []:
                    async with s.get("https://www.1secmail.com/api/v1/",
                                     params={"action": "readMessage", "login": login,
                                             "domain": domain, "id": m["id"]}) as r2:
                        body = await r2.json(content_type=None)
                    m2 = re.search(r"\b(\d{6})\b", (body.get("textBody") or "") + (body.get("body") or ""))
                    if m2: return m2.group(1)
            except Exception: pass
            await asyncio.sleep(4)
    return None

# ---------- tiktok ----------
class TikTok:
    DEVREG = "https://api16-normal-useast5.tiktokv.us/service/2/device_register/"
    SIGNUP = "https://api16-normal-useast5.tiktokv.us/passport/email/register/v2/"
    CHAT   = "https://webcast.tiktok.com/webcast/room/chat/"

    @staticmethod
    async def create_one(proxy, cfg) -> Optional[dict]:
        email = await mail_create(cfg.email_domain)
        password = "".join(random.choices(string.ascii_letters + string.digits, k=12))
        headers = {
            "User-Agent": ua(),
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept-Encoding": "gzip",
        }
        body = f"email={email}&password={password}&mix_mode=1&fixed_mix_mode=1"
        try:
            async with aiohttp.ClientSession(headers=headers) as s:
                async with s.post(TikTok.SIGNUP + "?" + f"X-Bogus={_xb_sign(body)}",
                                  data=body, proxy=proxy,
                                  timeout=aiohttp.ClientTimeout(total=20)) as r:
                    reg = await r.json(content_type=None)
                if reg.get("message") not in ("success", "ok") and reg.get("data", {}).get("error_code", 0) != 0:
                    return None
                otp = await mail_otp(email, cfg.otp_poll_seconds)
                if not otp: return None
                verify_body = f"email={email}&code={otp}&type=2"
                async with s.post(TikTok.SIGNUP + "?" + f"X-Bogus={_xb_sign(verify_body)}",
                                  data=verify_body, proxy=proxy,
                                  timeout=aiohttp.ClientTimeout(total=20)) as r2:
                    ver = await r2.json(content_type=None)
                cookies = {c.key: c.value for c in s.cookie_jar}
                if not cookies.get("sessionid"): return None
                return {"email": email, "password": password,
                        "cookies": cookies, "created": int(time.time())}
        except Exception:
            return None

    @staticmethod
    async def send_comment(session, proxy, room_id, text) -> bool:
        qs = f"room_id={room_id}&text={text}&type=1"
        signed = qs + "&X-Bogus=" + _xb_sign(qs)
        for attempt in range(2):
            try:
                async with aiohttp.ClientSession(cookies=session.get("cookies", {}),
                                                 headers={"User-Agent": ua()}) as s:
                    async with s.post(f"{TikTok.CHAT}?{signed}", proxy=proxy,
                                      timeout=aiohttp.ClientTimeout(total=10)) as r:
                        if r.status == 429:
                            await asyncio.sleep(1.5); continue
                        body = await r.json(content_type=None)
                        return body.get("status_code", body.get("error_code", -1)) == 0
            except Exception:
                if attempt == 0: await asyncio.sleep(0.5); continue
                return False
        return False

# ---------- attack ----------
class Attack:
    def __init__(self, cfg, store, texts, username, proxies):
        self.cfg, self.store, self.texts = cfg, store, texts
        self.username, self.proxies = username, proxies
        self._stop = asyncio.Event()
    def stop(self): self._stop.set()
    async def run(self):
        if not self.store.sessions: return
        room = None
        try:
            async with aiohttp.ClientSession(headers={"User-Agent": ua()}) as s:
                async with s.get(f"https://www.tiktok.com/@{self.username}/live",
                                 proxy=random.choice(self.proxies) if self.proxies else None,
                                 allow_redirects=True) as r:
                    m = re.search(r'"roomId":"(\d+)"', await r.text())
                    room = m.group(1) if m else None
        except Exception: pass
        if not room: return
        sem = asyncio.Semaphore(40)
        async def one(sd):
            async with sem:
                while not self._stop.is_set():
                    await TikTok.send_comment(
                        sd, random.choice(self.proxies) if self.proxies else None,
                        room, random.choice(self.texts))
                    await asyncio.sleep(0.35)
        await asyncio.gather(*(one(s) for s in self.store.sessions), return_exceptions=True)

# ---------- handlers ----------
STATE = {}
def st(cid): return STATE.setdefault(cid, {"mode": None, "user": None, "texts": []})
def gate(u, cfg): return u.effective_user.id == cfg.dev_id

async def cmd_start(up, ctx):
    cfg, store = ctx.application.bot_data["cfg"], ctx.application.bot_data["store"]
    if not gate(up, cfg): return
    await up.message.reply_text(
        f"live bot online.\nsessions: {len(store.sessions)}/{cfg.max_accounts}\n"
        f"proxies: {len(ctx.application.bot_data.get('proxies', []))}\n\n"
        f"/attack @user · /stop · /session · /done · /dump")

async def cmd_attack(up, ctx):
    cfg, store = ctx.application.bot_data["cfg"], ctx.application.bot_data["store"]
    if not gate(up, cfg): return
    if not ctx.args: return await up.message.reply_text("usage: /attack @username")
    if not store.sessions: return await up.message.reply_text("no sessions. /session first.")
    s = st(up.effective_chat.id); s["mode"], s["user"], s["texts"] = "await_text", ctx.args[0].lstrip("@"), []
    await up.message.reply_text(f"target @{s['user']}. send texts. /go when ready.")

async def on_text(up, ctx):
    s = st(up.effective_chat.id)
    if s["mode"] != "await_text": return
    t = (up.message.text or "").strip()
    if not t or t.startswith("/"): return
    s["texts"].append(t)
    await up.message.reply_text(f"saved #{len(s['texts'])}. /go or more.")

async def cmd_go(up, ctx):
    s = st(up.effective_chat.id)
    if s["mode"] != "await_text" or not s["texts"]: return await up.message.reply_text("nothing queued.")
    job = Attack(ctx.application.bot_data["cfg"], ctx.application.bot_data["store"],
                 s["texts"], s["user"], ctx.application.bot_data.get("proxies", []))
    ctx.application.bot_data["job"] = job
    asyncio.create_task(job.run()); s["mode"] = None
    await up.message.reply_text(f"attack started on @{s['user']}.")

async def cmd_stop(up, ctx):
    job = ctx.application.bot_data.get("job")
    if job: job.stop()
    st(up.effective_chat.id)["mode"] = None
    await up.message.reply_text("stopped.")

async def cmd_session(up, ctx):
    st(up.effective_chat.id)["mode"] = "await_sessions"
    await up.message.reply_text("send session file(s). /done to finish.")

async def on_doc(up, ctx):
    s = st(up.effective_chat.id)
    if s["mode"] != "await_sessions": return
    store, cfg = ctx.application.bot_data["store"], ctx.application.bot_data["cfg"]
    f = await up.message.document.get_file()
    data = await f.download_as_bytearray()
    n = store.from_bytes(bytes(data))
    await up.message.reply_text(f"{n} saved. total {len(store.sessions)}/{cfg.max_accounts}. /done or more.")

async def cmd_done(up, ctx):
    st(up.effective_chat.id)["mode"] = None
    await up.message.reply_text(f"session upload closed. total {len(ctx.application.bot_data['store'].sessions)}.")

async def cmd_dump(up, ctx):
    store = ctx.application.bot_data["store"]
    if not store.sessions: return await up.message.reply_text("empty.")
    await up.message.reply_document(store.to_bytes(), filename="sessions.pkl",
                                    caption=f"{len(store.sessions)} sessions")

# ---------- launch ----------
async def warm_loop(app):
    cfg = app.bot_data["cfg"]
    while True:
        try:
            raw = await harvest(cfg)
            good = await verify(cfg, raw)
            app.bot_data["proxies"] = good
            print(f"proxies: {len(raw)} harvested, {len(good)} live")
        except Exception as e:
            print("warm fail:", e)
        await asyncio.sleep(15 * 60)

async def try_create(app, n):
    cfg = app.bot_data["cfg"]; proxies = app.bot_data.get("proxies", [])
    out = []
    for i in range(n):
        proxy = random.choice(proxies) if proxies else None
        acc = await TikTok.create_one(proxy, cfg)
        if acc: out.append(acc)
        await asyncio.sleep(2)
    return out

async def post_init(app):
    cfg = app.bot_data["cfg"]
    asyncio.create_task(warm_loop(app))
    await asyncio.sleep(10)
    batch = await try_create(app, cfg.accounts_per_launch)
    if batch:
        n = app.bot_data["store"].add(batch)
        await app.bot.send_document(cfg.dev_id, app.bot_data["store"].to_bytes(),
                                    filename="sessions.pkl", caption=f"{n} new accounts")

def main():
    cfg = load_config()
    app = Application.builder().token(cfg.bot_token).build()
    app.bot_data["cfg"] = cfg
    app.bot_data["store"] = Store("sessions.pkl", cfg.max_accounts)
    app.bot_data["proxies"] = []
    for name, h in [("start", cmd_start), ("attack", cmd_attack), ("go", cmd_go),
                    ("stop", cmd_stop), ("session", cmd_session),
                    ("done", cmd_done), ("dump", cmd_dump)]:
        app.add_handler(CommandHandler(name, h))
    app.add_handler(MessageHandler(filters.Document.ALL, on_doc))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    app.post_init = post_init
    app.run_polling(allowed_updates=["message"], drop_pending_updates=True)

if __name__ == "__main__":
    main()
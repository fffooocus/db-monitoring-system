"""Сервер авторизації (Python 3 + FastAPI + SQLite).

* Зберігає користувачів у SQLite (паролі — PBKDF2-SHA256 із сіллю).
* Видає JWT-токени (у cookie для браузера або в JSON для API-клієнтів).
* Ендпоінт /verify використовує nginx (auth_request) для перевірки кожного
  запиту до Grafana і Prometheus. Ім'я та роль користувача передаються далі
  в заголовках, Grafana приймає їх через режим auth.proxy.
* Блокує вхід після кількох невдалих спроб, веде журнал входів.
"""
import hashlib
import hmac
import html
import logging
import os
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone

import jwt
from fastapi import Depends, FastAPI, Form, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel

from obs import log_fields, setup_logging, setup_tracing

tracer = setup_tracing()
setup_logging()
log = logging.getLogger("auth")

DB_PATH = os.getenv("AUTH_DB_PATH", "/data/auth.db")
JWT_SECRET = os.environ["JWT_SECRET"]
JWT_TTL_MINUTES = int(os.getenv("JWT_TTL_MINUTES", "60"))
COOKIE_NAME = "access_token"
MAX_FAILED_LOGINS = int(os.getenv("MAX_FAILED_LOGINS", "5"))
LOCKOUT_MINUTES = int(os.getenv("LOCKOUT_MINUTES", "5"))
PBKDF2_ITERATIONS = 200_000
ADMIN_ONLY_PREFIXES = ("/prometheus",)
GRAFANA_ROLES = {"admin": "Admin", "viewer": "Viewer"}

LOGINS = Counter("auth_login_attempts_total", "Спроби входу", ["result"])
VERIFY = Counter("auth_verify_requests_total", "Перевірки токена (nginx auth_request)", ["result"])
VERIFY_LATENCY = Histogram("auth_verify_duration_seconds", "Тривалість перевірки токена",
                           buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1))
USERS = Gauge("auth_users", "Кількість користувачів", ["role", "active"])

app = FastAPI(title="Auth server", docs_url="/docs", root_path=os.getenv("ROOT_PATH", ""))
FastAPIInstrumentor.instrument_app(app, excluded_urls="metrics,health")


# ------------------------------------------------------------------ БД
def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt = salt or os.urandom(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        _, iterations, salt, expected = stored.split("$")
    except ValueError:
        return False
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), int(iterations))
    return hmac.compare_digest(digest.hex(), expected)


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with closing(db()) as conn, conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                username      TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                role          TEXT NOT NULL CHECK (role IN ('admin', 'viewer')),
                is_active     INTEGER NOT NULL DEFAULT 1,
                created_at    TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS login_events (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                username   TEXT NOT NULL,
                success    INTEGER NOT NULL,
                ip         TEXT,
                user_agent TEXT,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE INDEX IF NOT EXISTS idx_login_events_user ON login_events (username, created_at);
            """
        )
        seed = [
            (os.getenv("ADMIN_USERNAME", "admin"), os.getenv("ADMIN_PASSWORD"), "admin"),
            (os.getenv("VIEWER_USERNAME", "viewer"), os.getenv("VIEWER_PASSWORD"), "viewer"),
        ]
        for username, password, role in seed:
            if password and not conn.execute("SELECT 1 FROM users WHERE username = ?", (username,)).fetchone():
                conn.execute("INSERT INTO users (username, password_hash, role) VALUES (?, ?, ?)",
                             (username, hash_password(password), role))
                log.info("Створено початкового користувача", extra=log_fields(username=username, role=role))
    refresh_user_gauge()


def refresh_user_gauge() -> None:
    USERS.clear()
    with closing(db()) as conn:
        for row in conn.execute("SELECT role, is_active, count(*) AS c FROM users GROUP BY role, is_active"):
            USERS.labels(row["role"], "yes" if row["is_active"] else "no").set(row["c"])


def is_locked(conn: sqlite3.Connection, username: str) -> bool:
    since = (datetime.now(timezone.utc) - timedelta(minutes=LOCKOUT_MINUTES)).strftime("%Y-%m-%d %H:%M:%S")
    failed = conn.execute(
        "SELECT count(*) FROM login_events WHERE username = ? AND success = 0 AND created_at > ? "
        "AND created_at > coalesce((SELECT max(created_at) FROM login_events "
        "WHERE username = ? AND success = 1), '')",
        (username, since, username),
    ).fetchone()[0]
    return failed >= MAX_FAILED_LOGINS


def authenticate(username: str, password: str, request: Request) -> sqlite3.Row:
    """Повертає користувача або кидає HTTPException. Записує спробу в журнал."""
    with tracer.start_as_current_span("authenticate") as span, closing(db()) as conn, conn:
        span.set_attribute("enduser.id", username)
        ip = request.headers.get("x-real-ip") or (request.client.host if request.client else None)
        if is_locked(conn, username):
            LOGINS.labels("locked").inc()
            log.warning("Вхід заблоковано: забагато невдалих спроб", extra=log_fields(username=username, ip=ip))
            raise HTTPException(429, f"Забагато невдалих спроб. Спробуйте через {LOCKOUT_MINUTES} хв.")
        user = conn.execute("SELECT * FROM users WHERE username = ?", (username,)).fetchone()
        ok = bool(user and user["is_active"] and verify_password(password, user["password_hash"]))
        conn.execute("INSERT INTO login_events (username, success, ip, user_agent) VALUES (?, ?, ?, ?)",
                     (username, int(ok), ip, request.headers.get("user-agent", "")[:200]))
        conn.commit()  # фіксуємо до raise, інакше контекст-менеджер зробить rollback
        if not ok:
            LOGINS.labels("failure").inc()
            log.warning("Невдала спроба входу", extra=log_fields(username=username, ip=ip))
            raise HTTPException(401, "Невірний логін або пароль")
        LOGINS.labels("success").inc()
        log.info("Успішний вхід", extra=log_fields(username=username, role=user["role"], ip=ip))
        return user


def issue_token(user: sqlite3.Row) -> str:
    now = datetime.now(timezone.utc)
    payload = {"sub": user["username"], "role": user["role"], "iat": now,
               "exp": now + timedelta(minutes=JWT_TTL_MINUTES)}
    return jwt.encode(payload, JWT_SECRET, algorithm="HS256")


def decode_token(request: Request) -> dict | None:
    token = request.cookies.get(COOKIE_NAME)
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        token = auth[7:]
    if not token:
        return None
    try:
        claims = jwt.decode(token, JWT_SECRET, algorithms=["HS256"])
    except jwt.PyJWTError:
        return None
    # Перевіряємо, що користувача не деактивовано після видачі токена.
    with closing(db()) as conn:
        row = conn.execute("SELECT is_active FROM users WHERE username = ?", (claims["sub"],)).fetchone()
    return claims if row and row["is_active"] else None


def current_user(request: Request) -> dict:
    claims = decode_token(request)
    if not claims:
        raise HTTPException(401, "Потрібна авторизація")
    return claims


def require_admin(user: dict = Depends(current_user)) -> dict:
    if user["role"] != "admin":
        raise HTTPException(403, "Лише для адміністраторів")
    return user


def safe_next(url: str | None) -> str:
    return url if url and url.startswith("/") and not url.startswith("//") else "/"


# ------------------------------------------------------------------ HTML
STYLE = """
<style>
 body{font-family:system-ui,Segoe UI,sans-serif;background:#f4f5f7;color:#1f2328;margin:0}
 .wrap{max-width:900px;margin:40px auto;padding:0 16px}
 .card{background:#fff;border:1px solid #d0d7de;border-radius:8px;padding:24px;margin-bottom:16px}
 h1{font-size:22px;margin:0 0 16px} h2{font-size:17px;margin:0 0 12px}
 input,select,button{font:inherit;padding:8px 10px;border:1px solid #d0d7de;border-radius:6px}
 input{width:100%;box-sizing:border-box;margin-bottom:12px}
 button{background:#1f6feb;color:#fff;border-color:#1f6feb;cursor:pointer}
 .err{background:#ffebe9;border:1px solid #ff818266;padding:10px;border-radius:6px;margin-bottom:12px}
 table{border-collapse:collapse;width:100%;font-size:14px} td,th{border-bottom:1px solid #eee;padding:6px;text-align:left}
 .links a{display:inline-block;margin:0 12px 8px 0;padding:10px 14px;background:#1f6feb;color:#fff;border-radius:6px;text-decoration:none}
 .muted{color:#656d76;font-size:14px} .row{display:flex;gap:8px} .row input{margin:0}
</style>
"""


def page(title: str, body: str) -> HTMLResponse:
    return HTMLResponse(f"<!doctype html><html lang='uk'><head><meta charset='utf-8'>"
                        f"<title>{html.escape(title)}</title>{STYLE}</head><body><div class='wrap'>{body}</div></body></html>")


def login_page(next_url: str = "/", error: str | None = None, status: int = 200) -> HTMLResponse:
    err = f"<div class='err'>{html.escape(error)}</div>" if error else ""
    resp = page("Вхід", f"""
      <div class='card' style='max-width:360px;margin:80px auto'>
        <h1>Моніторинг БД — вхід</h1>{err}
        <form method='post' action='/auth/login'>
          <input type='hidden' name='next' value='{html.escape(safe_next(next_url))}'>
          <label>Логін</label><input name='username' autocomplete='username' required autofocus>
          <label>Пароль</label><input name='password' type='password' autocomplete='current-password' required>
          <button type='submit' style='width:100%'>Увійти</button>
        </form>
      </div>""")
    resp.status_code = status
    return resp


# ------------------------------------------------------------------ маршрути
@app.on_event("startup")
def on_startup() -> None:
    init_db()
    log.info("Сервер авторизації запущено")


@app.get("/health", response_class=PlainTextResponse)
def health() -> str:
    return "ok"


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/login", response_class=HTMLResponse)
def login_form(next: str = "/"):  # noqa: A002
    return login_page(next)


@app.post("/login")
def login(request: Request, username: str = Form(...), password: str = Form(...), next: str = Form("/")):  # noqa: A002
    try:
        user = authenticate(username.strip(), password, request)
    except HTTPException as exc:
        return login_page(next, exc.detail, exc.status_code)
    resp = RedirectResponse(safe_next(next), status_code=303)
    resp.set_cookie(COOKIE_NAME, issue_token(user), max_age=JWT_TTL_MINUTES * 60,
                    httponly=True, samesite="lax", path="/")
    return resp


@app.get("/logout")
def logout(request: Request):
    claims = decode_token(request)
    if claims:
        log.info("Вихід із системи", extra=log_fields(username=claims["sub"]))
    resp = RedirectResponse("/auth/login", status_code=303)
    resp.delete_cookie(COOKIE_NAME, path="/")
    # Сесійна cookie Grafana теж має бути видалена.
    resp.delete_cookie("grafana_session", path="/grafana/")
    resp.delete_cookie("grafana_session", path="/")
    return resp


@app.get("/verify")
def verify(request: Request):
    """Викликається nginx для КОЖНОГО запиту до захищених ресурсів."""
    start = time.perf_counter()
    try:
        claims = decode_token(request)
        if not claims:
            VERIFY.labels("unauthorized").inc()
            return Response(status_code=401)
        uri = request.headers.get("x-original-uri", "")
        if uri.startswith(ADMIN_ONLY_PREFIXES) and claims["role"] != "admin":
            VERIFY.labels("forbidden").inc()
            log.warning("Відмовлено в доступі", extra=log_fields(username=claims["sub"], uri=uri))
            return Response(status_code=403)
        VERIFY.labels("ok").inc()
        return Response(status_code=200, headers={
            "X-User": claims["sub"],
            "X-Role": claims["role"],
            "X-Grafana-Role": GRAFANA_ROLES[claims["role"]],
        })
    finally:
        VERIFY_LATENCY.observe(time.perf_counter() - start)


class TokenRequest(BaseModel):
    username: str
    password: str


@app.post("/api/token")
def api_token(body: TokenRequest, request: Request):
    user = authenticate(body.username, body.password, request)
    return {"access_token": issue_token(user), "token_type": "bearer", "expires_in": JWT_TTL_MINUTES * 60}


@app.get("/api/me")
def api_me(user: dict = Depends(current_user)):
    return {"username": user["sub"], "role": user["role"],
            "expires_at": datetime.fromtimestamp(user["exp"], tz=timezone.utc).isoformat()}


@app.get("/api/users")
def api_users(_: dict = Depends(require_admin)):
    with closing(db()) as conn:
        rows = conn.execute("SELECT id, username, role, is_active, created_at FROM users ORDER BY id").fetchall()
    return [dict(r) for r in rows]


@app.post("/admin/users")
def create_user(username: str = Form(...), password: str = Form(...), role: str = Form("viewer"),
                admin: dict = Depends(require_admin)):
    username = username.strip()
    if role not in GRAFANA_ROLES or len(password) < 8 or not username:
        raise HTTPException(400, "Некоректні дані: пароль мінімум 8 символів, роль admin/viewer")
    try:
        with closing(db()) as conn, conn:
            conn.execute("INSERT INTO users (username, password_hash, role) VALUES (?, ?, ?)",
                         (username, hash_password(password), role))
    except sqlite3.IntegrityError:
        raise HTTPException(409, "Користувач з таким логіном вже існує") from None
    log.info("Створено користувача", extra=log_fields(username=username, role=role, by=admin["sub"]))
    refresh_user_gauge()
    return RedirectResponse("/", status_code=303)


@app.post("/admin/users/{user_id}/toggle")
def toggle_user(user_id: int, admin: dict = Depends(require_admin)):
    with closing(db()) as conn, conn:
        row = conn.execute("SELECT username FROM users WHERE id = ?", (user_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Користувача не знайдено")
        if row["username"] == admin["sub"]:
            raise HTTPException(400, "Не можна деактивувати самого себе")
        conn.execute("UPDATE users SET is_active = 1 - is_active WHERE id = ?", (user_id,))
    log.info("Змінено статус користувача", extra=log_fields(user_id=user_id, by=admin["sub"]))
    refresh_user_gauge()
    return RedirectResponse("/", status_code=303)


@app.get("/portal", response_class=HTMLResponse)
def portal(request: Request):
    claims = decode_token(request)
    if not claims:
        return RedirectResponse("/auth/login?next=/", status_code=303)
    is_admin = claims["role"] == "admin"
    links = "<a href='/grafana/'>Grafana — дашборди, логи, трейси</a>"
    if is_admin:
        links += "<a href='/prometheus/'>Prometheus</a>"
    admin_html = ""
    if is_admin:
        with closing(db()) as conn:
            users = conn.execute("SELECT * FROM users ORDER BY id").fetchall()
            events = conn.execute("SELECT * FROM login_events ORDER BY id DESC LIMIT 15").fetchall()
        user_rows = "".join(
            f"<tr><td>{u['id']}</td><td>{html.escape(u['username'])}</td><td>{u['role']}</td>"
            f"<td>{'активний' if u['is_active'] else 'вимкнений'}</td><td>{u['created_at']}</td>"
            + ("<td>(ви)</td></tr>" if u['username'] == claims['sub'] else
             f"<td><form method='post' action='/auth/admin/users/{u['id']}/toggle' style='margin:0'>"
             f"<button style='padding:4px 8px'>{'Вимкнути' if u['is_active'] else 'Увімкнути'}</button></form></td></tr>")
            for u in users)
        event_rows = "".join(
            f"<tr><td>{e['created_at']}</td><td>{html.escape(e['username'])}</td>"
            f"<td>{'✅' if e['success'] else '❌'}</td><td>{html.escape(e['ip'] or '')}</td></tr>"
            for e in events)
        admin_html = f"""
        <div class='card'><h2>Користувачі</h2>
          <table><tr><th>ID</th><th>Логін</th><th>Роль</th><th>Статус</th><th>Створено (UTC)</th><th></th></tr>{user_rows}</table>
          <h2 style='margin-top:20px'>Новий користувач</h2>
          <form method='post' action='/auth/admin/users' class='row'>
            <input name='username' placeholder='логін' required>
            <input name='password' type='password' placeholder='пароль (≥ 8 символів)' minlength='8' required>
            <select name='role'><option value='viewer'>viewer</option><option value='admin'>admin</option></select>
            <button>Створити</button>
          </form></div>
        <div class='card'><h2>Останні входи</h2>
          <table><tr><th>Час (UTC)</th><th>Логін</th><th>Успіх</th><th>IP</th></tr>{event_rows}</table></div>"""
    return page("Моніторинг БД", f"""
      <div class='card'>
        <h1>Інформаційна система моніторингу роботи БД</h1>
        <p class='muted'>Ви увійшли як <b>{html.escape(claims['sub'])}</b> (роль: {claims['role']}).
           <a href='/auth/logout'>Вийти</a></p>
        <div class='links'>{links}</div>
      </div>{admin_html}""")


@app.exception_handler(HTTPException)
def http_error(request: Request, exc: HTTPException):
    if exc.status_code == 401 and "text/html" in request.headers.get("accept", ""):
        return RedirectResponse("/auth/login", status_code=303)
    span = trace.get_current_span()
    span.set_attribute("http.error_detail", str(exc.detail))
    return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)

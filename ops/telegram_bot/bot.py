"""Telegram ops bot (@Hospital_lake_bot): tells the operators on Telegram what is broken and restarts it on request.

    TELEGRAM_BOT_TOKEN, TELEGRAM_ALLOWED_USER_IDS (comma separated)   Secret ops-bot-telegram
    python -m ops.telegram_bot.bot

Design: docs/superpowers/specs/2026-12-12-telegram-ops-bot-design.md
"""
from __future__ import annotations

import html
import json
import logging
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from ops.telegram_bot.checks import NAMES, UNREADABLE, evaluate
from ops.telegram_bot.incidents import Incidents

LOG = logging.getLogger("ops_bot")
LOCAL = timezone(timedelta(hours=7))
TICK_SECONDS = 30
CONFIRM_SECONDS = 120
MUTE_SECONDS = 3600
ICON = {"down": "🔴", "warn": "🟡"}
HELP = ("Tôi nhắn khi hệ thống bệnh viện có phần bị lỗi, và nhắn lại khi phần đó đã ổn.\n\n"
        "/status: xem toàn bộ hệ thống ngay bây giờ")


class TelegramError(RuntimeError):
    pass


def telegram_api(token):
    """call(method, **body). Errors never contain the token, which is part of every URL."""
    def call(method, **body):
        request = urllib.request.Request(f"https://api.telegram.org/bot{token}/{method}",
                                         json.dumps(body).encode(), {"Content-Type": "application/json"})
        failure = None
        try:
            with urllib.request.urlopen(request, timeout=body.get("timeout", 0) + 15) as response:
                return json.load(response)["result"]
        except urllib.error.HTTPError as error:
            failure = f"HTTP {error.code} {error.read(300).decode(errors='replace')}"
        except (OSError, ValueError) as error:
            failure = type(error).__name__
        raise TelegramError(f"{method}: {failure}")
    return call


def clock(timestamp):
    return datetime.fromtimestamp(timestamp, LOCAL).strftime("%H:%M")


def span(seconds):
    minutes = max(1, round(seconds / 60))
    return f"{minutes} phút" if minutes < 60 else f"{minutes // 60} giờ {minutes % 60} phút"


def keyboard(*rows):
    return dict(inline_keyboard=[[dict(text=text, callback_data=data) for text, data in row] for row in rows])


def describe(problem, since, now):
    return (f"{ICON[problem.level]} <b>{html.escape(problem.title)}</b>\n"
            f"Từ {clock(since)} ({span(now - since)})\n\n"
            f"<b>Ảnh hưởng:</b> {html.escape(problem.impact)}\n"
            f"<b>Dữ liệu:</b> {html.escape(problem.data)}\n"
            f"<b>Nên làm:</b> {html.escape(problem.advice)}")


def buttons(problem):
    row = [(problem.button, f"ask:{problem.key}")] if problem.action else []
    return keyboard(row + [("🔕 Tắt báo 1 giờ", f"mute:{problem.key}")])


class Bot:
    def __init__(self, telegram, cluster, allowed):
        self.telegram, self.cluster, self.allowed = telegram, cluster, set(allowed)
        self.incidents = Incidents(cluster.load())
        self.problems = {}

    # --- checks ---

    def check(self, now):
        """Problems right now, or None when the cluster cannot be read."""
        try:
            return evaluate(self.cluster.snapshot(self.incidents.state, now), now)
        except Exception as error:  # an unreadable answer means "unknown", never "healthy"
            LOG.warning("check=failed error=%s: %s", type(error).__name__, error)
            return None

    def tick(self, now):
        problems = self.check(now)
        if problems is None:
            # Keep what was known: an unreadable cluster must not close an incident.
            problems = {**self.problems, UNREADABLE.key: UNREADABLE}
        else:
            self.problems = problems
        for event in self.incidents.step(problems, now):
            LOG.info("incident=%s key=%s seconds=%s", event.kind, event.key, event.seconds)
            if event.kind == "open":
                self.report(event, problems[event.key], now)
            else:
                self.recovered(event, now)
        self.cluster.save(self.incidents.state)

    def report(self, event, problem, now):
        text = describe(problem, self.incidents.since(event.key, now), now)
        for user in sorted(self.allowed):
            sent = self.send(user, text, buttons(problem))
            if sent:
                event.messages[str(user)] = sent["message_id"]
        if not event.messages:  # nobody was told: the next check tries again
            self.incidents.undelivered(event.key)

    def recovered(self, event, now):
        for user in sorted(self.allowed):
            self.send(user, f"🟢 <b>Đã ổn: {html.escape(NAMES[event.key])}</b>\nSự cố kéo dài {span(event.seconds)}.")
            if str(user) in event.messages:  # the old message loses its buttons
                self.edit(user, event.messages[str(user)], f"✅ <s>{html.escape(event.title)}</s>\nĐã ổn lúc {clock(now)}.")

    # --- Telegram ---

    def send(self, chat, text, markup=None):
        try:
            return self.telegram("sendMessage", chat_id=chat, text=text, parse_mode="HTML",
                                 **({"reply_markup": markup} if markup else {}))
        except TelegramError as error:
            LOG.error("send=failed chat=%s error=%s", chat, error)
            return None

    def edit(self, chat, message, text, markup=None):
        try:
            self.telegram("editMessageText", chat_id=chat, message_id=message, text=text, parse_mode="HTML",
                          **({"reply_markup": markup} if markup else {}))
        except TelegramError as error:  # e.g. "message is not modified"
            LOG.warning("edit=failed chat=%s error=%s", chat, error)

    def handle(self, update, now):
        query = update.get("callback_query")
        message = query.get("message") if query else update.get("message")
        if not message:
            return
        user, chat = (query or message)["from"]["id"], message["chat"]["id"]
        if chat != user:  # private chats only
            return
        if user not in self.allowed:
            LOG.warning("refused user=%s", user)
            self.send(chat, f"Bạn chưa có quyền dùng bot này.\nID Telegram của bạn: <code>{user}</code>")
            return
        if query:
            try:  # stops the loading animation of the button
                self.telegram("answerCallbackQuery", callback_query_id=query["id"])
            except TelegramError as error:
                LOG.warning("answer=failed error=%s", error)
            self.press(query.get("data", ""), user, message["message_id"], now)
        elif message.get("text", "").startswith("/status"):
            self.status(chat, now)
        else:
            self.send(chat, HELP, keyboard([("📋 Xem trạng thái", "status")]))

    def press(self, data, user, message, now):
        command, _, rest = data.partition(":")
        key, _, stamp = rest.partition(":")
        if command == "status":
            self.status(user, now, message)
        elif key not in NAMES:
            LOG.warning("unknown button data=%r", data)
        elif command == "mute":
            self.incidents.mute(key, now + MUTE_SECONDS)
            self.cluster.save(self.incidents.state)
            LOG.info("muted key=%s user=%s", key, user)
            self.send(user, f"🔕 Không báo mới về \"{html.escape(NAMES[key])}\" tới {clock(now + MUTE_SECONDS)}.")
        elif command in ("ask", "do", "back"):
            self.repair(command, key, stamp, user, message, now)

    def repair(self, command, key, stamp, user, message, now):
        problems = self.check(now)
        if problems is None:
            self.edit(user, message, "⚠️ Chưa đọc được trạng thái cụm nên chưa làm gì. Thử lại sau một phút.",
                      keyboard([("🔄 Thử lại", f"ask:{key}")]))
            return
        problem = problems.get(key)
        if problem is None or not problem.action:
            self.edit(user, message, f"{html.escape(NAMES[key])}: hiện không có gì cần khởi động lại.")
            return
        again = keyboard([(problem.button, f"ask:{key}")])
        if command == "back":
            self.edit(user, message, describe(problem, self.incidents.since(key, now), now), buttons(problem))
        elif command == "ask":
            self.edit(user, message, f"<b>{html.escape(NAMES[key])}: {html.escape(problem.button)}?</b>\n{html.escape(problem.confirm)}",
                      keyboard([("✅ Đồng ý", f"do:{key}:{int(now)}"), ("Huỷ", f"back:{key}")]))
        elif not stamp.isdigit() or not 0 <= now - int(stamp) <= CONFIRM_SECONDS:
            self.edit(user, message, "Nút này đã quá 2 phút nên không còn hiệu lực.", again)
        elif self.incidents.cooldown(key, now):
            self.edit(user, message, "⏳ Phần này vừa được khởi động lại. "
                                     f"Đợi thêm {span(self.incidents.cooldown(key, now))} rồi thử tiếp.", again)
        else:
            self.act(problem, user, message, now)

    def act(self, problem, user, message, now):
        try:
            self.cluster.run(problem.action, problem.target)
        except Exception as error:
            LOG.exception("action=%s target=%s user=%s result=failed", problem.action, problem.target, user)
            self.edit(user, message, f"⚠️ Không làm được: {html.escape(str(error)[:300])}",
                      keyboard([("🔄 Thử lại", f"ask:{problem.key}")]))
            return
        LOG.info("action=%s target=%s user=%s result=accepted", problem.action, problem.target, user)
        self.incidents.acted(problem, now, user, message)
        self.cluster.save(self.incidents.state)
        self.edit(user, message, f"⏳ <b>Đang xử lý: {html.escape(NAMES[problem.key])}</b>\n"
                                 f"Bắt đầu lúc {clock(now)}. Tôi sẽ nhắn khi xong.")

    def status(self, chat, now, message=None):
        problems = self.check(now)
        rows = []
        if problems is None:
            text = f"⚠️ Chưa đọc được trạng thái cụm GKE lúc {clock(now)}. Thử lại sau một phút."
        else:
            head = f"Có {len(problems)} phần cần để ý" if problems else "🟢 Mọi phần đang chạy"
            lines = [f"{ICON[p.level]} {html.escape(p.title)}" for p in problems.values()]
            lines += [f"🟢 {html.escape(name)}" for key, name in NAMES.items()
                      if key not in problems and key not in ("cluster", "mongo-gap")]
            text = "\n".join([f"<b>{head}</b>", f"Lúc {clock(now)}", "", *lines])
            rows = [[(f"{p.button}: {NAMES[p.key]}", f"ask:{p.key}")] for p in problems.values() if p.action]
        markup = keyboard(*rows, [("🔃 Làm mới", "status")])
        if message:
            self.edit(chat, message, text, markup)
        else:
            self.send(chat, text, markup)


def main():
    from ops.telegram_bot.cluster import Cluster
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    allowed = {int(part) for part in os.environ["TELEGRAM_ALLOWED_USER_IDS"].replace(" ", "").split(",") if part}
    telegram = telegram_api(os.environ["TELEGRAM_BOT_TOKEN"].strip())
    bot = Bot(telegram, Cluster(), allowed)
    LOG.info("job=ops_bot operators=%s", len(allowed))
    offset, next_tick, ready = 0, 0.0, False
    while True:
        if time.time() >= next_tick:
            next_tick = time.time() + TICK_SECONDS
            try:
                bot.tick(time.time())
            except Exception:  # e.g. the state could not be saved; the next tick retries
                LOG.exception("tick=failed")
        try:
            if not ready:
                telegram("setMyCommands", commands=[dict(command="status", description="Xem trạng thái hệ thống")])
                ready = True
            updates = telegram("getUpdates", offset=offset, timeout=max(1, min(25, int(next_tick - time.time()))),
                               allowed_updates=["message", "callback_query"])
        except TelegramError as error:
            LOG.warning("poll=failed error=%s", error)
            time.sleep(5)
            continue
        for update in updates:
            offset = update["update_id"] + 1
            try:
                bot.handle(update, time.time())
            except Exception:  # one bad update must not stop the alerts
                LOG.exception("update=failed")


if __name__ == "__main__":
    main()

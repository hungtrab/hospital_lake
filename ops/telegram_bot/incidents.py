"""Remembers open problems: one message when a part breaks, one when it works again."""
from __future__ import annotations

from dataclasses import dataclass

CLEAR_SECONDS = 60
COOLDOWN_SECONDS = 600


@dataclass(frozen=True)
class Event:
    kind: str  # open | close
    key: str
    title: str
    seconds: int
    messages: dict  # chat id -> message id of the alert


class Incidents:
    """`state` is plain JSON data, so a restarted bot goes on where it stopped."""

    def __init__(self, state=None):
        self.state = state or {}
        for part in ("open", "muted", "actions"):
            self.state.setdefault(part, {})

    def step(self, problems, now):
        events = []
        for key, problem in problems.items():
            item = self.state["open"].setdefault(key, dict(since=now, sent=False, messages={}))
            item.update(title=problem.title, cleared=None)
            muted = self.state["muted"].get(key, 0) > now
            if not item["sent"] and not muted and now - item["since"] >= problem.hold:
                item["sent"] = True
                events.append(Event("open", key, problem.title, int(now - item["since"]), item["messages"]))
        for key, item in list(self.state["open"].items()):
            if key in problems:
                continue
            if item.get("cleared") is None:
                item["cleared"] = now
            elif now - item["cleared"] >= CLEAR_SECONDS:
                del self.state["open"][key]
                if item["sent"]:
                    events.append(Event("close", key, item["title"], int(item["cleared"] - item["since"]), item["messages"]))
        return events

    def undelivered(self, key):
        self.state["open"][key]["sent"] = False

    def since(self, key, default):
        return self.state["open"].get(key, {}).get("since", default)

    def mute(self, key, until):
        self.state["muted"][key] = until

    def cooldown(self, key, now):
        """Seconds until this part may be restarted again."""
        return max(0, int(self.state["actions"].get(key, 0) + COOLDOWN_SECONDS - now))

    def acted(self, problem, now, chat, message):
        """Someone pressed the button: start the cooldown and report the recovery to them."""
        self.state["actions"][problem.key] = now
        item = self.state["open"].setdefault(problem.key, dict(since=now, title=problem.title, messages={}, cleared=None))
        item["sent"] = True
        item["messages"][str(chat)] = message

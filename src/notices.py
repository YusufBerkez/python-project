"""Notification channels built on an abstract Notice base class."""

from abc import ABC, abstractmethod
from datetime import UTC, datetime
import os
import sys

import requests

DEFAULT_NTFY_SERVER = "https://ntfy.sh"
DEFAULT_NTFY_TOKEN_ENV = "NTFY_TOKEN"
HTTP_TIMEOUT_SECONDS = 10


def utc_now_iso():
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(UTC).isoformat()


class Notice(ABC):
    """Abstract base class for SLA alert delivery channels."""

    channel_name = "notice"

    def clean(self, text):
        if not isinstance(text, str):
            raise ValueError("Alert message must be a string.")
        return text.strip()

    @abstractmethod
    def send(self, text):
        pass


class ConsoleNotice(Notice):
    """Writes an SLA alert block to stdout or an injected text stream."""

    channel_name = "console"

    def __init__(self, stream=None):
        self.stream = stream

    def send(self, text):
        body = super().clean(text)
        target = self.stream
        if target is None:
            target = sys.stdout
        target.write("\n" + "=" * 68 + "\n")
        target.write(body + "\n")
        target.write("=" * 68 + "\n")
        return "CONSOLE delivered"


class FileLogNotice(Notice):
    """Appends each SLA alert as a single UTF-8 audit line."""

    channel_name = "file_log"

    def __init__(self, log_path):
        self.log_path = log_path

    def send(self, text):
        body = super().clean(text)
        single_line = body.replace("\n", " | ")
        timestamp = utc_now_iso()
        try:
            parent = os.path.dirname(self.log_path)
            if parent != "" and not os.path.isdir(parent):
                os.makedirs(parent, exist_ok=True)
            with open(self.log_path, "a", encoding="utf-8") as handle:
                handle.write(f"{timestamp}\t{single_line}\n")
        except OSError as error:
            return f"FAILED file_log: {error}"
        return f"FILE_LOG appended to {self.log_path}"


class NtfyNotice(Notice):
    """Sends a push notification to an ntfy topic over HTTPS POST."""

    channel_name = "ntfy"

    def __init__(
        self,
        topic,
        server_url=DEFAULT_NTFY_SERVER,
        token_env=DEFAULT_NTFY_TOKEN_ENV,
        title="NYC 311 SLA Alert",
        priority="high",
    ):
        self.topic = topic.strip()
        self.server_url = server_url.rstrip("/")
        self.token_env = token_env
        self.title = title
        self.priority = priority

    def send(self, text):
        body = super().clean(text)
        if self.topic == "":
            return "FAILED ntfy: topic name is empty"

        url = f"{self.server_url}/{self.topic}"
        headers = {
            "Title": self.title,
            "Priority": self.priority,
            "Tags": "warning",
        }
        token = os.environ.get(self.token_env, "").strip()
        if token != "":
            headers["Authorization"] = f"Bearer {token}"

        try:
            response = requests.post(
                url,
                data=body.encode("utf-8"),
                headers=headers,
                timeout=HTTP_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
        except requests.exceptions.RequestException as error:
            return f"FAILED ntfy: {error}"

        return f"NTFY sent to {self.topic} (HTTP {response.status_code})"


def is_delivery_ok(ack_text):
    """Check whether a channel acknowledgement indicates successful delivery."""
    if not isinstance(ack_text, str):
        return False
    if ack_text == "":
        return False
    return not ack_text.startswith("FAILED")


def dispatch_notices(pending, text):
    """Deliver one alert message across every Notice channel in pending."""
    results = []
    for notice in pending:
        ack = notice.send(text)
        sent_at = utc_now_iso()
        if is_delivery_ok(ack):
            status = "SENT"
        else:
            status = "FAILED"
        results.append((notice.channel_name, status, ack, sent_at))
    return results


def build_notice_channels(ntfy_topic="", log_path="", stream=None, title="NYC 311 SLA Alert"):
    """Construct active Notice channels for an evaluation run."""
    channels = [ConsoleNotice(stream=stream)]
    if log_path is not None and log_path.strip() != "":
        channels.append(FileLogNotice(log_path.strip()))
    if ntfy_topic is not None and ntfy_topic.strip() != "":
        channels.append(NtfyNotice(topic=ntfy_topic.strip(), title=title))
    return channels

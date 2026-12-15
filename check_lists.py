#!/usr/bin/env python3
"""Check Mastodon account lists from CSV files.

By default, a single run:
1. verifies every account from the *.csv files through the public Mastodon API
   (with WebFinger + ActivityPub fallback for other servers),
2. detects moved, deleted, missing, zero-post, and memorial accounts,
3. fetches public directories (FediDevs, Fedi.Directory) and looks for new
   active accounts that are not on the lists yet,
4. writes Markdown + JSON reports.

Does not modify the CSV files. Requires only the Python 3.9+ standard library.

Examples:
    python3 check_lists.py
    python3 check_lists.py --no-discover
    python3 check_lists.py --workers 12 --report report.md
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
USER_AGENT = "Mozilla/5.0 (compatible; mastodon-it-lists-checker/1.0)"
AP_ACCEPT = (
    'application/activity+json, '
    'application/ld+json; profile="https://www.w3.org/ns/activitystreams"'
)
LIST_FILES = [
    "csharp.csv",
    "golang.csv",
    "php.csv",
    "python.csv",
    "ruby.csv",
    "rust.csv",
    "it_programming.csv",
]

# Public sources for new accounts. Mapping: CSV file -> topics/tags.
SOURCES: dict[str, dict[str, list[str]]] = {
    "csharp.csv": {"fedidevs": ["csharp", "dotnet"], "fedi_tags": []},
    "golang.csv": {"fedidevs": ["golang"], "fedi_tags": ["golang"]},
    "php.csv": {"fedidevs": ["php"], "fedi_tags": ["php"]},
    "python.csv": {"fedidevs": ["python"], "fedi_tags": ["python"]},
    "ruby.csv": {"fedidevs": ["ruby"], "fedi_tags": ["ruby"]},
    "rust.csv": {"fedidevs": ["rust"], "fedi_tags": ["rust"]},
    "it_programming.csv": {
        "fedidevs": [
            "javascript",
            "typescript",
            "java",
            "cpp",
            "linux",
            "opensource",
            "security",
            "kubernetes",
        ],
        "fedi_tags": [
            "software-development",
            "programming-languages",
            "computer-science",
        ],
    },
}

HANDLE_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])@"
    r"([A-Za-z0-9_][A-Za-z0-9_.-]*)@"
    r"([A-Za-z0-9.-]+\.[A-Za-z]{2,})"
)
from html.parser import HTMLParser


class FediDevsProfileParser(HTMLParser):
    """Extract only account-card links from FediDevs pages (excluding bio mentions)."""

    def __init__(self) -> None:
        super().__init__()
        self.handles: set[str] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "a":
            return
        data = {key.lower(): (value or "") for key, value in attrs}
        href = data.get("href", "")
        classes = data.get("class", "")
        if "mention" in classes.split() or "hashtag" in classes.split():
            return
        # FediDevs account cards use a border-b link class and target _blank.
        if "border-b" not in classes or data.get("target") != "_blank":
            return
        parsed = urllib.parse.urlparse(href)
        host = (parsed.hostname or "").lower()
        path = parsed.path.strip("/")
        if not host or not path.startswith("@") or "/" in path:
            return
        user = path[1:]
        if not user:
            return
        key = handle_key(f"@{user}@{host}")
        if key:
            self.handles.add(display_handle(f"@{user}@{host}"))

# Manually confirmed account moves. Keys and values are canonical handles.
MANUAL_MOVES = {
    "@mattstauffer@any.dev": "@mattstauffer@rtsn.dev",
}

STATUS_LABELS = {
    "ok": "OK",
    "moved": "MOVED",
    "inactive": "NO POSTS",
    "memorial": "MEMORIAL",
    "not_found": "NOT FOUND",
    "gone": "DELETED / SUSPENDED",
    "error": "VERIFICATION ERROR",
}


def parse_handle(value: str) -> tuple[str, str] | None:
    value = value.strip()
    if value.startswith("@"):
        value = value[1:]
    parts = value.split("@")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        return None
    user, domain = parts[0], parts[1].lower().strip(".")
    if not user or "." not in domain:
        return None
    return user, domain


def handle_key(value: str) -> str | None:
    parsed = parse_handle(value)
    if not parsed:
        return None
    user, domain = parsed
    return f"@{user.lower()}@{domain}"


def display_handle(value: str) -> str:
    parsed = parse_handle(value)
    if not parsed:
        return value.strip()
    user, domain = parsed
    return f"@{user}@{domain}"


class Response:
    __slots__ = ("status", "headers", "body", "url", "error")

    def __init__(
        self,
        status: int | None,
        headers: Any = None,
        body: bytes = b"",
        url: str = "",
        error: str | None = None,
    ) -> None:
        self.status = status
        self.headers = headers or {}
        self.body = body
        self.url = url
        self.error = error

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", "replace")

    def header(self, name: str, default: str = "") -> str:
        try:
            return str(self.headers.get(name, default))
        except Exception:
            return default


class RateLimiter:
    def __init__(self, min_interval: float) -> None:
        self.min_interval = max(0.0, min_interval)
        self.lock = threading.Lock()
        self.next_time: dict[str, float] = {}

    def wait(self, host: str) -> None:
        if self.min_interval <= 0:
            return
        with self.lock:
            now = time.monotonic()
            scheduled = max(now, self.next_time.get(host, 0.0))
            self.next_time[host] = scheduled + self.min_interval
        delay = scheduled - now
        if delay > 0:
            time.sleep(delay)


class HttpClient:
    def __init__(self, timeout: float, host_delay: float) -> None:
        self.timeout = timeout
        self.limiter = RateLimiter(host_delay)
        self.opener = urllib.request.build_opener()
        self.local = threading.local()

    def get(
        self,
        url: str,
        *,
        accept: str = "application/json",
        timeout: float | None = None,
        max_bytes: int = 4_000_000,
        retries: int = 2,
    ) -> Response:
        host = urllib.parse.urlparse(url).netloc.lower()
        request_timeout = timeout if timeout is not None else self.timeout
        last = Response(None, url=url, error="no attempt")
        for attempt in range(retries + 1):
            self.limiter.wait(host)
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept": accept,
                    "Accept-Language": "en, pl;q=0.5",
                },
            )
            try:
                with self.opener.open(req, timeout=request_timeout) as resp:
                    body = resp.read(max_bytes)
                    return Response(
                        getattr(resp, "status", None),
                        resp.headers,
                        body,
                        resp.geturl(),
                    )
            except urllib.error.HTTPError as exc:
                try:
                    body = exc.read(256_000)
                except Exception:
                    body = b""
                final_url = exc.geturl() if hasattr(exc, "geturl") else url
                last = Response(exc.code, exc.headers, body, final_url or url)
                if exc.code == 429 and attempt < retries:
                    retry_after = 0.0
                    try:
                        retry_after = float(exc.headers.get("Retry-After", "0"))
                    except Exception:
                        retry_after = 0.0
                    time.sleep(min(max(retry_after, 3.0 * (attempt + 1)), 15.0))
                    continue
                if exc.code in (500, 502, 503, 504) and attempt < retries - 1:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                return last
            except Exception as exc:  # URLError, timeout, TLS, reset, etc.
                last = Response(None, url=url, error=f"{type(exc).__name__}: {exc}")
                if attempt < min(1, retries):
                    time.sleep(0.8)
                    continue
                return last
        return last


def json_body(resp: Response) -> Any:
    try:
        return json.loads(resp.text)
    except Exception:
        return None


def handle_from_account_obj(obj: dict[str, Any], current_domain: str) -> str | None:
    if not isinstance(obj, dict):
        return None
    acct = str(obj.get("acct") or "").strip().lstrip("@")
    url = obj.get("url") or obj.get("uri") or obj.get("id") or ""
    host = urllib.parse.urlparse(str(url)).hostname if url else None
    if acct:
        if "@" in acct:
            key = handle_key("@" + acct)
            return key and display_handle(key)
        target_domain = (host or current_domain).lower()
        key = handle_key(f"@{acct}@{target_domain}")
        return key and display_handle(key)
    if host and obj.get("preferredUsername"):
        key = handle_key(f"@{obj['preferredUsername']}@{host}")
        return key and display_handle(key)
    return None


def extract_moved_url(actor: dict[str, Any]) -> str | None:
    moved = actor.get("movedTo") or actor.get("moved_to")
    if isinstance(moved, str):
        return moved
    if isinstance(moved, dict):
        return moved.get("id") or moved.get("url") or moved.get("href")
    if isinstance(moved, list) and moved:
        first = moved[0]
        if isinstance(first, str):
            return first
        if isinstance(first, dict):
            return first.get("id") or first.get("url") or first.get("href")
    return None


class Checker:
    def __init__(self, client: HttpClient) -> None:
        self.client = client
        self.lock = threading.Lock()
        self.cache: dict[str, dict[str, Any]] = {}

    def check(self, handle: str) -> dict[str, Any]:
        key = handle_key(handle)
        if not key:
            return self._error_record(handle, "invalid address")
        with self.lock:
            cached = self.cache.get(key)
        if cached is not None:
            return dict(cached)
        record = self._check_key(key, depth=0, seen=frozenset())
        with self.lock:
            self.cache.setdefault(key, record)
        return dict(record)

    def _error_record(self, handle: str, note: str, http_status: int | None = None) -> dict[str, Any]:
        h = display_handle(handle)
        return {
            "input_handle": h,
            "handle": h,
            "status": "error",
            "final_handle": h,
            "final_status": "error",
            "display_name": None,
            "url": None,
            "followers_count": None,
            "statuses_count": None,
            "last_status_at": None,
            "moved_to": None,
            "memorial": False,
            "bot": False,
            "note": note,
            "http_status": http_status,
        }

    def _check_key(self, key: str, depth: int, seen: frozenset[str]) -> dict[str, Any]:
        with self.lock:
            cached = self.cache.get(key)
        if cached is not None:
            return dict(cached)
        if key in seen or depth > 8:
            return self._error_record(key, "redirect loop")
        parsed = parse_handle(key)
        if not parsed:
            return self._error_record(key, "invalid address")
        user, domain = parsed
        base = self._check_direct(user, domain)
        if base["status"] != "moved" or not base.get("moved_to"):
            with self.lock:
                self.cache.setdefault(key, base)
            return base
        target_handle = base["moved_to"]
        target_key = handle_key(target_handle)
        if not target_key:
            base["final_status"] = "error"
            base["note"] = (base.get("note") or "") + "; invalid target address"
            return base
        target = self._check_key(target_key, depth + 1, seen | {key})
        base["final_handle"] = target.get("final_handle") or target.get("handle")
        base["final_status"] = target.get("final_status") or target.get("status")
        base["target_display_name"] = target.get("display_name")
        base["target_followers_count"] = target.get("followers_count")
        base["target_statuses_count"] = target.get("statuses_count")
        base["target_last_status_at"] = target.get("last_status_at")
        base["target_note"] = target.get("note")
        with self.lock:
            self.cache.setdefault(key, base)
        return base

    def _check_direct(self, user: str, domain: str) -> dict[str, Any]:
        original = f"@{user}@{domain}"
        manual_target = MANUAL_MOVES.get(handle_key(original) or "")
        if manual_target:
            rec = self._error_record(original, "account moved (manual mapping)")
            rec["status"] = "moved"
            rec["moved_to"] = manual_target
            rec["final_handle"] = manual_target
            rec["final_status"] = "ok"
            return rec
        # 1) Public Mastodon API lookup.
        rec, resp = self._lookup_mastodon(user, domain, original)
        if rec is not None:
            return rec

        # 2) Instance domain redirect (e.g. qoto.org -> social.cleverlibre.org).
        final_host = self._final_host(resp)
        if final_host and final_host != domain:
            original_key = handle_key(original)
            rec2, _ = self._lookup_mastodon(user, final_host, original, _allow_redirect=False)
            if rec2 is not None:
                if handle_key(rec2.get("handle") or "") != original_key:
                    rec2["status"] = "moved"
                    rec2["moved_to"] = rec2["handle"]
                    rec2["note"] = f"instance domain redirect ({domain} -> {final_host})"
                return rec2
            alt = self._lookup_webfinger_ap(user, final_host, original, _allow_redirect=False)
            if alt.get("status") not in (None, "error", "not_found", "gone"):
                if handle_key(alt.get("handle") or "") != original_key:
                    alt["status"] = "moved"
                    alt["moved_to"] = alt["handle"]
                    alt["note"] = f"instance domain redirect ({domain} -> {final_host})"
                return alt

        # 3) Fallback for Pleroma, Misskey, GoToSocial, Pixelfed, etc., and when the API lookup fails.
        ap_rec = self._lookup_webfinger_ap(user, domain, original)
        if ap_rec.get("status") != "error":
            return ap_rec

        # 4) Last attempt: profile page redirect to another domain or username.
        profile_rec = self._lookup_profile_redirect(user, domain, original)
        if profile_rec is not None:
            return profile_rec
        return ap_rec

    def _final_host(self, resp: Response) -> str | None:
        if not resp.url:
            return None
        host = urllib.parse.urlparse(resp.url).hostname
        return host.lower() if host else None

    def _lookup_mastodon(
        self,
        user: str,
        domain: str,
        original: str,
        _allow_redirect: bool = True,
    ) -> tuple[dict[str, Any] | None, Response]:
        query = urllib.parse.urlencode({"acct": f"{user}@{domain}"})
        url = f"https://{domain}/api/v1/accounts/lookup?{query}"
        resp = self.client.get(url, accept="application/json", retries=2)
        if resp.status == 200:
            data = json_body(resp)
            if (
                isinstance(data, dict)
                and data.get("id")
                and data.get("username")
                and not data.get("error")
            ):
                acct = str(data.get("acct") or user)
                if "@" in acct:
                    resolved_user, resolved_domain = acct.split("@", 1)
                else:
                    resolved_user, resolved_domain = str(data.get("username")), domain
                resolved_handle = display_handle(f"@{resolved_user}@{resolved_domain}")
                rec: dict[str, Any] = {
                    "input_handle": display_handle(original),
                    "handle": resolved_handle,
                    "status": "ok",
                    "final_handle": resolved_handle,
                    "final_status": "ok",
                    "display_name": data.get("display_name") or data.get("username"),
                    "url": data.get("url"),
                    "followers_count": data.get("followers_count"),
                    "statuses_count": data.get("statuses_count"),
                    "last_status_at": data.get("last_status_at"),
                    "moved_to": None,
                    "memorial": bool(data.get("memorial")),
                    "bot": bool(data.get("bot")),
                    "note": None,
                    "http_status": 200,
                }
                moved = data.get("moved")
                if moved:
                    target = handle_from_account_obj(moved, resolved_domain)
                    if target:
                        rec["status"] = "moved"
                        rec["moved_to"] = target
                        rec["note"] = "account moved (Mastodon API moved field)"
                        return rec, resp
                    rec["note"] = "account marked as moved, but no target address"
                if data.get("suspended"):
                    rec["status"] = "gone"
                    rec["final_status"] = "gone"
                    rec["note"] = "account suspended"
                    return rec, resp
                if rec["memorial"]:
                    rec["status"] = "memorial"
                    rec["final_status"] = "memorial"
                    rec["note"] = "account is a memorial for a deceased person"
                    return rec, resp
                if rec["statuses_count"] == 0:
                    rec["status"] = "inactive"
                    rec["final_status"] = "inactive"
                    rec["note"] = "account exists but has 0 posts"
                return rec, resp
        # Account not found in the Mastodon API (404/410), or the server is not Mastodon / blocks the API.
        return None, resp

    def _lookup_webfinger_ap(
        self,
        user: str,
        domain: str,
        original: str,
        _allow_redirect: bool = True,
    ) -> dict[str, Any]:
        wf_query = urllib.parse.urlencode({"resource": f"acct:{user}@{domain}"})
        wf_url = f"https://{domain}/.well-known/webfinger?{wf_query}"
        wf = self.client.get(wf_url, accept="application/jrd+json, application/json", retries=2)

        if wf.status in (404, 410):
            status = "not_found" if wf.status == 404 else "gone"
            rec = self._error_record(original, "account not found in WebFinger/API", wf.status)
            rec["status"] = status
            rec["final_status"] = status
            return rec
        if wf.status is None:
            note = f"network/WebFinger error: {wf.error}"
            rec = self._error_record(original, note, None)
            if wf.error and (
                "nodename nor servname" in wf.error
                or "Name or service not known" in wf.error
                or "No address associated" in wf.error
            ):
                rec["status"] = "not_found"
                rec["final_status"] = "not_found"
                rec["note"] = "domain does not exist (DNS error)"
            return rec
        if wf.status != 200:
            final_host = self._final_host(wf)
            if _allow_redirect and final_host and final_host != domain:
                alt = self._lookup_webfinger_ap(
                    user, final_host, original, _allow_redirect=False
                )
                if alt.get("status") not in ("error", "not_found", "gone"):
                    alt["status"] = "moved"
                    alt["moved_to"] = alt["handle"]
                    alt["note"] = f"instance domain redirect ({domain} -> {final_host})"
                    return alt
            # If the Mastodon API returned 404 but WebFinger returned e.g. 403/429/5xx, the absence is not conclusive.
            return self._error_record(original, f"WebFinger HTTP {wf.status}", wf.status)
        data = json_body(wf)
        if not isinstance(data, dict):
            rec = self._error_record(original, "invalid WebFinger response", 200)
            return rec
        links = data.get("links") if isinstance(data.get("links"), list) else []
        self_link = None
        for link in links:
            if not isinstance(link, dict):
                continue
            if link.get("rel") == "self" and "activity" in str(link.get("type", "")).lower():
                self_link = link.get("href")
                break
        resolved_handle = display_handle(original)
        subject = data.get("subject")
        if isinstance(subject, str) and subject.lower().startswith("acct:"):
            subject_handle = subject[5:]
            if parse_handle(subject_handle):
                resolved_handle = display_handle(subject_handle)
        rec = {
            "input_handle": display_handle(original),
            "handle": resolved_handle,
            "status": "ok",
            "final_handle": resolved_handle,
            "final_status": "ok",
            "display_name": None,
            "url": None,
            "followers_count": None,
            "statuses_count": None,
            "last_status_at": None,
            "moved_to": None,
            "memorial": False,
            "bot": False,
            "note": "WebFinger/ActivityPub",
            "http_status": 200,
        }
        if not self_link:
            rec["note"] = "WebFinger OK (no ActivityPub link)"
            return rec
        actor_resp = self.client.get(self_link, accept=AP_ACCEPT, retries=2)
        if actor_resp.status in (401, 403):
            rec["note"] = f"WebFinger OK; ActivityPub actor unavailable (HTTP {actor_resp.status})"
            return rec
        if actor_resp.status in (404, 410):
            status = "not_found" if actor_resp.status == 404 else "gone"
            rec = self._error_record(original, f"ActivityPub actor HTTP {actor_resp.status}", actor_resp.status)
            rec["status"] = status
            rec["final_status"] = status
            return rec
        if actor_resp.status != 200:
            rec = self._error_record(original, f"ActivityPub actor HTTP {actor_resp.status}", actor_resp.status)
            return rec
        actor = json_body(actor_resp)
        if not isinstance(actor, dict):
            rec["note"] = "WebFinger OK; actor response is not JSON"
            return rec
        if actor.get("suspended") is True or actor.get("isSuspended") is True:
            rec["status"] = "gone"
            rec["final_status"] = "gone"
            rec["note"] = "account suspended (ActivityPub)"
            return rec
        preferred = actor.get("preferredUsername")
        if preferred and not (isinstance(subject, str) and subject.lower().startswith("acct:")):
            actor_host = urllib.parse.urlparse(str(actor.get("id") or self_link)).hostname or domain
            resolved = display_handle(f"@{preferred}@{actor_host}")
            rec["handle"] = resolved
            rec["final_handle"] = resolved
        rec["display_name"] = actor.get("name") or preferred or user
        actor_url = actor.get("url")
        if isinstance(actor_url, str):
            rec["url"] = actor_url
        elif isinstance(actor_url, dict):
            rec["url"] = actor_url.get("href")
        rec["bot"] = actor.get("type") == "Application" or bool(actor.get("bot"))
        moved_url = extract_moved_url(actor)
        if moved_url:
            target_handle = self._handle_from_actor_url(moved_url, domain)
            if target_handle:
                rec["status"] = "moved"
                rec["moved_to"] = target_handle
                rec["note"] = "account moved (movedTo in ActivityPub)"
                return rec
            rec["note"] = f"movedTo points to {moved_url} (could not determine address)"
        return rec

    def _lookup_profile_redirect(
        self,
        user: str,
        domain: str,
        original: str,
    ) -> dict[str, Any] | None:
        profile_url = f"https://{domain}/@{user}"
        resp = self.client.get(
            profile_url, accept="text/html,application/xhtml+xml", retries=1
        )
        if resp.status != 200 or not resp.url:
            return None
        parsed_final = urllib.parse.urlparse(resp.url)
        final_host = (parsed_final.hostname or "").lower()
        if not final_host:
            return None
        path = parsed_final.path.rstrip("/")
        match = re.search(r"/(?:@|users/|u/)([^/]+)$", path)
        final_user = match.group(1).lstrip("@") if match else None
        if not final_user:
            return None
        host_changed = final_host != domain
        user_changed = final_user.lower() != user.lower()
        if not host_changed and not user_changed:
            return None

        target_handle: str | None = None
        # First WebFinger on the new host/username (returns the canonical subject).
        wf_rec = self._lookup_webfinger_ap(
            final_user, final_host, original, _allow_redirect=False
        )
        if wf_rec.get("status") not in ("error", "not_found", "gone"):
            target_handle = wf_rec.get("handle")
        if not target_handle:
            # Fallback: extract @user@domain from the profile page title.
            html = resp.text
            for pattern in (
                r"<title>(.*?)</title>",
                r'property="og:title"\s+content="([^"]+)"',
                r'rel="alternate"[^>]+title="([^"]+)"',
            ):
                m = re.search(pattern, html, re.IGNORECASE | re.DOTALL)
                if m:
                    hm = HANDLE_RE.search(m.group(1))
                    if hm:
                        target_handle = display_handle(f"@{hm.group(1)}@{hm.group(2)}")
                        break
        if not target_handle:
            target_handle = display_handle(f"@{final_user}@{final_host}")
        if handle_key(target_handle) == handle_key(original):
            return None
        rec = self._error_record(
            original,
            f"profile redirect {profile_url} -> {resp.url}",
            resp.status,
        )
        rec["status"] = "moved"
        rec["moved_to"] = target_handle
        rec["final_handle"] = target_handle
        rec["final_status"] = "ok"
        return rec

    def _handle_from_actor_url(self, url: str, fallback_domain: str) -> str | None:
        if url.startswith("/"):
            url = "https://" + fallback_domain + url
        resp = self.client.get(url, accept=AP_ACCEPT, retries=1)
        if resp.status == 200:
            actor = json_body(resp)
            if isinstance(actor, dict) and actor.get("preferredUsername"):
                host = urllib.parse.urlparse(str(actor.get("id") or url)).hostname or fallback_domain
                return display_handle(f"@{actor['preferredUsername']}@{host}")
        host = urllib.parse.urlparse(url).hostname
        path = urllib.parse.urlparse(url).path.rstrip("/")
        match = re.search(r"/(?:@|users/|u/)([^/]+)$", path)
        if host and match and not match.group(1).isdigit():
            return display_handle(f"@{match.group(1)}@{host}")
        return None


def load_lists(root: Path) -> tuple[dict[str, list[str]], dict[str, list[str]], list[str]]:
    lists: dict[str, list[str]] = {}
    row_map: dict[str, list[str]] = defaultdict(list)
    problems: list[str] = []
    for filename in LIST_FILES:
        path = root / filename
        if not path.exists():
            problems.append(f"Missing file {filename}")
            continue
        handles: list[str] = []
        with path.open(newline="", encoding="utf-8-sig") as fh:
            reader = csv.reader(fh)
            for idx, row in enumerate(reader):
                if not row:
                    continue
                raw = row[0].strip()
                if idx == 0 and raw.lower().startswith("account"):
                    continue
                parsed = parse_handle(raw)
                if not parsed:
                    problems.append(f"{filename}: invalid address on line {idx + 1}: {raw!r}")
                    continue
                handle = display_handle(raw)
                handles.append(handle)
                key = handle_key(handle)
                if key:
                    row_map[key].append(filename)
        lists[filename] = handles
    return lists, row_map, problems


def discover_fedidevs(
    client: HttpClient,
    found: dict[str, dict[str, Any]],
    max_pages: int = 3,
) -> None:
    topics: dict[str, list[str]] = defaultdict(list)
    for list_name, cfg in SOURCES.items():
        for topic in cfg.get("fedidevs", []):
            topics[topic].append(list_name)
    hard_cap = 80 if max_pages <= 0 else max_pages

    def crawl_topic(topic: str) -> None:
        seen_topic: set[str] = set()
        for page in range(1, hard_cap + 1):
            url = f"https://fedidevs.com/{topic}/"
            if page > 1:
                url += f"?page={page}"
            resp = client.get(url, accept="text/html,application/xhtml+xml", timeout=25, retries=2)
            if resp.status != 200:
                if page == 1:
                    print(f"  [FediDevs] /{topic}/ -> HTTP {resp.status or resp.error}", file=sys.stderr)
                break
            parser = FediDevsProfileParser()
            try:
                parser.feed(resp.text)
            except Exception:
                pass
            page_handles = parser.handles
            if not page_handles:
                break
            new_handles = {h for h in page_handles if handle_key(h) not in seen_topic}
            if not new_handles:
                break
            seen_topic.update(handle_key(h) for h in page_handles if handle_key(h))
            for handle in new_handles:
                key = handle_key(handle)
                if not key:
                    continue
                entry = found.setdefault(
                    key, {"handle": display_handle(handle), "mentions": []}
                )
                for list_name in topics[topic]:
                    mention = {"list": list_name, "source": url}
                    if mention not in entry["mentions"]:
                        entry["mentions"].append(mention)
            if page % 5 == 0:
                print(f"  [FediDevs] /{topic}/ page {page}, accounts: {len(seen_topic)}", file=sys.stderr)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(crawl_topic, topic): topic for topic in topics}
        for fut in as_completed(futures):
            try:
                fut.result()
            except Exception as exc:
                print(f"  [FediDevs] error {futures[fut]}: {exc}", file=sys.stderr)


def discover_fedi_directory(
    client: HttpClient, found: dict[str, dict[str, Any]]
) -> None:
    slug_lists: dict[str, list[str]] = defaultdict(list)
    for list_name, cfg in SOURCES.items():
        for tag in cfg.get("fedi_tags", []):
            slug_lists[tag].append(list_name)

    tag_ids: dict[str, int] = {}
    for slug in slug_lists:
        url = (
            "https://fedi.directory/wp-json/wp/v2/tags?"
            + urllib.parse.urlencode({"slug": slug, "_fields": "id,slug"})
        )
        resp = client.get(url, accept="application/json", timeout=25, retries=2)
        data = json_body(resp)
        if resp.status == 200 and isinstance(data, list) and data:
            tag_ids[slug] = int(data[0]["id"])
        else:
            print(f"  [Fedi.Directory] missing tag /{slug}/ (HTTP {resp.status or resp.error})", file=sys.stderr)
        time.sleep(0.1)

    for slug, tag_id in tag_ids.items():
        page = 1
        while page <= 10:
            query = urllib.parse.urlencode(
                {
                    "tags": tag_id,
                    "per_page": 100,
                    "page": page,
                    "_fields": "content,link,title",
                }
            )
            api_url = f"https://fedi.directory/wp-json/wp/v2/posts?{query}"
            resp = client.get(api_url, accept="application/json", timeout=25, retries=2)
            if resp.status != 200:
                break
            posts = json_body(resp)
            if not isinstance(posts, list) or not posts:
                break
            for post in posts:
                content = ""
                if isinstance(post, dict):
                    content_obj = post.get("content")
                    if isinstance(content_obj, dict):
                        content = str(content_obj.get("rendered", ""))
                for match in HANDLE_RE.finditer(content):
                    handle = display_handle(f"@{match.group(1)}@{match.group(2)}")
                    key = handle_key(handle)
                    if not key:
                        continue
                    entry = found.setdefault(key, {"handle": handle, "mentions": []})
                    for list_name in slug_lists[slug]:
                        mention = {
                            "list": list_name,
                            "source": f"https://fedi.directory/tag/{slug}/",
                        }
                        if mention not in entry["mentions"]:
                            entry["mentions"].append(mention)
            if len(posts) < 100:
                break
            page += 1


def discover_sources(
    client: HttpClient, fedidevs_pages: int = 3
) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    print(
        f"Step 3/4: fetching public directories (FediDevs: first {fedidevs_pages or 80} pages per topic, Fedi.Directory)...",
        file=sys.stderr,
    )
    discover_fedidevs(client, found, max_pages=fedidevs_pages)
    print(f"  FediDevs: found {len(found)} unique accounts", file=sys.stderr)
    discover_fedi_directory(client, found)
    print(f"  After both directories: {len(found)} unique accounts", file=sys.stderr)
    return found


def fmt_int(value: Any) -> str:
    return "?" if value is None else f"{value:,}".replace(",", " ")


def summarize_for_report(
    lists: dict[str, list[str]],
    row_map: dict[str, list[str]],
    results: dict[str, dict[str, Any]],
    candidates_by_list: dict[str, list[dict[str, Any]]],
    discovered_count: int,
    problems: list[str],
) -> dict[str, Any]:
    moved: list[dict[str, Any]] = []
    dead: list[dict[str, Any]] = []
    inactive: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    seen_records: set[tuple[str, str]] = set()
    for list_name, handles in lists.items():
        for handle in handles:
            key = handle_key(handle)
            if not key:
                continue
            rec = results.get(key)
            if not rec:
                continue
            status = rec.get("status")
            item = {
                "list": list_name,
                "handle": handle,
                "status": status,
                "final_handle": rec.get("final_handle"),
                "final_status": rec.get("final_status"),
                "moved_to": rec.get("moved_to"),
                "note": rec.get("note"),
                "http_status": rec.get("http_status"),
                "followers_count": rec.get("followers_count"),
                "statuses_count": rec.get("statuses_count"),
                "last_status_at": rec.get("last_status_at"),
                "url": rec.get("url"),
                "display_name": rec.get("display_name"),
            }
            sig = (list_name, key)
            if sig in seen_records:
                continue
            seen_records.add(sig)
            if status == "moved":
                target_key = handle_key(rec.get("final_handle") or rec.get("moved_to") or "")
                item["target_in_lists"] = sorted(set(row_map.get(target_key or "", [])))
                moved.append(item)
            elif status in ("not_found", "gone"):
                dead.append(item)
            elif status in ("inactive", "memorial"):
                inactive.append(item)
            elif status == "error":
                errors.append(item)

    per_list: dict[str, dict[str, Any]] = {}
    for list_name, handles in lists.items():
        keys = [handle_key(h) for h in handles if handle_key(h)]
        counts = Counter()
        for key in keys:
            rec = results.get(key or "")
            counts[(rec or {}).get("status", "error")] += 1
        per_list[list_name] = {
            "rows": len(handles),
            "unique": len(set(keys)),
            "status_counts": dict(counts),
            "new_candidates_active": len(candidates_by_list.get(list_name, [])),
        }
    return {
        "moved": moved,
        "dead": dead,
        "inactive": inactive,
        "errors": errors,
        "per_list": per_list,
        "problems": problems,
        "discovered_handles": discovered_count,
    }


def write_reports(
    report_path: Path,
    json_path: Path,
    generated_at: str,
    summary: dict[str, Any],
    results: dict[str, dict[str, Any]],
    candidates_by_list: dict[str, list[dict[str, Any]]],
) -> None:
    report_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_payload = {
        "generated_at": generated_at,
        "summary": summary,
        "unique_accounts_checked": len(results),
        "accounts": results,
        "new_candidates": candidates_by_list,
    }
    json_path.write_text(
        json.dumps(json_payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    lines: list[str] = []
    lines.append("# Mastodon list verification report")
    lines.append("")
    lines.append(f"Generated: {generated_at}")
    lines.append("")
    lines.append("## Summary")
    lines.append("")
    lines.append(f"- Unique accounts in CSV files: **{len(results)}**")
    lines.append(f"- Accounts in public directories (before filtering): **{summary['discovered_handles']}**")
    lines.append(f"- Moved accounts: **{len(summary['moved'])}** entries")
    lines.append(f"- Dead / missing / deleted: **{len(summary['dead'])}** entries")
    lines.append(f"- No posts or memorial: **{len(summary['inactive'])}** entries")
    lines.append(f"- Verification errors: **{len(summary['errors'])}** entries")
    lines.append("")
    lines.append("| File | Rows | Unique | OK | Moved | No posts | Dead | Errors | New active candidates |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for list_name, info in summary["per_list"].items():
        c = info["status_counts"]
        lines.append(
            f"| {list_name} | {info['rows']} | {info['unique']} | {c.get('ok', 0)} | "
            f"{c.get('moved', 0)} | {c.get('inactive', 0) + c.get('memorial', 0)} | "
            f"{c.get('not_found', 0) + c.get('gone', 0)} | {c.get('error', 0)} | "
            f"{info['new_candidates_active']} |"
        )
    lines.append("")

    if summary["problems"]:
        lines.append("## CSV file problems")
        lines.append("")
        for problem in summary["problems"]:
            lines.append(f"- {problem}")
        lines.append("")

    lines.append("## Moved accounts (old -> new)")
    lines.append("")
    if not summary["moved"]:
        lines.append("No redirects detected.")
    else:
        lines.append("| List | Old account | New account (final) | Target status | Target already on a list? | Source / note |")
        lines.append("|---|---|---|---|---|---|")
        for item in summary["moved"]:
            target_in = ", ".join(item.get("target_in_lists") or []) or "no"
            note = item.get("note") or ""
            lines.append(
                f"| {item['list']} | {item['handle']} | {item.get('final_handle') or item.get('moved_to')} | "
                f"{STATUS_LABELS.get(item.get('final_status') or '', item.get('final_status') or '?')} | {target_in} | {note} |"
            )
    lines.append("")

    lines.append("## Dead / missing / deleted accounts")
    lines.append("")
    if not summary["dead"]:
        lines.append("No dead accounts detected.")
    else:
        lines.append("| List | Account | Status | HTTP | Note |")
        lines.append("|---|---|---|---|---|")
        for item in summary["dead"]:
            lines.append(
                f"| {item['list']} | {item['handle']} | {STATUS_LABELS.get(item['status'], item['status'])} | "
                f"{item.get('http_status') if item.get('http_status') is not None else '?'} | {item.get('note') or ''} |"
            )
    lines.append("")

    lines.append("## Accounts with no posts / memorial")
    lines.append("")
    if not summary["inactive"]:
        lines.append("None.")
    else:
        lines.append("| List | Account | Status | Posts | Note |")
        lines.append("|---|---|---|---:|---|")
        for item in summary["inactive"]:
            lines.append(
                f"| {item['list']} | {item['handle']} | {STATUS_LABELS.get(item['status'], item['status'])} | "
                f"{fmt_int(item.get('statuses_count'))} | {item.get('note') or ''} |"
            )
    lines.append("")

    lines.append("## Verification errors")
    lines.append("")
    if not summary["errors"]:
        lines.append("None.")
    else:
        lines.append("| List | Account | HTTP | Note |")
        lines.append("|---|---|---|---|")
        for item in summary["errors"]:
            lines.append(
                f"| {item['list']} | {item['handle']} | "
                f"{item.get('http_status') if item.get('http_status') is not None else '?'} | {item.get('note') or ''} |"
            )
    lines.append("")

    lines.append("## New active accounts from public directories")
    lines.append("")
    lines.append(
        "Candidates are not present in any CSV file and were verified as existing and active accounts. "
        "The full list with sources is in the JSON report."
    )
    lines.append("")
    for list_name in LIST_FILES:
        candidates = candidates_by_list.get(list_name, [])
        lines.append(f"### {list_name} ({len(candidates)})")
        lines.append("")
        if not candidates:
            lines.append("No new candidates.")
            lines.append("")
            continue
        lines.append("| Account | Followers | Posts | Last post | Sources | Note |")
        lines.append("|---|---:|---:|---|---|---|")
        for cand in candidates:
            sources = ", ".join(cand.get("sources", [])[:3])
            note = ""
            if cand.get("original_handle"):
                note = f"redirected from {cand['original_handle']}"
            lines.append(
                f"| {cand['handle']} | {fmt_int(cand.get('followers_count'))} | "
                f"{fmt_int(cand.get('statuses_count'))} | {cand.get('last_status_at') or '?'} | "
                f"{sources} | {note} |"
            )
        lines.append("")

    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workers", type=int, default=16, help="number of parallel HTTP workers (default: 16)")
    parser.add_argument("--host-delay", type=float, default=0.18, help="minimum delay between requests to the same host in seconds")
    parser.add_argument("--timeout", type=float, default=12.0, help="timeout for a single HTTP request in seconds")
    parser.add_argument("--no-discover", action="store_true", help="skip new-account discovery in public directories")
    parser.add_argument(
        "--fedidevs-pages",
        type=int,
        default=3,
        help="number of initial pages to fetch per FediDevs topic (0 = all, default: 3; pages are sorted by most followed accounts)",
    )
    parser.add_argument("--report", type=Path, default=ROOT / "mastodon_report.md", help="path to the Markdown report")
    parser.add_argument("--json", type=Path, default=ROOT / "mastodon_report.json", help="path to the JSON report")
    parser.add_argument("--root", type=Path, default=ROOT, help="directory containing the CSV files (default: script directory)")
    args = parser.parse_args()

    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    client = HttpClient(timeout=args.timeout, host_delay=args.host_delay)
    checker = Checker(client)

    print("Step 1/4: loading CSV lists...", file=sys.stderr)
    lists, row_map, problems = load_lists(args.root)
    existing_keys = set(row_map)
    print(f"  files: {len(lists)}, rows: {sum(len(v) for v in lists.values())}, unique accounts: {len(existing_keys)}", file=sys.stderr)

    print(f"Step 2/4: verifying {len(existing_keys)} unique accounts...", file=sys.stderr)
    results: dict[str, dict[str, Any]] = {}
    done = 0
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = {pool.submit(checker.check, key): key for key in sorted(existing_keys)}
        for fut in as_completed(futures):
            key = futures[fut]
            try:
                results[key] = fut.result()
            except Exception as exc:
                results[key] = checker._error_record(key, f"exception: {exc}")
            done += 1
            if done % 100 == 0 or done == len(existing_keys):
                print(f"  verified {done}/{len(existing_keys)}", file=sys.stderr)

    candidates_by_list: dict[str, list[dict[str, Any]]] = {name: [] for name in LIST_FILES}
    discovered_count = 0
    if not args.no_discover:
        found = discover_sources(client, fedidevs_pages=args.fedidevs_pages)
        discovered_count = len(found)
        new_entries = {
            key: entry for key, entry in found.items() if key not in existing_keys
        }
        print(
            f"Step 4/4: verifying {len(new_entries)} new candidates from directories...",
            file=sys.stderr,
        )
        candidate_results: dict[str, dict[str, Any]] = {}
        done = 0
        if new_entries:
            with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
                futures = {
                    pool.submit(checker.check, entry["handle"]): key
                    for key, entry in new_entries.items()
                }
                for fut in as_completed(futures):
                    key = futures[fut]
                    try:
                        candidate_results[key] = fut.result()
                    except Exception as exc:
                        candidate_results[key] = checker._error_record(key, f"exception: {exc}")
                    done += 1
                    if done % 100 == 0 or done == len(new_entries):
                        print(f"  verified candidates {done}/{len(new_entries)}", file=sys.stderr)

        for key, entry in new_entries.items():
            rec = candidate_results.get(key)
            if not rec:
                continue
            if rec.get("status") not in ("ok", "moved"):
                continue
            final_status = rec.get("final_status") or rec.get("status")
            if final_status != "ok":
                continue
            final_handle = rec.get("final_handle") or rec.get("handle")
            final_key = handle_key(final_handle or "")
            if not final_key or final_key in existing_keys:
                continue
            # Skip accounts that are already on a list after a move.
            original_handle = rec.get("handle") if rec.get("status") == "moved" else None
            for list_name in LIST_FILES:
                sources = sorted(
                    {
                        mention["source"]
                        for mention in entry["mentions"]
                        if mention["list"] == list_name
                    }
                )
                if not sources:
                    continue
                candidates_by_list[list_name].append(
                    {
                        "handle": display_handle(final_handle),
                        "followers_count": rec.get("target_followers_count")
                        if rec.get("status") == "moved"
                        else rec.get("followers_count"),
                        "statuses_count": rec.get("target_statuses_count")
                        if rec.get("status") == "moved"
                        else rec.get("statuses_count"),
                        "last_status_at": rec.get("target_last_status_at")
                        if rec.get("status") == "moved"
                        else rec.get("last_status_at"),
                        "display_name": rec.get("target_display_name")
                        if rec.get("status") == "moved"
                        else rec.get("display_name"),
                        "url": rec.get("url"),
                        "bot": rec.get("bot", False),
                        "sources": sources,
                        "original_handle": original_handle,
                    }
                )
        for list_name in LIST_FILES:
            # Deduplicate by final account and sort by largest follower count.
            dedup: dict[str, dict[str, Any]] = {}
            for cand in candidates_by_list[list_name]:
                ck = handle_key(cand["handle"])
                if not ck:
                    continue
                if ck in dedup:
                    merged = sorted(set(dedup[ck]["sources"]) | set(cand["sources"]))
                    dedup[ck]["sources"] = merged
                else:
                    dedup[ck] = cand
            candidates_by_list[list_name] = sorted(
                dedup.values(),
                key=lambda c: (c.get("followers_count") or -1, c["handle"].lower()),
                reverse=True,
            )
    else:
        print("Step 3/4 and 4/4: skipped new-account discovery (--no-discover)", file=sys.stderr)

    summary = summarize_for_report(
        lists, row_map, results, candidates_by_list, discovered_count, problems
    )
    write_reports(
        args.report,
        args.json,
        generated_at,
        summary,
        results,
        candidates_by_list,
    )

    print("", file=sys.stderr)
    print("=== SUMMARY ===", file=sys.stderr)
    static_counts = Counter(
        (rec.get("status") or "error") for rec in results.values()
    )
    print(
        "Unique accounts: "
        + ", ".join(f"{STATUS_LABELS.get(k, k)}={v}" for k, v in sorted(static_counts.items())),
        file=sys.stderr,
    )
    print(f"Moved entries: {len(summary['moved'])}", file=sys.stderr)
    for item in summary["moved"][:40]:
        print(
            f"  [{item['list']}] {item['handle']} -> {item.get('final_handle') or item.get('moved_to')} "
            f"({item.get('final_status')}; target on a list: {', '.join(item.get('target_in_lists') or []) or 'no'})",
            file=sys.stderr,
        )
    if len(summary["moved"]) > 40:
        print(f"  ... and {len(summary['moved']) - 40} more in the report", file=sys.stderr)
    print(f"Dead entries: {len(summary['dead'])}, errors: {len(summary['errors'])}, no posts/memorial: {len(summary['inactive'])}", file=sys.stderr)
    if not args.no_discover:
        total_new = sum(len(v) for v in candidates_by_list.values())
        print("New active candidates (including repeats across lists):", file=sys.stderr)
        for list_name in LIST_FILES:
            cands = candidates_by_list[list_name]
            print(f"  {list_name}: {len(cands)}", file=sys.stderr)
            for cand in cands[:8]:
                print(f"    {cand['handle']} ({fmt_int(cand.get('followers_count'))} followers)", file=sys.stderr)
        print(f"Total candidates: {total_new}", file=sys.stderr)
    print(f"Markdown report: {args.report}", file=sys.stderr)
    print(f"JSON report: {args.json}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

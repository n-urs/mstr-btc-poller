#!/usr/bin/env python3
"""
SK hynix DART/KIND filing watcher — ADS/ADR issuance question.

Polls DART's per-company RSS (no API key needed) for new SK hynix
disclosures, fetches the full filing text from DART's viewer, scans it for
ADS/ADR/overseas-listing/new-share language, and asks an LLM ONE question:
does this filing say anything about an ADS (American Depositary Share)
issuance / ADR program change — and if so, what exactly?

DART mirrors KRX/KIND exchange disclosures for listed companies, so the
single RSS covers both systems.

Who gets what (owner's rule, 2026-11-28):
- The channel (TELEGRAM_CHANNEL_ID) gets the alerts, and ONLY for a filing
  where a model finds ADS/ADR information, once that model has answered: the
  filing header, then the verdict. A filing with no ADS/ADR information
  produces no message anywhere; it is only logged.
- Nothing is sent when a filing merely appears, and the keyword scan is
  logged, not sent.
- The owner's private chat gets technical notices only (a filing no model
  could judge, a failed channel post, feed health). Never the channel.
- With no channel configured, the alerts go to the owner's chat instead.

Derived from spcx_capex_poller.py. Separate state file, no getUpdates, no
subscribers, no broadcast — safe to run beside the MSTR poller (different
host: dart.fss.or.kr, so no SEC rate budget is consumed).
"""

from __future__ import annotations

import argparse
import html as _html
import json
import logging
import os
import re
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Optional

import requests
from urllib3.exceptions import NewConnectionError

# ----------------------------------------------------------------------------
# Config
# ----------------------------------------------------------------------------

DART_CORP_CODE = "00164779"  # SK hynix Inc. (유가 000660) — validated at startup
RSS_URL = "https://dart.fss.or.kr/api/companyRSS.xml?crpCd={corp}"
VIEWER_MAIN = "https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}"
VIEWER_PART = "https://dart.fss.or.kr/report/viewer.do"

DEFAULT_INTERVAL = 5.0  # RSS poll period (s). Lower it only around 08:00 KST.
REQUEST_TIMEOUT = 15   # startup validation
RSS_TIMEOUT = 4        # the 1s-cadence RSS poll: a 15s timeout was a 15s blind spot
# Filing-content fetches. DART leaves about 1 request in 350 hanging (200+ RSS polls a
# day time out). One 15s try and then giving up lost a whole filing on 2026-11-27, so:
# short read timeouts that grow, and every retry on a NEW connection.
FETCH_CONNECT_TIMEOUT = 3
FETCH_READ_TIMEOUTS = (4, 6, 10, 15)
# Telegram sends. The system tries Telegram's IPv6 address first, and from the VPS that
# address leaves about 1 connection in 12 hanging (6 of 75 on 2026-11-27); the IPv4
# address never hung (0 of 75). A hang used to hold a message back for 15s. So: IPv4.
TELEGRAM_TIMEOUT = (4, 15)  # connect, read
STATE_FILE = Path(os.environ.get("SKH_STATE_FILE") or Path.home() / ".skhynix_dart_poller_state.json")
DRY_RUN = False  # --dry-run: every Telegram message is logged instead of sent
CONFIG_FILENAME = "config.env"
MAX_LLM_CHARS = 60000
MAX_PARTS = 12  # viewer sections fetched per filing


def load_config_env() -> dict:
    for base in (Path(__file__).resolve().parent, Path.cwd()):
        p = base / CONFIG_FILENAME
        if p.exists():
            cfg = {}
            for line in p.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, _, v = line.partition("=")
                v = v.strip().strip('"').strip("'")
                if v:
                    cfg[k.strip()] = v
            return cfg
    return {}


def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            logging.warning("Could not parse state file; starting fresh.")
    return {"seen_rcp": []}


def save_state(state: dict) -> None:
    try:
        STATE_FILE.write_text(json.dumps(state, indent=2, ensure_ascii=False),
                              encoding="utf-8")
    except Exception as e:
        logging.warning(f"Could not save state: {e}")


# ----------------------------------------------------------------------------
# DART access (key-free)
# ----------------------------------------------------------------------------


def make_session(ua: str) -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": ua, "Accept-Language": "ko,en;q=0.8"})
    return s


class FeedError(requests.RequestException):
    """DART answered, but not with the feed."""


def fetch_rss(session, corp: str):
    """Yield (rcp_no, title, pub_utc_iso) newest first.

    When DART is in trouble it redirects the feed to its error page, which arrives with
    HTTP 200. That is NOT a good poll: on 2026-12-02 it was counted as one, so the
    watcher reported "recovered" every time the error page loaded."""
    r = session.get(RSS_URL.format(corp=corp), timeout=RSS_TIMEOUT)
    r.raise_for_status()
    r.encoding = "utf-8"
    if not re.search(r"<(rss|channel)\b", r.text, re.I):
        raise FeedError("DART answered with a page that is not the feed (" + r.url.split("?")[0] + ")")
    out = []
    for item in re.findall(r"<item>(.*?)</item>", r.text, re.S):
        t = re.search(r"<title>(.*?)</title>", item, re.S)
        l = re.search(r"<link>(.*?)</link>", item, re.S)
        d = re.search(r"<pubDate>(.*?)</pubDate>", item, re.S)
        rcp = re.search(r"rcpNo=(\d+)", l.group(1)) if l else None
        if not rcp:
            continue
        title = _html.unescape(t.group(1).strip()) if t else "?"
        title = re.sub(r"^\(유가\)SK하이닉스\s*-\s*", "", title)
        pub = ""
        if d:
            try:
                pub = parsedate_to_datetime(d.group(1).strip()).strftime("%Y-%m-%d %H:%M UTC")
            except Exception:
                pub = d.group(1).strip()
        out.append((rcp.group(1), title, pub))
    return out


def _decode(resp) -> str:
    """DART-native pages are UTF-8; KIND-origin viewer pages are CP949."""
    raw = resp.content
    try:
        txt = raw.decode("utf-8")
        if txt.count("�") < 5:
            return txt
    except UnicodeDecodeError:
        pass
    for enc in ("cp949", "euc-kr"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _strip(html_text: str) -> str:
    t = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", html_text, flags=re.S | re.I)
    t = re.sub(r"<[^>]+>", " ", t)
    t = _html.unescape(t).replace("\xa0", " ")
    return re.sub(r"\s+", " ", t).strip()


def get_retry(session, url: str, params=None):
    """GET for filing content. The first try uses the warm session; each retry opens
    a new connection, because a hung request usually means a dead one. Network
    errors and 5xx are retried, anything else is returned to the caller."""
    last = None
    for attempt, read_timeout in enumerate(FETCH_READ_TIMEOUTS, 1):
        timeout = (FETCH_CONNECT_TIMEOUT, read_timeout)
        try:
            if attempt == 1:
                r = session.get(url, params=params, timeout=timeout)
            else:
                r = requests.get(url, params=params, timeout=timeout, cookies=session.cookies,
                                 headers={**session.headers, "Connection": "close"})
            if r.status_code < 500:
                return r
            last = requests.HTTPError(f"HTTP {r.status_code}", response=r)
        except requests.RequestException as e:
            last = e
        more = attempt < len(FETCH_READ_TIMEOUTS)
        logging.warning(f"DART content fetch try {attempt}/{len(FETCH_READ_TIMEOUTS)} failed "
                        f"({type(last).__name__}, read timeout {read_timeout}s); "
                        + ("retrying on a new connection" if more else "giving up"))
        if more:
            time.sleep(0.2)
    raise last


def fetch_filing_text(session, rcp: str):
    """Full text of a DART filing via the viewer: main.do exposes the table of
    contents as JS vars (dcmNo/eleId/offset/length per section); viewer.do
    returns each section's HTML."""
    main = get_retry(session, VIEWER_MAIN.format(rcp=rcp))
    main.raise_for_status()
    main_text = _decode(main)
    # Group node vars into sections.
    nodes, cur = [], {}
    for key, val in re.findall(r"node\d+\['(\w+)'\]\s*=\s*\"([^\"]*)\"", main_text):
        if key == "text" and cur:
            nodes.append(cur)
            cur = {}
        cur[key] = val
    if cur:
        nodes.append(cur)
    # KIND/KRX-origin filings (rcpNo ...8xxxxx) expose no section table — the
    # only handle is the dcmNo on the PDF-download button; the whole document
    # is served with eleId=0 & dtd=HTML (CP949-encoded).
    if not nodes:
        pdf = re.search(r"openPdfDownload\('\d+',\s*'(\d+)'\)", main_text)
        if pdf:
            nodes = [{"text": "", "dcmNo": pdf.group(1), "eleId": "0",
                      "offset": "0", "length": "0", "dtd": "HTML"}]
    parts, seen = [], set()
    for n in nodes:
        sig = (n.get("dcmNo"), n.get("eleId"), n.get("offset"))
        if not n.get("dcmNo") or sig in seen:
            continue
        seen.add(sig)
        try:
            v = get_retry(session, VIEWER_PART, params={
                "rcpNo": rcp, "dcmNo": n["dcmNo"], "eleId": n.get("eleId", "0"),
                "offset": n.get("offset", "0"), "length": n.get("length", "0"),
                "dtd": n.get("dtd", "dart3.xsd")})
            txt = _strip(_decode(v))
            if txt:
                parts.append(f"[{n.get('text', '')}] {txt}")
        except Exception as e:
            logging.warning(f"viewer part failed for {rcp}: {e}")
        if len(parts) >= MAX_PARTS:
            break
        time.sleep(0.15)
    return "\n\n".join(parts)


def validate_corp(session, corp: str) -> None:
    """Stops the program only when DART serves a feed and it is not SK hynix's. When DART
    cannot be read at startup (outage, error page) the watcher carries on and the polling
    loop keeps trying: exiting here would only make systemd restart it every 5s."""
    try:
        r = session.get(RSS_URL.format(corp=corp), timeout=REQUEST_TIMEOUT)
        r.encoding = "utf-8"
        m = re.search(r"<channel>\s*<title>(.*?)</title>", r.text, re.S)
    except requests.RequestException as e:
        logging.warning(f"DART feed could not be read at startup ({type(e).__name__}); not validated, carrying on.")
        return
    if not m:
        logging.warning(f"DART did not serve the feed at startup (HTTP {r.status_code}, "
                        f"{r.url.split('?')[0]}); not validated, carrying on.")
        return
    name = _html.unescape(m.group(1))
    if "하이닉스" not in name and "hynix" not in name.lower():
        raise SystemExit(f"DART corp code {corp} is not SK hynix (feed title: {name!r})")
    logging.info(f"DART feed validated: {name}")


# ----------------------------------------------------------------------------
# KIND (KRX) — second, racing feed. Bloomberg's edge over our DART-only poll
# was DART's mirroring lag; KIND is the origin system for exchange filings.
# Its "today's disclosures" POST ignores the issuer filter, so we pull the
# KOSPI list (newest first) and pick SK hynix rows client-side.
# ----------------------------------------------------------------------------

KIND_URL = "https://kind.krx.co.kr/disclosure/todaydisclosure.do"
KIND_TIMEOUT = 4
KIND_ROW_RE = re.compile(
    r"<td class=\"first txc\">(\d{2}:\d{2})</td>.*?title='([^']*)'.*?"
    r"openDisclsViewer\('(\d+)',''\)\"?\s*title='([^']*)'",
    re.S,
)


def norm_title(t: str) -> str:
    t = _html.unescape(t)
    t = re.sub(r"^\(유가\)SK하이닉스\s*-\s*", "", t)
    return re.sub(r"\s+", "", t).strip()


def fetch_kind(session, kst_date: str):
    """Yield (acptno, hhmm, title) for SK hynix rows on KIND today, newest first."""
    r = session.post(KIND_URL, timeout=KIND_TIMEOUT, data={
        "method": "searchTodayDisclosureSub", "currentPageSize": "100",
        "pageIndex": "1", "orderMode": "0", "orderStat": "D",
        "forward": "todaydisclosure_sub", "chose": "S", "todayFlag": "Y",
        "selDate": kst_date, "marketType": "1"},
        headers={"Referer": KIND_URL})
    r.raise_for_status()
    out = []
    for hhmm, company, acptno, title in KIND_ROW_RE.findall(r.text):
        if "하이닉스" in company:
            out.append((acptno, hhmm, _html.unescape(title).strip()))
    return out


def kst_today() -> str:
    import datetime as _dt
    return (_dt.datetime.now(_dt.timezone.utc) + _dt.timedelta(hours=9)).strftime("%Y-%m-%d")


# ----------------------------------------------------------------------------
# ADS / ADR keyword layer (instant, regex)
# ----------------------------------------------------------------------------

ADS_RE = re.compile(
    r"\bADS\b|\bADSs\b|\bADR\b|\bADRs\b|American\s+Depositary|Depositary\s+(?:Share|Receipt)"
    r"|주식예탁증서|예탁증서|미국예탁|해외증권시장|해외\s*상장|해외증권"
    r"|유상증자|신주\s*발행|신주\s*(?:의\s*)?배정|전환\s*(?:한도|비율)|conversion\s+(?:cap|limit|ratio)"
    r"|뉴욕증권거래소|New\s+York\s+Stock\s+Exchange|NYSE|나스닥|Nasdaq",
    re.IGNORECASE,
)


def scan_ads(text: str):
    hits, seen = [], set()
    for m in ADS_RE.finditer(text):
        term = m.group(0)
        if term.lower() in seen:
            continue
        seen.add(term.lower())
        s = max(0, m.start() - 70)
        e = min(len(text), m.end() + 90)
        hits.append((term, text[s:e].strip()))
        if len(hits) >= 6:
            break
    return hits


def format_filing_alert(rcp, title, pub, hits) -> str:
    lines = [f"🇰🇷 SK hynix DART filing — {title}",
             f"{pub}  |  rcpNo {rcp}", ""]
    if hits:
        lines.append(f"🔎 ADS/ADR-related terms found ({len(hits)}):")
        for term, ctx in hits:
            lines.append(f"• {term}")
            lines.append(f"   “…{ctx}…”")
    else:
        lines.append("No ADS/ADR/overseas-listing/new-share keywords found by regex.")
    lines.append("")
    lines.append(f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}")
    return "\n".join(lines)


# ----------------------------------------------------------------------------
# Telegram — OWNER ONLY
# ----------------------------------------------------------------------------


def redact(s) -> str:
    """requests puts the request URL, bot token included, into its error text."""
    return re.sub(r"bot\d+:[A-Za-z0-9_-]+", "bot<token>", str(s))


class _IPv4Adapter(requests.adapters.HTTPAdapter):
    """Binding the source to an IPv4 address makes the connection go over IPv4."""
    def init_poolmanager(self, *args, **kwargs):
        kwargs["source_address"] = ("0.0.0.0", 0)
        return super().init_poolmanager(*args, **kwargs)


def _never_connected(e: Exception) -> bool:
    """True when no connection was made, so sending again cannot make a duplicate."""
    if isinstance(e, requests.exceptions.ConnectTimeout):
        return True
    reason = getattr(e.args[0], "reason", None) if e.args else None
    return isinstance(reason, NewConnectionError)


def telegram_post(url: str, data: dict):
    """Over IPv4. Only if no IPv4 connection can be made: once more in the system's own order."""
    try:
        with requests.Session() as s:
            s.mount("https://", _IPv4Adapter())
            return s.post(url, data=data, timeout=TELEGRAM_TIMEOUT)
    except requests.RequestException as e:
        if not _never_connected(e):
            raise
        logging.warning(f"Telegram: no IPv4 connection ({type(e).__name__}); trying the system default order")
        return requests.post(url, data=data, timeout=TELEGRAM_TIMEOUT)


def telegram_send(token: str, chat_id: str, text: str) -> None:
    if DRY_RUN:
        logging.info(f"[dry-run] to chat {chat_id}:\n{text}")
        return
    r = telegram_post(f"https://api.telegram.org/bot{token}/sendMessage",
                      {"chat_id": chat_id, "text": text[:4096], "disable_web_page_preview": True})
    if r.status_code >= 400:
        try:
            why = r.json().get("description", "")
        except Exception:
            why = ""
        raise RuntimeError(f"Telegram HTTP {r.status_code}: {why}")


def notify_owner(token, chat_id, text) -> None:
    if not token or not chat_id:
        return
    try:
        telegram_send(token, chat_id, text)
    except Exception as e:
        logging.warning(f"Telegram send failed: {redact(e)}")


# ----------------------------------------------------------------------------
# LLM — the one question
# ----------------------------------------------------------------------------

GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"

LLM_SYSTEM_PROMPT = """You are a bilingual (Korean/English) securities-disclosure analyst.
You will be given the text of an SK hynix (SK하이닉스) regulatory filing from
Korea's DART/KIND system, usually in Korean.

Answer ONE question precisely: does this filing contain ANY information about
an ADS / ADR share issuance or the company's American Depositary Share
program? That includes: a decision or plan to issue new shares for ADSs
(유상증자, 신주 발행, 해외증권시장 주권등 상장 결정), listing or registration of
ADSs on a US exchange (NYSE/Nasdaq, 뉴욕증권거래소), changes to the ADS
conversion cap / depositary conversion limit (전환 한도), the size, price,
timing or use of proceeds of an ADS offering, or a board resolution, inquiry
response, or rumor clarification (풍문또는보도에대한해명) that discusses ADS/ADR
plans — including statements that NO decision has been made.

Rules:
- If present: report exactly what the filing says, in English, quoting key
  figures verbatim (share counts, KRW/USD amounts, dates, ratios, exchange
  names) and distinguishing DECIDED vs UNDER REVIEW vs DENIED/NO PLAN.
- If absent: say so plainly. Do not infer from the filing type.
- Also give a one-line English summary of what the filing is about overall.

Respond with ONLY a JSON object:
  - filing_summary: str (one line, English: what this filing is)
  - ads_info_present: boolean
  - ads_status: "decided" | "under_review" | "denied_or_no_plan" | "mentioned_other" | null
  - ads_summary: str — EXACTLY TWO LINES (separated by "\\n"), English, about the
    ADS/ADR issuance specifically. Line 1: whether the filing contains any
    ADS/ADR issuance information and its status (decided / under review /
    denied / not mentioned). Line 2: if present, the key facts with verbatim
    figures (shares, amounts, ratio, exchange, dates); if absent, state
    explicitly that there is no ADS/ADR, overseas-listing or new-share content
    and what the filing covers instead. Never leave either line empty.
  - ads_details: str or null (English, verbatim figures, up to 4 sentences)
  - confidence: "low" | "medium" | "high"
"""


def build_llm_input(text: str) -> str:
    if len(text) <= MAX_LLM_CHARS:
        return text
    head = text[:15000]
    spans = []
    for m in ADS_RE.finditer(text):
        s, e = max(0, m.start() - 1500), min(len(text), m.end() + 2500)
        if spans and s <= spans[-1][1]:
            spans[-1] = (spans[-1][0], e)
        else:
            spans.append((s, e))
    budget = MAX_LLM_CHARS - len(head) - 200
    windows = []
    for s, e in spans:
        if budget - (e - s) < 0:
            break
        windows.append(text[s:e])
        budget -= (e - s)
    return head + "\n[...truncated; keyword-relevant sections follow...]\n" + "\n[...]\n".join(windows)


def analyze_with_llm(text: str, title: str, api_key: str, model: str,
                     timeout: float = 45.0) -> Optional[dict]:
    if not api_key:
        return None
    body = {
        "model": model,
        "messages": [
            {"role": "system", "content": LLM_SYSTEM_PROMPT},
            {"role": "user", "content": f"Filing title: {title}\n\nFiling text:\n\n{build_llm_input(text)}"},
        ],
        "temperature": 0.0,
        "max_tokens": 2000,
        "response_format": {"type": "json_object"},
    }
    if "gpt-oss" in model:
        body["reasoning_effort"] = "low"
    try:
        r = requests.post(GROQ_API_URL,
                          headers={"Authorization": f"Bearer {api_key}",
                                   "Content-Type": "application/json"},
                          json=body, timeout=timeout)
        r.raise_for_status()
        parsed = json.loads(r.json()["choices"][0]["message"]["content"])
        return parsed if isinstance(parsed, dict) else None
    except Exception as e:
        logging.warning(f"LLM call failed: {e}")
        return None


OPENAI_API_URL = "https://api.openai.com/v1/chat/completions"


def analyze_with_openai(text: str, title: str, api_key: str, model: str,
                        reasoning_effort: str = "low", extra_json: str = "",
                        timeout: float = 45.0):
    """Second, independent opinion from OpenAI. Same prompt and JSON schema as
    the Groq pass. Model / effort / extra body fields come from config so the
    exact strings can be corrected without a code change. Returns
    (parsed_dict_or_None, error_string_or_None)."""
    if not api_key:
        return None, "OPENAI_API_KEY not set"
    body = {
        "model": model,
        "messages": [
            {"role": "system", "content": LLM_SYSTEM_PROMPT},
            {"role": "user", "content": f"Filing title: {title}\n\nFiling text:\n\n{build_llm_input(text)}"},
        ],
        "response_format": {"type": "json_object"},
    }
    if reasoning_effort:
        body["reasoning_effort"] = reasoning_effort
    if extra_json:
        try:
            body.update(json.loads(extra_json))
        except Exception as e:
            return None, f"OPENAI_EXTRA_JSON is not valid JSON: {e}"
    try:
        r = requests.post(OPENAI_API_URL,
                          headers={"Authorization": f"Bearer {api_key}",
                                   "Content-Type": "application/json"},
                          json=body, timeout=timeout)
        if r.status_code >= 400:
            try:
                detail = r.json().get("error", {}).get("message", r.text[:300])
            except Exception:
                detail = r.text[:300]
            return None, f"HTTP {r.status_code}: {detail}"
        parsed = json.loads(r.json()["choices"][0]["message"]["content"])
        return (parsed if isinstance(parsed, dict) else None), None
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"


def ads_present(llm: Optional[dict]) -> bool:
    """True only for an explicit yes. This one test decides both the word on line 1
    and whether the verdict goes to the channel, so the two can never disagree."""
    v = (llm or {}).get("ads_info_present")
    return v is True or (isinstance(v, str) and v.strip().lower() in ("true", "yes"))


def format_llm_message(llm: dict, engine: str = "🤖") -> str:
    present = ads_present(llm)
    status = llm.get("ads_status") or ""
    # Nothing about ADS/ADR in the filing is grey, whatever status the model attached.
    # Colours are kept for filings that do say something (green = explicitly denied / no plan).
    icon = "⚪" if not present else {"decided": "🔴", "under_review": "🟠", "denied_or_no_plan": "🟢",
                                    "mentioned_other": "🟡"}.get(status, "🟡")
    summary = (llm.get("ads_summary") or "").strip()
    two = [l.strip() for l in summary.split("\n") if l.strip()][:2]
    while len(two) < 2:
        two.append(llm.get("ads_details") or llm.get("filing_summary") or "")
    # The verdict comes first: it is what the phone notification shows.
    lines = [f"{'PRESENT' if present else 'NONE'} {icon}"
             + (f" ({status.replace('_', ' ')})" if present and status else "")
             + f" [conf: {llm.get('confidence', '?')}]",
             f"{engine} ADS/ADR issuance",
             f"1️⃣ {two[0]}",
             f"2️⃣ {two[1]}"]
    if present and llm.get("ads_details"):
        lines.append(f"Details: {llm['ads_details']}")
    lines.append(f"Filing: {llm.get('filing_summary', '')}")
    return "\n".join(lines)


# ----------------------------------------------------------------------------
# Health (owner-only)
# ----------------------------------------------------------------------------


class HealthMonitor:
    """Tells the owner about the feed at most twice per outage: once when no poll has
    succeeded for `down_secs`, and once when polls have then succeeded for `up_secs`
    without a break. Anything shorter is logged, not sent. (The old rule, five failed
    polls in a row, sent eleven notices in fourteen minutes during the DART outage of
    2026-12-02, and the owner asked for the spam to stop.)"""

    def __init__(self, token, chat_id, down_secs=600, up_secs=120, heartbeat_secs=300):
        self.token, self.chat_id = token, chat_id
        self.down_secs, self.up_secs, self.heartbeat_secs = down_secs, up_secs, heartbeat_secs
        now = time.monotonic()
        self.fails = 0
        self.last_reason = ""
        self.last_ok = now      # the last poll that succeeded
        self.ok_since = now     # start of the current unbroken run of good polls; None while failing
        self.down_from = None   # set while a "down" notice is out: when that outage began
        self.last_hb = now

    def ok(self):
        now = time.monotonic()
        if self.ok_since is None:
            self.ok_since = now
            logging.info(f"DART feed readable again after {self.fails} failed poll(s), "
                         f"{int(now - self.last_ok)}s since the last good one.")
        self.last_ok = now
        self.fails = 0
        if self.down_from is not None and now - self.ok_since >= self.up_secs:
            msg = (f"✅ SK hynix watcher: DART's feed is back after about "
                   f"{max(1, round((self.ok_since - self.down_from) / 60))} min down. "
                   f"The watcher is reading it again.")
            logging.warning(msg)
            notify_owner(self.token, self.chat_id, msg)
            self.down_from = None

    def fail(self, reason):
        now = time.monotonic()
        self.fails += 1
        self.last_reason = reason
        self.ok_since = None
        if self.down_from is None and now - self.last_ok >= self.down_secs:
            self.down_from = self.last_ok
            msg = (f"⚠️ SK hynix watcher: DART's feed has been unreadable for "
                   f"{round((now - self.last_ok) / 60)} min ({reason}). New filings cannot be seen "
                   f"until it is back. You get one message when it is.")
            logging.warning(msg)
            notify_owner(self.token, self.chat_id, msg)

    def heartbeat(self):
        now = time.monotonic()
        if now - self.last_hb >= self.heartbeat_secs:
            st = "OK" if self.fails == 0 else f"DEGRADED ({self.fails} fails: {self.last_reason})"
            logging.info(f"♥ heartbeat — {st}, {int(now - self.last_ok)}s since last OK poll.")
            self.last_hb = now


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------


def main():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
    cfg = load_config_env()

    def cfg_get(k, d=None):
        return os.environ.get(k) or cfg.get(k) or d

    ap = argparse.ArgumentParser(description="Watch SK hynix DART filings; ask LLM about ADS issuance. "
                                             "Alerts go to the channel only when a model finds ADS/ADR information.")
    ap.add_argument("--corp-code", default=cfg_get("DART_CORP_CODE", DART_CORP_CODE))
    ap.add_argument("--interval", type=float, default=float(cfg_get("DART_INTERVAL", DEFAULT_INTERVAL)))
    ap.add_argument("--user-agent", default=cfg_get("DART_UA", "Mozilla/5.0 (compatible; filing-watcher) " + cfg_get("SEC_UA", "")))
    ap.add_argument("--prime", action="store_true", help="Mark current RSS items seen; run once before going live.")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--backtest", default=None, help="Comma-separated rcpNo(s) to run through the pipeline (no state change, no Telegram).")
    ap.add_argument("--backtest-file", default=None,
                    help="Run a local text file through the pipeline as if it were a filing (no state change, no Telegram).")
    ap.add_argument("--backtest-title", default="(sample file)")
    ap.add_argument("--dry-run", action="store_true", help="Log every Telegram message instead of sending it.")
    ap.add_argument("--test-telegram", action="store_true")
    ap.add_argument("--telegram-token", default=cfg_get("TELEGRAM_BOT_TOKEN"))
    ap.add_argument("--telegram-chat-id", default=cfg_get("TELEGRAM_CHAT_ID"))
    ap.add_argument("--channel-id", default=cfg_get("TELEGRAM_CHANNEL_ID", ""),
                    help="Channel that gets the alerts, ONLY for filings where a model finds ADS/ADR "
                         "information: the filing header, then that verdict. Empty = they go to the owner's chat.")
    ap.add_argument("--groq-api-key", default=cfg_get("GROQ_API_KEY"))
    ap.add_argument("--groq-model", default=cfg_get("GROQ_MODEL", "openai/gpt-oss-120b"))
    ap.add_argument("--llm-timeout", type=float, default=float(cfg_get("LLM_TIMEOUT", 45)))
    ap.add_argument("--openai-api-key", default=cfg_get("OPENAI_API_KEY"))
    ap.add_argument("--openai-model", default=cfg_get("OPENAI_MODEL", "gpt-6.1-sol"))
    ap.add_argument("--openai-reasoning-effort", default=cfg_get("OPENAI_REASONING_EFFORT", "low"))
    ap.add_argument("--openai-extra-json", default=cfg_get("OPENAI_EXTRA_JSON", ""),
                    help='Extra JSON merged into the OpenAI request body, e.g. {"service_tier":"fast"}')
    ap.add_argument("--health-fail-threshold", type=int, default=int(cfg_get("HEALTH_FAIL_THRESHOLD", 5)),
                    help="No longer used by this watcher (see --health-down-secs).")
    ap.add_argument("--health-down-secs", type=float, default=float(cfg_get("HEALTH_DOWN_SECS", 600)),
                    help="Tell the owner once when no feed poll has succeeded for this long.")
    ap.add_argument("--health-up-secs", type=float, default=float(cfg_get("HEALTH_UP_SECS", 120)),
                    help="After that notice, tell the owner once when polls have succeeded this long without a break.")
    ap.add_argument("--heartbeat-secs", type=int, default=int(cfg_get("HEARTBEAT_SECS", 300)))
    ap.add_argument("--log-file", default=cfg_get("LOG_FILE"))
    ap.add_argument("--safe-interval", type=float, default=float(cfg_get("DART_SAFE_INTERVAL", 5.0)),
                    help="Interval to fall back to after a throttle signal (403/429/5xx). Default 5s.")
    ap.add_argument("--safe-cooldown", type=float, default=float(cfg_get("DART_SAFE_COOLDOWN_SECS", 600)),
                    help="Seconds of clean polling at the safe interval before returning to the fast interval. Default 600.")
    ap.add_argument("--log-each-poll", action="store_true",
                    default=cfg_get("DART_LOG_EACH_POLL", "").lower() in ("1", "true", "yes"),
                    help="Log every RSS poll (status + latency). Default: per-minute summary only.")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout),
                                  *([logging.FileHandler(args.log_file, encoding="utf-8")] if args.log_file else [])])

    global DRY_RUN
    DRY_RUN = args.dry_run

    session = make_session(args.user_agent)
    state = load_state()
    seen = set(state.get("seen_rcp", []))

    def to_channel(text, notify=True):
        """The one place a filing alert is sent. It gets only what `process` hands it:
        a filing header and the verdict of a model that found ADS/ADR information.
        With no channel configured, the owner's chat stands in for it."""
        if not notify:
            logging.info("[backtest: this would be posted to "
                         + ("the channel" if args.channel_id else "the owner's chat (no channel set)") + "]\n" + text)
            return
        if not args.channel_id:
            notify_owner(args.telegram_token, args.telegram_chat_id, text)
            return
        try:
            telegram_send(args.telegram_token, args.channel_id, text)
            logging.info("Posted to the channel: " + text.split("\n", 1)[0])
        except Exception as e:
            logging.warning(f"Channel send failed: {redact(e)}")
            notify_owner(args.telegram_token, args.telegram_chat_id,
                         (f"⚠️ SK hynix watcher: could not post to the channel ({redact(e)}). "
                          f"The message was:\n\n{text}")[:4000])

    def log_new_filing(rcp, title, pub, source="DART"):
        """Log only. Nothing is sent when a filing merely appears: an alert goes out
        only if a model finds ADS/ADR information in it (see `process`)."""
        link = (f"https://kind.krx.co.kr/common/disclsviewer.do?method=search&acptno={rcp}" if source == "KIND"
                else f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}")
        logging.info(f"NEW SK hynix filing — {title}  |  {pub}  |  {rcp}  |  via {source}  |  {link}")

    def process(rcp, title, pub, notify=True, text=None):
        """Fetch, keyword scan (logged, not sent), then BOTH LLM passes in parallel.
        A verdict that finds ADS/ADR information is posted to the channel the moment
        it arrives, after the filing header. A NONE verdict is logged, not sent.
        The owner's chat hears about a filing only when it could not be judged in
        full: no text, or a model gave no answer. Runs in a worker thread per filing
        so a burst never queues behind one filing's LLMs."""
        link = f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}"

        def tell_owner(msg):
            logging.warning(msg)
            if notify:
                notify_owner(args.telegram_token, args.telegram_chat_id, msg[:4000])

        if text is None:
            text = fetch_filing_text(session, rcp)
        logging.info(f"Fetched {len(text)} chars for {rcp} ({title})")
        hits = scan_ads(text)
        logging.info("Keyword scan:\n" + format_filing_alert(rcp, title, pub, hits))
        if len(text) < 40:
            tell_owner(f"⚠️ NOT CHECKED — SK hynix filing: {title}\n"
                       f"The filing text could not be fetched, so no model judged it. Read it manually:\n{link}")
            return hits

        def groq_pass():
            llm = analyze_with_llm(text, title, args.groq_api_key, args.groq_model, args.llm_timeout)
            return (llm, None) if llm else (None, "call failed")

        def openai_pass():
            return analyze_with_openai(text, title, args.openai_api_key,
                                       args.openai_model, args.openai_reasoning_effort,
                                       args.openai_extra_json, args.llm_timeout)

        jobs = {}             # future -> the model's name as shown in messages
        outcomes = []         # one line per model, for the owner's notice if a model gave no answer
        answered = 0
        header_posted = False  # the filing header goes out once, before the first verdict
        with ThreadPoolExecutor(max_workers=2, thread_name_prefix=f"llm-{rcp[-4:]}") as ex:
            if args.groq_api_key:
                jobs[ex.submit(groq_pass)] = f"🤖 {args.groq_model}"
            if args.openai_api_key:
                jobs[ex.submit(openai_pass)] = f"🧠 {args.openai_model}"
            for fut in as_completed(jobs):
                name = jobs[fut]
                try:
                    llm, err = fut.result()
                except Exception as e:
                    llm, err = None, f"{type(e).__name__}: {e}"
                if not llm:
                    logging.warning(f"{name} gave no answer for {rcp}: {redact(err)}")
                    outcomes.append(f"{name}: no answer ({redact(err)})"[:400])
                    continue
                answered += 1
                out = format_llm_message(llm, name)
                logging.info(out)
                outcomes.append(f"{name}: " + out.split("\n", 1)[0])
                if ads_present(llm):
                    if not header_posted:
                        header_posted = True
                        to_channel(f"🇰🇷 NEW SK hynix filing — {title}\n"
                                   f"{pub}  |  rcpNo {rcp}  |  via DART\n{link}", notify)
                    to_channel(out, notify)
        if answered < len(jobs) or not jobs:
            tell_owner((f"⚠️ CHECKED BY ONE MODEL ONLY — SK hynix filing: {title}\n" if answered else
                        f"⚠️ NOT CHECKED by any model — SK hynix filing: {title}\n")
                       + "\n".join(outcomes or ["No model is configured."])
                       + ("\n" if answered else "\nRead it manually:\n") + link)
        return hits

    if args.test_telegram:
        telegram_send(args.telegram_token, args.telegram_chat_id,
                      "🧪 TEST — SK hynix DART watcher: owner-only delivery works.")
        logging.info("✅ test sent to owner only")
        return

    if args.backtest_file:
        print(f"\n===== BACKTEST FILE {args.backtest_file} =====")
        process("SAMPLE", args.backtest_title, "", notify=False,
                text=Path(args.backtest_file).read_text(encoding="utf-8"))
        return

    if args.backtest:
        items = {r: (t, p) for r, t, p in fetch_rss(session, args.corp_code)}
        for rcp in [x.strip() for x in args.backtest.split(",") if x.strip()]:
            title, pub = items.get(rcp, ("(not in current RSS window)", ""))
            print(f"\n===== BACKTEST {rcp} =====")
            try:
                process(rcp, title, pub, notify=False)
            except Exception as e:
                logging.exception(f"backtest error {rcp}: {e}")
        return

    validate_corp(session, args.corp_code)

    seen_kind = set(state.get("seen_kind", []))
    if args.prime:
        for rcp, _, _ in fetch_rss(session, args.corp_code):
            seen.add(rcp)
        try:
            for acptno, _, _ in fetch_kind(session, kst_today()):
                seen_kind.add(acptno)
        except Exception as e:
            logging.warning(f"KIND prime failed (DART-only prime): {e}")
        state["seen_rcp"] = sorted(seen)
        state["seen_kind"] = sorted(seen_kind)
        save_state(state)
        logging.info(f"Primed: {len(seen)} DART + {len(seen_kind)} KIND filing(s) marked seen.")
        return

    stop = {"flag": False}

    def _sig(*_):
        stop["flag"] = True
    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    health = HealthMonitor(args.telegram_token, args.telegram_chat_id,
                           args.health_down_secs, args.health_up_secs, args.heartbeat_secs)
    logging.info(f"Polling DART RSS for corp {args.corp_code} every {args.interval:.1f}s; "
                 f"{len(seen)} seen; LLM={args.groq_model}; "
                 + (f"alerts go to channel {args.channel_id} only, and only when a model finds ADS/ADR "
                    f"information; the owner's chat gets technical notices only."
                    if args.channel_id else
                    "no channel set: ADS/ADR alerts and technical notices go to the owner's chat.")
                 + (" DRY RUN: nothing is sent." if DRY_RUN else ""))
    backoff = args.interval
    # Poll instrumentation: every poll is counted; a compact summary line is
    # logged each minute (status histogram, latency avg/max) so a creeping
    # throttle (slower responses, 403/429s) is visible before it bites.
    stats = {"n": 0, "codes": {}, "lat": [], "since": time.monotonic()}
    # Penalty box: after any throttle signal we poll at the SAFE interval and
    # stay there until `safe_until` — a snap-back to the fast interval on the
    # first 200 would just re-trip the limit. Repeated failures while boxed
    # still back off exponentially (capped at 60s).
    safe_until = 0.0
    # One worker per in-flight filing: fetch + keyword scan + both LLM passes
    # happen off the polling thread, so polling never pauses and filings in a
    # burst are processed concurrently.
    workers = ThreadPoolExecutor(max_workers=4, thread_name_prefix="filing")

    # ---- KIND racing feed (own thread, own session, own backoff) ----
    # pending_kind: norm_title -> (acptno, monotonic time) for filings KIND
    # announced that DART hasn't mirrored yet. When the DART item shows up we
    # log the mirror lag and use DART for the text/LLM passes (DART's viewer
    # is the proven content path). KIND only logs; it sends nothing.
    state_lock = threading.Lock()
    pending_kind = {}
    kind_stats = {"n": 0, "codes": {}, "lat": []}

    def kind_worker():
        ks = make_session(args.user_agent)
        backoff = args.interval
        while not stop["flag"]:
            t0 = time.monotonic()
            try:
                rows = fetch_kind(ks, kst_today())
                lat = time.monotonic() - t0
                with state_lock:
                    kind_stats["n"] += 1; kind_stats["lat"].append(lat)
                    kind_stats["codes"]["200"] = kind_stats["codes"].get("200", 0) + 1
                backoff = args.interval
                for acptno, hhmm, title in reversed(rows):
                    with state_lock:
                        if acptno in seen_kind:
                            continue
                        seen_kind.add(acptno)
                        state["seen_kind"] = sorted(seen_kind)
                        save_state(state)
                        already_on_dart = norm_title(title) in dart_recent_titles
                        if not already_on_dart:
                            pending_kind[norm_title(title)] = (acptno, time.monotonic())
                    if already_on_dart:
                        logging.info(f"KIND {acptno} '{title}' — DART already had it; no duplicate alert.")
                    else:
                        log_new_filing(acptno, title, f"{hhmm} KST", source="KIND")
            except requests.HTTPError as e:
                code = e.response.status_code if e.response is not None else "?"
                with state_lock:
                    kind_stats["n"] += 1
                    kind_stats["codes"][str(code)] = kind_stats["codes"].get(str(code), 0) + 1
                if code in (403, 429, 500, 502, 503):
                    backoff = min(max(backoff, args.safe_interval) * 2, 60.0)
                    logging.warning(f"[KIND] HTTP {code} — backing off to {backoff:.0f}s")
            except requests.RequestException as e:
                with state_lock:
                    kind_stats["n"] += 1
                    kind_stats["codes"][type(e).__name__] = kind_stats["codes"].get(type(e).__name__, 0) + 1
            except Exception as e:
                logging.exception(f"[KIND] unexpected: {e}")
            end = time.monotonic() + max(0.0, backoff - (time.monotonic() - t0))
            while not stop["flag"] and time.monotonic() < end:
                time.sleep(max(0.0, min(0.2, end - time.monotonic())))

    dart_recent_titles = set()
    kind_enabled = cfg_get("KIND_ENABLED", "true").lower() in ("1", "true", "yes")
    if kind_enabled:
        kind_thread = threading.Thread(target=kind_worker, name="poll-kind", daemon=True)
        kind_thread.start()
        logging.info("KIND racing feed started (1s, KOSPI today list filtered to SK hynix).")
    else:
        # KIND returns HTTP 403 to this host's honest User-Agent (observed from
        # the Tokyo VPS on 2026-10-28); we do not spoof browsers to get around
        # that. DART-only until KIND is reachable from wherever this runs.
        logging.info("KIND racing feed DISABLED by config (KIND_ENABLED=false); DART only.")

    while not stop["flag"]:
        tick = time.monotonic()
        try:
            t_poll = time.monotonic()
            items = fetch_rss(session, args.corp_code)
            lat = time.monotonic() - t_poll
            stats["n"] += 1; stats["lat"].append(lat)
            stats["codes"]["200"] = stats["codes"].get("200", 0) + 1
            if args.log_each_poll:
                logging.info(f"poll 200 {lat*1000:.0f}ms items={len(items)}")
            if time.monotonic() < safe_until:
                backoff = args.safe_interval
            else:
                if safe_until and backoff != args.interval:
                    logging.info(f"✅ cooldown complete — returning to {args.interval:.1f}s polling.")
                safe_until = 0.0
                backoff = args.interval
            health.ok()
            new_items = [i for i in items if i[0] not in seen]
            for rcp, title, pub in reversed(new_items):
                # Claim + persist first, then hand the heavy work to a worker
                # thread and keep polling, so a burst of N filings is judged
                # in parallel. Nothing is sent at this point.
                with state_lock:
                    seen.add(rcp)
                    state["seen_rcp"] = sorted(seen)
                    save_state(state)
                    dart_recent_titles.add(norm_title(title))
                    kind_first = pending_kind.pop(norm_title(title), None)
                if kind_first:
                    lag = time.monotonic() - kind_first[1]
                    logging.info(f"DART mirror for '{title}' arrived {lag:.1f}s after KIND "
                                 f"(KIND {kind_first[0]} -> DART {rcp}).")
                log_new_filing(rcp, title, pub)

                def _job(rcp=rcp, title=title, pub=pub):
                    try:
                        process(rcp, title, pub)
                    except Exception as e:
                        logging.exception(f"Error processing {rcp}: {e}")
                        notify_owner(args.telegram_token, args.telegram_chat_id,
                                     (f"⚠️ NOT CHECKED — SK hynix filing: {title}\n"
                                      f"Processing failed: {redact(e)}\nRead it manually:\n"
                                      f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}")[:4000])
                workers.submit(_job)
        except (requests.HTTPError, FeedError) as e:
            # The penalty box is logged, never sent: the owner hears about the feed only
            # through HealthMonitor, once per real outage.
            resp = getattr(e, "response", None)
            if isinstance(e, FeedError):
                code, label = "error page", "DART's error page instead of the feed"
            else:
                code = resp.status_code if resp is not None else "?"
                label = f"HTTP {code}"
            stats["n"] += 1
            stats["codes"][str(code)] = stats["codes"].get(str(code), 0) + 1
            if code in (403, 429):
                # DART is telling THIS client to slow down: back off harder each time.
                ra = resp.headers.get("Retry-After") if resp is not None else None
                entering = time.monotonic() >= safe_until
                safe_until = time.monotonic() + args.safe_cooldown
                backoff = (args.safe_interval if entering
                           else min(max(backoff, args.safe_interval) * 2, 60.0))
                logging.warning(f"{label} from DART — throttle signal; polling at "
                                f"{backoff:.0f}s for the next {args.safe_cooldown:.0f}s"
                                + (f" (Retry-After={ra})" if ra else ""))
            elif code in (500, 502, 503, "error page"):
                # DART itself is in trouble: poll gently, but do not back off further,
                # so the first good answer is seen within the safe interval.
                safe_until = time.monotonic() + args.safe_cooldown
                backoff = args.safe_interval
                logging.warning(f"{label} from DART — DART is in trouble; polling at "
                                f"{backoff:.0f}s for the next {args.safe_cooldown:.0f}s")
            else:
                logging.warning(f"{label}: {e}")
            health.fail(label)
        except requests.RequestException as e:
            stats["n"] += 1
            stats["codes"][type(e).__name__] = stats["codes"].get(type(e).__name__, 0) + 1
            logging.warning(f"Network error: {e}")
            health.fail(type(e).__name__)
        except Exception as e:
            logging.exception(f"Unexpected: {e}")
            health.fail(type(e).__name__)
        if time.monotonic() - stats["since"] >= 60:
            lats = stats["lat"]
            with state_lock:
                kl = kind_stats["lat"]
                kind_line = (f" | KIND polls={kind_stats['n']} codes={kind_stats['codes']} "
                             f"avg={(sum(kl)/len(kl)*1000 if kl else 0):.0f}ms "
                             f"max={(max(kl)*1000 if kl else 0):.0f}ms pending={len(pending_kind)}")
                kind_stats.update({"n": 0, "codes": {}, "lat": []})
            logging.info(f"📊 last 60s: DART polls={stats['n']} codes={stats['codes']} "
                         f"latency avg={(sum(lats)/len(lats)*1000 if lats else 0):.0f}ms "
                         f"max={(max(lats)*1000 if lats else 0):.0f}ms "
                         f"interval={backoff:.1f}s{kind_line}")
            stats = {"n": 0, "codes": {}, "lat": [], "since": time.monotonic()}
        health.heartbeat()
        if args.once:
            break
        end = time.monotonic() + max(0.0, backoff - (time.monotonic() - tick))
        # The clock is read twice (loop test, then sleep length); time can run out in
        # between, and a negative sleep crashed the watcher on 2026-12-04 05:09 UTC.
        while not stop["flag"] and time.monotonic() < end:
            time.sleep(max(0.0, min(0.2, end - time.monotonic())))
    workers.shutdown(wait=True)  # let in-flight LLM verdicts finish sending
    logging.info("Bye.")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# ===== versie =======================
#
__version__ = "3.6.8.5"
# Tijdelijke zaterdagtijden: behoud vroege en late slot en geplande diensten
# ====================================
#
# ====================================
# Versie / imports
# ====================================

import io
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from itertools import chain
from typing import Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote, urlencode, urlparse, urlunparse

import pandas as pd
import requests
import streamlit as st
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

try:
    from zoneinfo import ZoneInfo  # Python 3.9+
except Exception:  # pragma: no cover
    from backports.zoneinfo import ZoneInfo


# ====================================
# Runtime setup
# ====================================

session = requests.Session()

warnings.filterwarnings(
    "ignore",
    message=r"urllib3 v2 only supports OpenSSL.*",
    category=Warning,
    module=r"urllib3\.__init__"
)


# ====================================
# Vaste instellingen / constants
# ====================================

debug_fetch = False
DEFAULT_CLIENT_ID = "K662D1WXrt"
TZ = "Europe/Amsterdam"

DEFAULT_DAYS_AHEAD = 60
PROGRAM_MAX_ROWS = 500

WEEK_OFFSET = -1
FIELDS = "naam,datumvanaf,datumtot,tijdvanaf,tijdtot,lokatie,heledag"

BAR_CODES = ["701", "741", "761"]
CK_CODES = ["442"]
WEEK_LABEL = "short"          # of "iso"

ACTIVITIES_FIELDS = (
    "kalendernaam,kalendersoort,activiteit,datumvan,datumtm,"
    "heledag,beheerders,opmerkingen,plaats,url"
)

PROGRAM_FIELDS = (
    "wedstrijddatum,wedstrijdnummer,thuisteamclubrelatiecode,"
    "uitteamclubrelatiecode,thuisteam,uitteam,competitiesoort,"
    "aanvangstijd,accommodatie"
)

CKC_CLUBRELATIECODE = "BBDZ08H"
CKC_ACCOMMODATIE = "Sportpark 't Veer"

DAYS_NL = ["Maandag", "Dinsdag", "Woensdag", "Donderdag", "Vrijdag", "Zaterdag", "Zondag"]
DAY_COLORS = {
    "Maandag": "FFDDEBF7",
    "Dinsdag": "FFE2EFDA",
    "Woensdag": "FFFFF2CC",
    "Donderdag": "FFFCE4D6",
    "Vrijdag": "FFE7E6E6",
    "Zaterdag": "FFE4DFEC",
    "Zondag": "FFF8CBAD",
}
WEEK_COLORS = [
    "D9E1F2",  # licht blauw
    "E2EFDA",  # licht groen
    "FCE4D6",  # licht oranje
    "EAD1DC",  # licht paars
    "FFF2CC",  # licht geel
]

BAR_DEFAULT_SLOTS: Dict[str, List[Tuple[str, str]]] = {
    "Maandag":   [("18:00", "19:00"), ("19:00", "20:00"), ("20:00", "22:30")],
    "Dinsdag":   [("18:00", "19:00"), ("19:00", "20:00"), ("20:00", "22:30")],
    "Woensdag":  [("17:00", "18:00"), ("18:00", "19:00"), ("19:00", "22:30")],
    "Donderdag": [("18:00", "22:30")],
    "Vrijdag":   [("18:00", "20:30"), ("20:30", "23:00")],
    "Zaterdag":  [("07:30", "10:00"), ("10:00", "12:30"),
                  ("12:30", "15:00"), ("15:00", "17:30"),
                  ("17:30", "20:00"), ("20:00", "22:30")],
    "Zondag":    [("10:00", "12:30"), ("12:30", "15:00")],
}

# De peildatum is de lokale datum waarop het rooster wordt gegenereerd.
# Tot en met 2 januari heeft het hele Barrooster één tijdelijke zaterdagindeling.
BAR_TEMPORARY_SATURDAY_UNTIL = "2027-01-02"
BAR_TEMPORARY_SATURDAY_SLOTS = [
    ("07:30", "10:00"), ("10:00", "14:00"), ("14:00", "17:00"),
    ("17:00", "20:00"), ("20:00", "22:30"),
]

CK_DEFAULT_SLOTS: Dict[str, List[Tuple[str, str]]] = {
    "Zaterdag": [
        ("07:30", "10:00"),
        ("10:00", "12:30"),
        ("12:30", "15:00"),
        ("15:00", "17:30"),
        ("17:30", "20:00"),
    ],
}

DROPBOX_INPUT_URL = "https://www.dropbox.com/scl/fi/ukcs87y9h1j27uyzcotig/rooster_input.txt?rlkey=fx0ayzshabo7zikun620m61hh&st=vtrlzr8k&dl=0"
DROPBOX_OVERRIDE_URL = "https://www.dropbox.com/scl/fi/w1711x6bzna5lniz0cvkw/Afgeschermd.txt?rlkey=cy3ltl3j427eqtg3k9ylwvc01&st=e6z7qa2n&dl=0"

REGELS = ["Handmatig", "Wedstrijden", "Activiteiten", "Namen"]


# ====================================
# Algemene helpers
# ====================================

def new_sportlink_stats():
    return {
        "calls": 0,
        "retries": 0,
        "failures": 0,
    }


def now_naive_in_tz(tz_str: str) -> pd.Timestamp:
    return pd.Timestamp(datetime.now(ZoneInfo(tz_str))).tz_localize(None)


def now_aware_in_tz(tz_str: str) -> pd.Timestamp:
    return pd.Timestamp(datetime.now(ZoneInfo(tz_str)))


def temporary_bar_saturday_active() -> bool:
    return now_naive_in_tz(TZ).normalize() <= pd.Timestamp(BAR_TEMPORARY_SATURDAY_UNTIL)


def bar_default_slots(temporary=None):
    if temporary is None:
        temporary = temporary_bar_saturday_active()
    if temporary:
        return {**BAR_DEFAULT_SLOTS, "Zaterdag": BAR_TEMPORARY_SATURDAY_SLOTS}
    return BAR_DEFAULT_SLOTS


def month_short_nl(m: int) -> str:
    return ["jan", "feb", "mrt", "apr", "mei", "jun", "jul", "aug", "sept", "okt", "nov", "dec"][m - 1]


def _hhmm_to_minutes(hhmm: str) -> int:
    try:
        h, m = hhmm.split(":")
        return int(h) * 60 + int(m)
    except Exception:
        return -1


def _pick(colnames, candidates):
    for c in candidates:
        if c in colnames:
            return c
    lower = {c.lower(): c for c in colnames}
    for c in candidates:
        if c.lower() in lower:
            return lower[c.lower()]
    return None


def monday_of_week(d: pd.Timestamp) -> pd.Timestamp:
    return d - pd.Timedelta(days=int(d.weekday()))


def _ensure_dropbox_direct(url: str) -> str:
    if not url or "dropbox.com" not in url:
        return url
    try:
        pr = urlparse(url)
        qs = parse_qs(pr.query)
        qs["dl"] = ["1"]
        new_query = urlencode({k: v[0] for k, v in qs.items()})
        return urlunparse((pr.scheme, pr.netloc, pr.path, pr.params, new_query, pr.fragment))
    except Exception:
        return url.replace("dl=0", "dl=1") if "dl=" in url else (url + ("&" if "?" in url else "?") + "dl=1")


# ====================================
# URL builders / fetch helpers
# ====================================

def build_urls(taskcodes: List[str], days: int, client_id: str,
               weekoffset: int = -1, fields: Optional[str] = FIELDS) -> List[str]:
    base = "https://data.sportlink.com/vrijwilligers"
    urls = []
    for code in taskcodes:
        url = (f"{base}?vrijwilligerstaakcode={code}"
               f"&aantaldagen={int(days)}&client_id={client_id}&weekoffset={int(weekoffset)}")
        if fields:
            url += f"&fields={quote(fields)}"
        urls.append(url)
    return urls


def build_program_url(
    days: int,
    client_id: str,
    fields: str = PROGRAM_FIELDS,
    max_rows: int = PROGRAM_MAX_ROWS,
    eigenwedstrijden: str = "JA",
    thuis: str = "JA",
    uit: str = "NEE",
    gebruiklokaleteamgegevens: str = "NEE",
) -> str:
    base = "https://data.sportlink.com/programma"

    url = (
        f"{base}?aantaldagen={int(days)}"
        f"&aantalregels={int(max_rows)}"
        f"&client_id={client_id}"
        f"&eigenwedstrijden={eigenwedstrijden}"
        f"&thuis={thuis}"
        f"&uit={uit}"
        f"&gebruiklokaleteamgegevens={gebruiklokaleteamgegevens}"
    )

    if fields:
        url += f"&fields={quote(fields)}"

    return url


def build_activities_url(days: int, client_id: str, fields: str = ACTIVITIES_FIELDS) -> str:
    base = "https://data.sportlink.com/verenigingsactiviteiten"
    url = f"{base}?aantaldagen={int(days)}&client_id={client_id}"
    if fields:
        url += f"&fields={quote(fields)}"
    return url


def http_get_json(url: str, debug: bool = False, stats: Optional[dict] = None):
    headers = {
        "User-Agent": "CKC-Rooster/Streamlit",
        "Accept": "application/json",
    }

    debug_lines = []

    if stats is None:
        stats = new_sportlink_stats()

    task_code = None
    endpoint = "unknown"

    try:
        parsed = urlparse(url)

        if "vrijwilligers" in parsed.path:
            endpoint = "vrijwilligers"
            qs = parse_qs(parsed.query)
            task_code = qs.get("vrijwilligerstaakcode", ["?"])[0]

        elif "programma" in parsed.path:
            endpoint = "programma"

        elif "verenigingsactiviteiten" in parsed.path:
            endpoint = "verenigingsactiviteiten"

    except Exception:
        pass

    max_retries = 4
    stats["calls"] += 1

    for attempt in range(1, max_retries + 1):
        try:
            if debug:
                if endpoint == "vrijwilligers":
                    debug_lines.append(f"Fetching vrijwilligers code {task_code} (poging {attempt})")
                else:
                    debug_lines.append(f"Fetching {endpoint} (poging {attempt})")

            r = session.get(url, timeout=(10, 30), headers=headers)
            r.raise_for_status()

            if not r.content:
                if debug:
                    if endpoint == "vrijwilligers":
                        debug_lines.append(f"⚠️ Lege response ({endpoint} {task_code})")
                    else:
                        debug_lines.append(f"⚠️ Lege response ({endpoint})")
                return [], debug_lines

            data = r.json()

            if isinstance(data, dict):
                data = data.get("items", [])

            if not isinstance(data, list):
                return [], debug_lines

            if debug:
                if endpoint == "vrijwilligers":
                    debug_lines.append(f"✔ {len(data)} records ontvangen voor code {task_code}")
                elif endpoint == "programma":
                    debug_lines.append(f"✔ {len(data)} wedstrijden ontvangen")
                elif endpoint == "verenigingsactiviteiten":
                    debug_lines.append(f"✔ {len(data)} activiteiten ontvangen")
                else:
                    debug_lines.append(f"✔ {len(data)} records ontvangen")

            return data, debug_lines

        except requests.exceptions.SSLError as e:
            stats["failures"] += 1

            if debug:
                debug_lines.append(
                    f"🔒 SSL-certificaatfout bij {endpoint}"
                    + (f" code {task_code}" if task_code else "")
                    + f": {type(e).__name__}: {e}"
                )

            return [], debug_lines

        except requests.exceptions.Timeout as e:
            if debug:
                debug_lines.append(
                    f"⏱️ Timeout bij {endpoint}"
                    + (f" code {task_code}" if task_code else "")
                    + f" ({attempt}/{max_retries}): {e}"
                )

            if attempt < max_retries:
                stats["retries"] += 1
                time.sleep(1.5)
            else:
                stats["failures"] += 1

                if debug:
                    debug_lines.append(
                        f"❌ Ophalen mislukt voor {endpoint}"
                        + (f" code {task_code}" if task_code else "")
                        + " na meerdere timeouts"
                    )

                return [], debug_lines

        except requests.exceptions.HTTPError as e:
            status_code = (
                e.response.status_code
                if e.response is not None
                else "onbekend"
            )

            response_text = ""

            if e.response is not None:
                try:
                    response_text = e.response.text.strip()[:500]
                except Exception:
                    response_text = ""

            if debug:
                debug_lines.append(
                    f"🌐 HTTP-fout bij {endpoint}"
                    + (f" code {task_code}" if task_code else "")
                    + f" ({attempt}/{max_retries}): status {status_code}"
                )

                if response_text:
                    debug_lines.append(
                        f"Serverresponse: {response_text}"
                    )

            if attempt < max_retries:
                stats["retries"] += 1
                time.sleep(1.5)
            else:
                stats["failures"] += 1

                if debug:
                    debug_lines.append(
                        f"❌ Ophalen mislukt voor {endpoint}"
                        + (f" code {task_code}" if task_code else "")
                        + f" — HTTP-status {status_code}"
                    )

                return [], debug_lines

        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ) as e:
            if debug:
                debug_lines.append(
                    f"🔌 Verbindingsfout bij {endpoint}"
                    + (f" code {task_code}" if task_code else "")
                    + f" ({attempt}/{max_retries}): "
                    + f"{type(e).__name__}: {e}"
                )

            if attempt < max_retries:
                stats["retries"] += 1
                time.sleep(1.5)
            else:
                stats["failures"] += 1

                if debug:
                    debug_lines.append(
                        f"❌ Ophalen mislukt voor {endpoint}"
                        + (f" code {task_code}" if task_code else "")
                        + " na meerdere verbindingspogingen"
                    )

                return [], debug_lines

        except ValueError as e:
            stats["failures"] += 1

            if debug:
                debug_lines.append(
                    f"📄 Ongeldige JSON-response van {endpoint}"
                    + (f" code {task_code}" if task_code else "")
                    + f": {type(e).__name__}: {e}"
                )

            return [], debug_lines

        except requests.exceptions.RequestException as e:
            stats["failures"] += 1

            if debug:
                debug_lines.append(
                    f"⚠️ Overige requestfout bij {endpoint}"
                    + (f" code {task_code}" if task_code else "")
                    + f": {type(e).__name__}: {e}"
                )

            return [], debug_lines

        except Exception as e:
            stats["failures"] += 1

            if debug:
                debug_lines.append(
                    f"❗ Onverwachte fout bij {endpoint}"
                    + (f" code {task_code}" if task_code else "")
                    + f": {type(e).__name__}: {e}"
                )

            return [], debug_lines


@st.cache_data(ttl=300)
def fetch_all(urls: List[str], debug: bool = False, stats: Optional[dict] = None):
    if stats is None:
        stats = new_sportlink_stats()

    results = []
    all_debug_lines = []

    with ThreadPoolExecutor(max_workers=10) as exe:
        fetched = list(exe.map(lambda u: http_get_json(u, debug, stats), urls))

    for url, result in zip(urls, fetched):
        if isinstance(result, tuple) and len(result) == 2:
            r, debug_lines = result
        else:
            r, debug_lines = [], []

        all_debug_lines.extend(debug_lines)

        task_code = None
        endpoint = "onbekend"

        try:
            parsed = urlparse(url)

            if "vrijwilligers" in parsed.path:
                endpoint = "vrijwilligers"
                qs = parse_qs(parsed.query)
                task_code = qs.get("vrijwilligerstaakcode", ["?"])[0]

        except Exception:
            pass

        if debug:
            if endpoint == "vrijwilligers":
                all_debug_lines.append(f"✔ vrijwilligers code {task_code}: {len(r)} records")
            else:
                all_debug_lines.append(f"✔ {endpoint}: {len(r)} records")

        results.append(r if isinstance(r, list) else [])

    return list(chain.from_iterable(results)), all_debug_lines


def read_manual_text_from_dropbox(timeout: int = 30) -> str:
    direct = _ensure_dropbox_direct(DROPBOX_INPUT_URL)
    r = requests.get(direct, timeout=timeout)
    r.raise_for_status()
    return r.text


def load_afgeschermd_overrides_from_dropbox(debug=False):
    overrides = {}
    warning_lines = []
    debug_lines = []
    error_message = None

    try:
        url = _ensure_dropbox_direct(DROPBOX_OVERRIDE_URL)
        txt = session.get(url, timeout=30).text

        for lineno, line in enumerate(txt.splitlines(), start=1):
            raw = line.strip()

            if not raw or raw.startswith("#"):
                continue

            parts = raw.split()

            if len(parts) < 4:
                warning_lines.append(f"regel {lineno}: te weinig velden → '{raw}'")
                continue

            date_str, time_str, loc = parts[0], parts[1], parts[2].lower()
            name = " ".join(parts[3:]).strip()

            try:
                datetime.strptime(date_str, "%Y-%m-%d")
            except Exception:
                warning_lines.append(f"regel {lineno}: ongeldige datum → '{raw}'")
                continue

            try:
                datetime.strptime(time_str, "%H:%M")
            except Exception:
                warning_lines.append(f"regel {lineno}: ongeldige tijd → '{raw}'")
                continue

            if loc not in ("bar", "ck"):
                warning_lines.append(f"regel {lineno}: onbekende locatie '{loc}' → '{raw}'")
                continue

            if not name:
                warning_lines.append(f"regel {lineno}: ontbrekende naam → '{raw}'")
                continue

            key = (date_str, time_str, loc)
            overrides.setdefault(key, []).append(name)

        if debug:
            debug_lines.append(f"Overrides geladen: {len(overrides)} geldige sleutels")

    except Exception as e:
        error_message = f"Fout bij laden overrides: {e}"

    return overrides, warning_lines, error_message, debug_lines


# ====================================
# Normalizers / parsers
# ====================================

def normalize_dataframe(data, tz_str: str):
    df_raw = pd.DataFrame(data)

    if df_raw.empty:
        return pd.DataFrame(columns=[
            "Naam", "Datum vanaf", "Datum tot", "Tijd vanaf", "Tijd tot",
            "Datum", "Week", "ISO_Year", "Weekdag_num", "Dag",
        ])

    cols = df_raw.columns.tolist()

    c_naam = _pick(cols, ["Naam", "naam", "Vrijwilliger", "vrijwilliger", "vrijwilligerNaam", "displayName"])
    c_dv = _pick(cols, ["Datum vanaf", "datumvanaf", "start", "Start", "DatumVanaf", "startDatumTijd", "startDateTime"])
    c_dt = _pick(cols, ["Datum tot", "datumtot", "eind", "Eind", "DatumTot", "eindDatumTijd", "endDateTime"])
    c_tv = _pick(cols, ["Tijd vanaf", "tijdvanaf", "startTijd", "starttijd", "StartTijd"])
    c_tt = _pick(cols, ["Tijd tot", "tijdtot", "eindtijd", "EindTijd", "endTijd", "TijdTot"])

    df = df_raw.copy()
    if c_tv is None and c_dv is not None:
        tmp = pd.to_datetime(df[c_dv], errors="coerce", utc=True)
        df["Tijd vanaf"] = tmp.dt.tz_convert(tz_str).dt.strftime("%H:%M")
        c_tv = "Tijd vanaf"
    if c_tt is None and c_dt is not None:
        tmp2 = pd.to_datetime(df[c_dt], errors="coerce", utc=True)
        df["Tijd tot"] = tmp2.dt.tz_convert(tz_str).dt.strftime("%H:%M")
        c_tt = "Tijd tot"

    empty = pd.Series("", index=df.index)

    out = pd.DataFrame({
        "Naam": df[c_naam] if c_naam else empty,
        "Datum vanaf": df[c_dv] if c_dv else empty,
        "Datum tot": df[c_dt] if c_dt else empty,
        "Tijd vanaf": df[c_tv] if c_tv else empty,
        "Tijd tot": df[c_tt] if c_tt else empty,
    })

    dat = pd.to_datetime(out["Datum vanaf"], errors="coerce", utc=True)
    dat = dat.dt.tz_convert(tz_str).dt.tz_localize(None)
    out["Datum"] = dat
    out = out.dropna(subset=["Datum"])

    out["Week"] = out["Datum"].dt.isocalendar().week.astype(int)
    out["ISO_Year"] = out["Datum"].dt.isocalendar().year.astype(int)
    out["Weekdag_num"] = out["Datum"].dt.weekday
    out["Dag"] = out["Weekdag_num"].map(lambda i: DAYS_NL[i] if pd.notna(i) else None)

    t_from = pd.to_datetime(out["Tijd vanaf"], format="%H:%M", errors="coerce")
    out["Tijd vanaf"] = t_from.dt.strftime("%H:%M").fillna("")
    t_to = pd.to_datetime(out["Tijd tot"], format="%H:%M", errors="coerce")
    out["Tijd tot"] = t_to.dt.strftime("%H:%M").fillna("")
    return out


def filter_from_current_week(df: pd.DataFrame, tz_str: str) -> pd.DataFrame:
    if "Datum" not in df.columns:
        return df.iloc[0:0].copy()
    if not pd.api.types.is_datetime64_any_dtype(df["Datum"]):
        df = df.copy()
        df["Datum"] = pd.to_datetime(df["Datum"], errors="coerce")
    df = df.dropna(subset=["Datum"]).copy()
    if df.empty:
        return df
    now_naive = now_naive_in_tz(tz_str)
    monday_naive = (now_naive - pd.Timedelta(days=int(now_naive.weekday()))).normalize()
    return df[df["Datum"].dt.normalize() >= monday_naive].copy()


def _strip_ckc_prefix(name: str) -> str:
    if not isinstance(name, str):
        return ""
    s = name.strip()
    up = s.upper()
    if up.startswith("CKC JO") or up.startswith("CKC MO") or up.startswith("CKC O") or up.startswith("CKC VR"):
        return s[4:].lstrip()
    return s


def normalize_program(data, tz_str: str) -> pd.DataFrame:
    df = pd.DataFrame(data)
    empty = pd.DataFrame(columns=["Datum", "Dag", "Tijd", "ISO_Year", "Week", "HomeTeam"])
    if df.empty:
        return empty

    c_date = _pick(df.columns, ["wedstrijddatum"])
    c_home = _pick(df.columns, ["thuisteam"])
    c_home_code = _pick(df.columns, ["thuisteamclubrelatiecode"])
    c_away = _pick(df.columns, ["uitteam"])
    c_away_code = _pick(df.columns, ["uitteamclubrelatiecode"])
    c_accommodatie = _pick(df.columns, ["accommodatie"])

    for col in (c_date, c_home, c_home_code, c_away, c_away_code, c_accommodatie):
        if col is None or col not in df.columns:
            return empty

    dt = pd.to_datetime(df[c_date].astype(str).str.strip(), errors="coerce", utc=True)
    mask_ok = dt.notna()
    if not mask_ok.any():
        return empty

    dt_local_naive = dt.dt.tz_convert(ZoneInfo(tz_str)).dt.tz_localize(None)
    df = df.loc[mask_ok].copy()
    df["Datum"] = dt_local_naive.astype("datetime64[ns]")

    df = df[df[c_accommodatie].astype(str).str.strip().eq(CKC_ACCOMMODATIE)].copy()
    if df.empty:
        return empty

    df["Dag"] = df["Datum"].dt.weekday.map(lambda i: DAYS_NL[i])
    df["Tijd"] = df["Datum"].dt.strftime("%H:%M")
    iso = df["Datum"].dt.isocalendar()
    df["ISO_Year"] = iso.year.astype(int)
    df["Week"] = iso.week.astype(int)

    def pick_ckc_team(r):
        home_is_ckc = str(r[c_home_code]).strip() == CKC_CLUBRELATIECODE
        away_is_ckc = str(r[c_away_code]).strip() == CKC_CLUBRELATIECODE

        if home_is_ckc:
            return _strip_ckc_prefix(str(r[c_home]))

        if away_is_ckc:
            return _strip_ckc_prefix(str(r[c_away]))

        return ""

    df["HomeTeam"] = df.apply(pick_ckc_team, axis=1)
    df = df[df["HomeTeam"].astype(str).str.strip() != ""].copy()

    return df[["Datum", "Dag", "Tijd", "ISO_Year", "Week", "HomeTeam"]]


def normalize_activities(data, tz_str: str) -> pd.DataFrame:
    df = pd.DataFrame(data)

    empty = pd.DataFrame(columns=["Datum", "Dag", "Tijd", "ISO_Year", "Week", "Activiteit", "Date", "IsAllDay"])
    if df.empty:
        return empty

    c_dt = _pick(df.columns, ["datumvan"])
    c_name = _pick(df.columns, ["activiteit"])
    c_heledag = _pick(df.columns, ["heledag"])

    if not c_dt or not c_name:
        return empty

    dt = pd.to_datetime(df[c_dt], errors="coerce", utc=True)
    dt = dt.dt.tz_convert(ZoneInfo(tz_str)).dt.tz_localize(None)

    df["Datum"] = dt
    df = df.dropna(subset=["Datum"])

    df["Dag"] = df["Datum"].dt.weekday.map(lambda i: DAYS_NL[i])
    df["Tijd"] = df["Datum"].dt.strftime("%H:%M")

    iso = df["Datum"].dt.isocalendar()
    df["ISO_Year"] = iso.year.astype(int)
    df["Week"] = iso.week.astype(int)

    df["Activiteit"] = df[c_name].astype(str).str.strip()

    df["IsAllDay"] = False
    if c_heledag:
        mask = df[c_heledag].astype(str).str.lower() == "true"
        df.loc[mask, "Tijd"] = "00:00"
        df.loc[mask, "IsAllDay"] = True

    df["Date"] = df["Datum"].dt.date

    return df[["Datum", "Dag", "Tijd", "ISO_Year", "Week", "Activiteit", "Date", "IsAllDay"]]


def parse_manual_text(text: str, *, temporary_saturday=None):
    entries = []
    if not text:
        return entries

    now_aw = now_aware_in_tz(TZ)
    bar_slots = bar_default_slots(temporary_saturday)
    monday_aw = (now_aw - pd.Timedelta(days=int(now_aw.weekday()))).replace(
        hour=0, minute=0, second=0, microsecond=0
    )

    for line in text.splitlines():
        s = line.strip()

        # Lege regels en commentaarregels overslaan
        if not s or s.startswith("#"):
            continue

        # Formaat:
        # YYYY-MM-DD HH:MM bar/ck tekst
        parts = s.split(maxsplit=3)
        if len(parts) < 4:
            continue

        date_str, time_str, location, txt = parts
        location = location.lower().strip()
        txt = txt.strip()

        if location not in ("bar", "ck"):
            continue

        try:
            dt_aw = pd.Timestamp(f"{date_str} {time_str}", tz=ZoneInfo(TZ))
        except Exception:
            continue

        if dt_aw < monday_aw:
            continue

        day_name = DAYS_NL[int(dt_aw.weekday())]

        if location == "bar":
            applicable_slots = bar_slots
        else:
            applicable_slots = CK_DEFAULT_SLOTS

        starts = [a for a, b in applicable_slots.get(day_name, [])]

        if time_str not in starts:
            continue

        iso = dt_aw.isocalendar()
        entries.append({
            "date": dt_aw.tz_convert(None),
            "time_from": time_str,
            "text": txt,
            "location": location,
            "iso_year": int(iso.year),
            "iso_week": int(iso.week),
            "day": day_name,
        })

    return entries


# ====================================
# Week- en indexhelpers
# ====================================

def compute_weeks(days_ahead: int, tz_str: str):
    """
    Maak alle roosterweken vanaf de huidige week tot en met
    de week waarin de opgegeven horizon eindigt.

    De beschikbare vrijwilligersdata heeft hier geen invloed op.
    """
    days_ahead = max(1, int(days_ahead))

    today = now_naive_in_tz(tz_str).normalize()
    start_monday = monday_of_week(today)

    horizon_end = today + pd.Timedelta(days=days_ahead - 1)
    end_monday = monday_of_week(horizon_end)

    mondays = pd.date_range(
        start=start_monday,
        end=end_monday,
        freq="7D",
    )

    pairs = []
    week_mondays = {}

    for monday in mondays:
        iso = monday.isocalendar()
        pair = (int(iso.year), int(iso.week))

        pairs.append(pair)
        week_mondays[pair] = monday

    return pairs, week_mondays


def build_match_index_for_overlap(df_program: pd.DataFrame) -> Dict[tuple, List[Tuple[int, str]]]:
    idx: Dict[tuple, List[Tuple[int, str]]] = {}
    for _, r in df_program.iterrows():
        y, w, d = int(r["ISO_Year"]), int(r["Week"]), r["Dag"]
        try:
            h, m = str(r["Tijd"]).split(":")
            tmin = int(h) * 60 + int(m)
        except Exception:
            continue
        team = str(r["HomeTeam"]).strip()
        if team:
            idx.setdefault((y, w, d), []).append((tmin, team))
    return idx


def build_activities_overlap_index(df: pd.DataFrame) -> Dict[tuple, List[Tuple[int, str]]]:
    idx: Dict[tuple, List[Tuple[int, str]]] = {}

    for _, r in df.iterrows():
        y, w, d = int(r["ISO_Year"]), int(r["Week"]), r["Dag"]

        try:
            h, m = r["Tijd"].split(":")
            tmin = int(h) * 60 + int(m)
        except Exception:
            continue

        txt = r["Activiteit"]

        if txt:
            idx.setdefault((y, w, d), []).append((tmin, txt))

    return idx


# ====================================
# Slotlogica
# ====================================

def merge_custom_slots_into_defaults(
    df_list,
    base_slots: Dict[str, List[Tuple[str, str]]],
    activities_df: Optional[pd.DataFrame] = None,
    *,
    fixed_activity_days=(),
) -> Tuple[Dict[str, List[Tuple[str, str]]], List[str]]:
    """
    Haalt custom diensten uit data en voegt ze toe aan base_slots.
    Inclusief chronologisch sorteren, overlapcorrectie en deduplicatie.
    Voor fixed_activity_days creëren activiteiten geen extra tijdslot.
    Geplande vrijwilligersdiensten mogen op iedere dag extra slots opleveren.
    Retourneert: (nieuwe_slots, warnings)
    """
    warnings = []
    slots = {d: list(v) for d, v in base_slots.items()}

    base_set = {
        (d, sv, st)
        for d, lst in base_slots.items()
        for (sv, st) in lst
    }

    for df in df_list:
        if df is None or df.empty:
            continue

        for _, r in df.iterrows():
            d = r.get("Dag")
            t_from = str(r.get("Tijd vanaf") or "").strip()
            t_to = str(r.get("Tijd tot") or "").strip()

            if not d or not t_from or not t_to:
                continue

            if d not in slots:
                slots[d] = []

            if (d, t_from, t_to) in base_set:
                continue

            new_from = _hhmm_to_minutes(t_from)
            new_to = _hhmm_to_minutes(t_to)

            if new_from < 0 or new_to <= new_from:
                continue

            adjusted_from = new_from
            adjusted_to = new_to

            for (sv, st) in slots[d]:
                sv_m = _hhmm_to_minutes(sv)
                st_m = _hhmm_to_minutes(st)

                if max(adjusted_from, sv_m) < min(adjusted_to, st_m):
                    if adjusted_from < sv_m:
                        adjusted_to = min(adjusted_to, sv_m)
                    else:
                        adjusted_from = max(adjusted_from, st_m)

            if adjusted_to <= adjusted_from:
                warnings.append(f"{d} {t_from}-{t_to} volledig overlapt met bestaand slot")
                continue

            new_slot = (
                f"{adjusted_from // 60:02d}:{adjusted_from % 60:02d}",
                f"{adjusted_to // 60:02d}:{adjusted_to % 60:02d}",
            )

            if new_slot not in slots[d]:
                slots[d].append(new_slot)

                if (adjusted_from != new_from) or (adjusted_to != new_to):
                    warnings.append(f"{d} {t_from}-{t_to} aangepast naar {new_slot[0]}-{new_slot[1]}")
                else:
                    warnings.append(f"{d} {t_from}-{t_to} toegevoegd als nieuw tijdslot")

    if activities_df is not None and not activities_df.empty:
        for _, r in activities_df.iterrows():
            d = r.get("Dag")
            t = str(r.get("Tijd") or "").strip()

            if not d or not t or d in fixed_activity_days:
                continue

            if d not in slots:
                slots[d] = []

            start = _hhmm_to_minutes(t)
            end = start + 30

            overlap = False
            for (sv, st) in slots[d]:
                sv_m = _hhmm_to_minutes(sv)
                st_m = _hhmm_to_minutes(st)

                if max(start, sv_m) < min(end, st_m):
                    overlap = True
                    break

            if overlap:
                continue

            new_slot = (
                f"{start // 60:02d}:{start % 60:02d}",
                f"{end // 60:02d}:{end % 60:02d}",
            )

            if new_slot not in slots[d]:
                slots[d].append(new_slot)
                warnings.append(f"📅 Activiteit slot toegevoegd: {d} {new_slot[0]}-{new_slot[1]}")

    for d in slots:
        day_slots = sorted(slots[d], key=lambda x: _hhmm_to_minutes(x[0]))

        merged = []
        for sv, st in day_slots:
            if not merged:
                merged.append((sv, st))
                continue

            prev_sv, prev_st = merged[-1]
            prev_end = _hhmm_to_minutes(prev_st)
            cur_start = _hhmm_to_minutes(sv)

            if cur_start < prev_end:
                sv = prev_st

            if _hhmm_to_minutes(st) <= _hhmm_to_minutes(sv):
                continue

            merged.append((sv, st))

        slots[d] = merged
        warnings = list(dict.fromkeys(warnings))

    return slots, warnings


# ====================================
# Matrix builders
# ====================================

def build_empty_matrix(slots: Dict[str, List[Tuple[str, str]]],
                       tz_str: str,
                       days_subset=None,
                       horizon_weeks_if_empty=4,
                       weeks_pairs=None,
                       week_mondays=None) -> pd.DataFrame:
    if weeks_pairs is None or week_mondays is None:
        raise ValueError("weeks_pairs en week_mondays zijn verplicht")

    def week_label(pair: Tuple[int, int]) -> str:
        y, w = pair
        return f"{y}-W{w:02d}"

    days_to_use = DAYS_NL if days_subset is None else [d for d in DAYS_NL if d in days_subset]
    rows = []
    for d in days_to_use:
        rows.append((d, "", "", ""))
        for (van, tot) in slots.get(d, []):
            for r in REGELS:
                rows.append((d, van, tot, r))

    matrix = pd.DataFrame(
        "",
        index=pd.MultiIndex.from_tuples(rows, names=["Dag", "Tijd-van", "Tijd-tot", "Regel"]),
        columns=[week_label(p) for p in weeks_pairs],
    )

    for p in weeks_pairs:
        mon = week_mondays[p]
        col = week_label(p)
        for d in days_to_use:
            day_date = (mon + pd.Timedelta(days=DAYS_NL.index(d))).strftime("%d-%b")
            matrix.loc[(d, "", "", ""), col] = f"{d} ({day_date})"

    return matrix


def build_roster_matrix(
    slots: Dict[str, List[Tuple[str, str]]],
    days_subset,
    weeks_pairs,
    week_mondays,
    tz_str: str,
) -> pd.DataFrame:
    return build_empty_matrix(
        slots=slots,
        tz_str=tz_str,
        days_subset=days_subset,
        horizon_weeks_if_empty=4,
        weeks_pairs=weeks_pairs,
        week_mondays=week_mondays,
    )


def build_activities_calendar_matrix(df_activities):
    if df_activities.empty:
        return pd.DataFrame()

    df = df_activities.copy()

    if "Date" not in df.columns:
        raise ValueError(f"'Date' kolom ontbreekt: {df.columns}")

    df["date"] = pd.to_datetime(df["Date"]).dt.date

    if "Tijd" in df.columns:
        df["text"] = (
            df["Tijd"].astype(str)
            + " "
            + df["Activiteit"].astype(str)
        )
    else:
        df["text"] = df["Activiteit"].astype(str)

    if "Tijd" in df.columns:
        df = df.sort_values(["date", "Tijd"])
    else:
        df = df.sort_values("date")

    grouped = df.groupby("date")["text"].apply(list)

    today = now_naive_in_tz(TZ).normalize()
    start = monday_of_week(today)

    last_date = pd.Timestamp(max(grouped.index))
    last_sunday = last_date + pd.Timedelta(
        days=6 - last_date.weekday()
    )

    end = max(
        last_sunday,
        start + pd.Timedelta(days=6),
    )

    all_dates = pd.date_range(
        start=start,
        end=end,
        freq="D",
    )

    matrix = pd.DataFrame(
        index=[0],
        columns=all_dates,
    )

    for d in all_dates:
        if d.date() in grouped:
            matrix[d] = "\n".join(grouped[d.date()])
        else:
            matrix[d] = ""

    matrix.insert(0, "Week", "")

    return matrix


# ====================================
# Matrix fillers
# ====================================

def fill_names(matrix: pd.DataFrame, df: pd.DataFrame,
               slots: Dict[str, List[Tuple[str, str]]]) -> List[str]:
    """
    Plaats namen in alle slots waarmee de dienst overlapt.
    Retourneert waarschuwingen voor diensten die niet geplaatst konden worden.
    """
    warnings_list: List[str] = []

    for _, r in df.iterrows():
        d = r.get("Dag")
        t_from = str(r.get("Tijd vanaf") or "").strip()
        t_to = str(r.get("Tijd tot") or "").strip()
        naam = str(r.get("Naam") or "").strip()

        date_obj = r.get("Datum")
        date_str = ""
        try:
            if isinstance(date_obj, pd.Timestamp):
                date_str = date_obj.strftime("%Y-%m-%d")
        except Exception:
            pass

        if not d or not t_from:
            continue

        try:
            w = int(r["Week"])
            y = int(r["ISO_Year"])
        except Exception:
            continue

        col = f"{y}-W{w:02d}"
        if col not in matrix.columns:
            continue

        rf = _hhmm_to_minutes(t_from)
        rt = _hhmm_to_minutes(t_to) if t_to else -1

        overlapped = []
        for (sv, st) in slots.get(d, []):
            sv_m = _hhmm_to_minutes(sv)
            st_m = _hhmm_to_minutes(st)
            if rf < 0 or sv_m < 0 or st_m <= sv_m:
                continue
            if rt > rf:
                if max(rf, sv_m) < min(rt, st_m):
                    overlapped.append((sv, st))
            else:
                if sv_m <= rf < st_m:
                    overlapped.append((sv, st))

        if not overlapped:
            beschrijving = f"{date_str} ({d}) {t_from}-{t_to}" if t_to else f"{date_str} ({d}) {t_from}"
            msg = f"{naam or '(naam onbekend)'} — {beschrijving} kon niet worden geplaatst"
            warnings_list.append(msg)
            continue

        if not naam:
            naam = "(naam onbekend)"

        for (sv, st) in overlapped:
            key = (d, sv, st, "Namen")
            if key not in matrix.index:
                beschrijving = f"{date_str} ({d}) {t_from}-{t_to}" if t_to else f"{date_str} ({d}) {t_from}"
                warnings_list.append(f"{naam} — {beschrijving} past niet in de roosterstructuur")
                continue
            cur = matrix.loc[key, col]
            matrix.loc[key, col] = (cur + "\n" + naam) if cur else naam

    return warnings_list


def fill_manual(matrix: pd.DataFrame, annotations, slots: Dict[str, List[Tuple[str, str]]]):
    for a in annotations:
        label = f'{a["iso_year"]}-W{a["iso_week"]:02d}'
        if label not in matrix.columns:
            continue

        tot = None
        for (v, t) in slots.get(a["day"], []):
            if v == a["time_from"]:
                tot = t
                break
        if tot is None:
            continue

        key = (a["day"], a["time_from"], tot, "Handmatig")
        if key not in matrix.index:
            continue

        cur = matrix.loc[key, label]
        txt = a["text"].strip()
        if txt:
            matrix.loc[key, label] = (cur + "\n" + txt) if cur else txt


def fill_schedule_items(
    matrix: pd.DataFrame,
    match_index,
    slots: Dict[str, List[Tuple[str, str]]],
    activities_overlap_index: Optional[
        Dict[tuple, List[Tuple[int, str]]]
    ] = None,
):
    """
    Vul afzonderlijke roosterregels met:

    - thuiswedstrijden op de regel 'Wedstrijden'
    - verenigingsactiviteiten op de regel 'Activiteiten'

    Activiteiten tonen hun werkelijke aanvangstijd.
    Activiteiten met tijd 00:00 worden als gehele-dagactiviteit
    weergegeven met een kalender-icoon.
    """
    weeks = {label: tuple(map(int, label.split("-W"))) for label in matrix.columns}

    if activities_overlap_index is None:
        activities_overlap_index = {}

    for (dag, van, tot, regel) in matrix.index:
        if not van or not tot:
            continue

        if regel not in ("Wedstrijden", "Activiteiten"):
            continue

        slot_start = _hhmm_to_minutes(van)
        slot_end = _hhmm_to_minutes(tot)

        if slot_start < 0 or slot_end <= slot_start:
            continue

        for label, (year, week) in weeks.items():
            key_index = (year, week, dag)

            if regel == "Wedstrijden":
                items = match_index.get(key_index, [])

                grouped_matches = {}

                for time_minutes, team in items:
                    if slot_start <= time_minutes < slot_end:
                        grouped_matches.setdefault(
                            time_minutes,
                            [],
                        ).append(team)

                if not grouped_matches:
                    continue

                lines = []

                for time_minutes in sorted(grouped_matches):
                    hour = time_minutes // 60
                    minute = time_minutes % 60
                    time_text = f"{hour:02d}:{minute:02d}"

                    teams = ", ".join(
                        grouped_matches[time_minutes]
                    )

                    lines.append(f"{time_text}: {teams}")

                row_key = (
                    dag,
                    van,
                    tot,
                    "Wedstrijden",
                )

                if row_key in matrix.index:
                    matrix.loc[row_key, label] = "\n".join(lines)

            elif regel == "Activiteiten":
                items = activities_overlap_index.get(
                    key_index,
                    [],
                )

                grouped_activities = {}

                for time_minutes, activity in items:
                    if time_minutes == 0:
                        first_slot = slots.get(dag, [])[0] if slots.get(dag) else None

                        if first_slot != (van, tot):
                            continue

                    elif not (
                        slot_start <= time_minutes < slot_end
                    ):
                        continue

                    grouped_activities.setdefault(
                        time_minutes,
                        [],
                    ).append(activity)

                if not grouped_activities:
                    continue

                lines = []

                for time_minutes in sorted(grouped_activities):
                    activities = ", ".join(
                        grouped_activities[time_minutes]
                    )

                    if time_minutes == 0:
                        lines.append(f"📅 {activities}")
                    else:
                        hour = time_minutes // 60
                        minute = time_minutes % 60
                        time_text = f"{hour:02d}:{minute:02d}"

                        lines.append(
                            f"{time_text}: {activities}"
                        )

                row_key = (
                    dag,
                    van,
                    tot,
                    "Activiteiten",
                )

                if row_key in matrix.index:
                    matrix.loc[row_key, label] = "\n".join(lines)


def apply_afgeschermd_overrides(matrix: pd.DataFrame,
                                 overrides: dict,
                                 location: str,
                                 debug: bool = False) -> List[str]:
    debug_lines = []
    applied_count = 0
    added_count = 0

    for (dag, van, tot, regel) in matrix.index:
        if regel != "Namen" or not van:
            continue

        for col in matrix.columns:
            cell = matrix.loc[(dag, van, tot, regel), col]

            y, w = map(int, col.split("-W"))
            try:
                monday = pd.Timestamp.fromisocalendar(y, w, 1)
                date = (monday + pd.Timedelta(days=DAYS_NL.index(dag))).strftime("%Y-%m-%d")
            except Exception:
                continue

            key = (date, van, location)

            if key not in overrides:
                continue

            names_override = overrides[key]
            names_existing = cell.split("\n") if cell else []

            afgeschermd_idx = [
                i for i, n in enumerate(names_existing)
                if n.strip().lower() == "afgeschermd"
            ]

            n = len(afgeschermd_idx)
            m = len(names_override)
            changed = False

            if n > 0:
                replace_count = min(n, m)

                for i in range(replace_count):
                    idx = afgeschermd_idx[i]
                    names_existing[idx] = names_override[i]

                applied_count += replace_count
                changed = replace_count > 0

                if debug and replace_count > 0:
                    debug_lines.append(f"[override] {location} {date} {van}: {replace_count}/{n} vervangen")

            elif m > 0:
                existing_set = {n.strip().lower() for n in names_existing if n.strip()}
                to_add = [n for n in names_override if n.strip().lower() not in existing_set]

                if to_add:
                    names_existing.extend(to_add)
                    added_count += len(to_add)
                    changed = True

                    if debug:
                        debug_lines.append(f"[override] {location} {date} {van}: {len(to_add)} toegevoegd")

            if changed:
                matrix.loc[(dag, van, tot, regel), col] = "\n".join(names_existing)

    if debug:
        debug_lines.append(f"Overrides toegepast ({location}): {applied_count} vervangen, {added_count} toegevoegd")

    return debug_lines


def prune_empty_subrows(matrix: pd.DataFrame) -> pd.DataFrame:
    """Verwijder lege subregels, behalve dag-headers en 'Namen'-regels."""
    keep_flags = []
    for idx in matrix.index:
        d, van, tot, regel = idx
        if not van and not tot and not regel:
            keep_flags.append(True)
            continue
        if regel == "Namen":
            keep_flags.append(True)
            continue
        row = matrix.loc[idx]
        has_content = any(bool(str(v)) for v in row.values)
        keep_flags.append(has_content)
    return matrix[keep_flags]


# ====================================
# Excel formatting
# ====================================

def format_sheet(ws, matrix: pd.DataFrame, slots: Dict[str, List[Tuple[str, str]]], tz_str: str):
    thin = Side(style="thin", color="FFAAAAAA")
    thick = Side(style="thick", color="FF000000")
    bold = Font(bold=True)
    wrap = Alignment(wrap_text=True, vertical="top")
    center = Alignment(horizontal="center", vertical="center")

    first_week_col_idx = 4

    day_last_row = {}
    for r_idx, (d, van, tot, regel) in enumerate(matrix.index, start=2):
        if van and regel in (
            "Handmatig",
            "Wedstrijden",
            "Activiteiten",
            "Namen",
        ):
            day_last_row[d] = r_idx

    for r_idx, (d, van, tot, regel) in enumerate(matrix.index, start=2):
        is_header = (van == "" and tot == "" and regel == "")
        for c_idx in range(1, ws.max_column + 1):
            cell = ws.cell(row=r_idx, column=c_idx)
            cell.border = Border(left=thin, right=thin, top=thin, bottom=thin)

            if is_header:
                fill = PatternFill(
                    start_color=DAY_COLORS.get(d, "FFFFFFFF"),
                    end_color=DAY_COLORS.get(d, "FFFFFFFF"),
                    fill_type="solid",
                )
                cell.fill = fill
                cell.font = bold
                cell.alignment = center
            else:
                if c_idx in (2, 3):
                    cell.font = Font(color="FF000000")
                    cell.alignment = wrap
                else:
                    if regel == "Handmatig":
                        cell.font = Font(color="FFCC0000")  # rood
                    elif regel == "Wedstrijden":
                        cell.font = Font(color="FF00B050")  # helder groen
                    elif regel == "Activiteiten":
                        cell.font = Font(color="FF0070C0")  # helder blauw
                    else:
                        cell.font = Font(color="FF000000")  # zwart
                    cell.alignment = wrap

        if r_idx in day_last_row.values():
            for c_idx in range(1, ws.max_column + 1):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.border = Border(
                    left=cell.border.left,
                    right=cell.border.right,
                    top=cell.border.top,
                    bottom=thick,
                )

    for j in range(first_week_col_idx, ws.max_column + 1):
        for r in range(1, ws.max_row + 1):
            cell = ws.cell(row=r, column=j)
            cell.border = Border(
                left=thick,
                right=cell.border.right,
                top=cell.border.top,
                bottom=cell.border.bottom,
            )

    ws.column_dimensions["A"].width = 12
    ws.column_dimensions["B"].width = 9
    ws.column_dimensions["C"].width = 9
    for col_cells in ws.iter_cols(min_col=first_week_col_idx, max_col=ws.max_column):
        max_len = 14
        for cell in col_cells:
            if cell.value:
                max_len = max(max_len, len(str(cell.value)))
        ws.column_dimensions[col_cells[0].column_letter].width = min(max(int(max_len * 0.75) + 2, 10), 24)

    now = now_naive_in_tz(tz_str)
    stamp = f"{now.day} {month_short_nl(now.month)} {now.strftime('%H:%M')}"
    a1 = ws.cell(row=1, column=1)
    a1.value = stamp
    try:
        a1.font = Font(italic=True, color="FF666666")
    except Exception:
        pass

    ws.freeze_panes = "D2"


def format_activities_calendar_sheet(ws, df, TZ):
    thin = Side(style="thin", color="000000")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    FIXED_MAX_COL = 8

    now = now_naive_in_tz(TZ)

    ts_cell = ws.cell(row=1, column=1)
    ts_cell.value = f"{now.day} {month_short_nl(now.month)} {now.strftime('%H:%M')}"
    ts_cell.font = Font(italic=True, color="FF666666")
    ts_cell.alignment = Alignment(horizontal="left", vertical="center")

    header_fill = PatternFill(start_color="FFD9D9D9", end_color="FFD9D9D9", fill_type="solid")

    for i, dag in enumerate(DAYS_NL, start=2):
        c = ws.cell(row=1, column=i)
        c.value = dag
        c.font = Font(bold=True, size=15)
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        c.border = border
        c.fill = header_fill

    ws.row_dimensions[1].height = 26

    ws.column_dimensions["A"].width = 14
    for col in range(2, 9):
        ws.column_dimensions[get_column_letter(col)].width = 28

    date_columns = list(df.columns[1:])

    activities_weeks = []
    for d in date_columns:
        iso = pd.Timestamp(d).isocalendar()
        pair = (iso.year, iso.week)
        if pair not in activities_weeks:
            activities_weeks.append(pair)

    row = 2
    col_index = 0
    week_index = 0

    while col_index < len(date_columns):
        header_row = row
        data_row = row + 1

        y, w = activities_weeks[week_index]
        week_label = f"{y}-W{w:02d}"

        color = WEEK_COLORS[week_index % len(WEEK_COLORS)]
        week_fill = PatternFill(start_color=color, end_color=color, fill_type="solid")

        ws.merge_cells(start_row=header_row, start_column=1, end_row=data_row, end_column=1)

        cell = ws.cell(row=header_row, column=1)
        cell.value = week_label
        cell.font = Font(bold=True)
        cell.alignment = Alignment(horizontal="center", vertical="center")
        cell.fill = week_fill
        cell.border = border

        ws.cell(row=data_row, column=1).fill = week_fill
        ws.cell(row=data_row, column=1).border = border

        for i in range(7):
            col = 2 + i
            hcell = ws.cell(row=header_row, column=col)
            dcell = ws.cell(row=data_row, column=col)

            hcell.fill = week_fill
            hcell.border = border
            hcell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            hcell.font = Font(bold=True, size=13)

            dcell.border = border
            dcell.alignment = Alignment(vertical="top", wrap_text=True)
            dcell.font = Font(
                color="FF0070C0",
                size=12
            )

            if col_index >= len(date_columns):
                hcell.value = ""
                dcell.value = ""
                continue

            d = pd.Timestamp(date_columns[col_index])
            iso = d.isocalendar()

            if (iso.year, iso.week) != (y, w):
                hcell.value = ""
                dcell.value = ""
                continue

            hcell.value = f"{d.day:02d} {month_short_nl(d.month)}"
            dcell.value = df.iloc[0, col_index + 1]

            col_index += 1

        ws.row_dimensions[header_row].height = 24
        ws.row_dimensions[data_row].height = 95

        row += 2
        week_index += 1

    extra_cols = ws.max_column - FIXED_MAX_COL
    if extra_cols > 0:
        ws.delete_cols(FIXED_MAX_COL + 1, extra_cols)

    ws.freeze_panes = "B2"


# ====================================
# Orchestration
# ====================================

def prepare_activities(use_activities: bool,
                       add_activities_sheet: bool,
                       days_ahead: int,
                       tz_str: str,
                       debug: bool = False,
                       stats: Optional[dict] = None):
    if stats is None:
        stats = new_sportlink_stats()

    df_activities = pd.DataFrame()
    activities_overlap_index = {}
    fetch_debug_lines = []

    if not (use_activities or add_activities_sheet):
        return df_activities, activities_overlap_index, fetch_debug_lines

    activities_url = build_activities_url(days_ahead, DEFAULT_CLIENT_ID)

    activities_json, activities_fetch_debug = http_get_json(activities_url, debug, stats)
    fetch_debug_lines.extend(activities_fetch_debug)

    df_activities = normalize_activities(activities_json, tz_str)
    df_activities = filter_from_current_week(df_activities, tz_str)

    if not df_activities.empty:
        activities_overlap_index = build_activities_overlap_index(df_activities)

    return df_activities, activities_overlap_index, fetch_debug_lines


def make_excel(df_bar, df_ck, annotations,
               days_ahead: int,
               use_matches=True,
               use_overrides=True,
               use_activities=True,
               add_activities_sheet=True,
               stats: Optional[dict] = None,
               *,
               add_bar_sheet=True,
               add_ck_sheet=True,
               temporary_saturday=None):
    if not (add_bar_sheet or add_ck_sheet or add_activities_sheet):
        raise ValueError("Selecteer minstens één tabblad.")

    if stats is None:
        stats = new_sportlink_stats()

    has_roster = add_bar_sheet or add_ck_sheet
    use_activities = has_roster and use_activities
    slot_warnings = []
    placement_warnings = []
    override_warnings = []
    override_error = None
    override_debug = []

    df_activities, activities_overlap_index, fetch_debug_lines = prepare_activities(
        use_activities=use_activities,
        add_activities_sheet=add_activities_sheet,
        days_ahead=days_ahead,
        tz_str=TZ,
        debug=debug_fetch,
        stats=stats,
    )

    rosters = []
    if add_bar_sheet:
        if temporary_saturday is None:
            temporary_saturday = temporary_bar_saturday_active()
        bar_slots, slot_warnings = merge_custom_slots_into_defaults(
            [df_bar],
            bar_default_slots(temporary_saturday),
            df_activities if use_activities else None,
            fixed_activity_days=("Zaterdag",) if temporary_saturday else (),
        )
        rosters.append(("BarRooster", "bar", df_bar, bar_slots, None))
    if add_ck_sheet:
        rosters.append(("CommissieKamer", "ck", df_ck, CK_DEFAULT_SLOTS, ["Zaterdag"]))

    if has_roster:
        weeks_pairs, week_mondays = compute_weeks(days_ahead=days_ahead, tz_str=TZ)

    if has_roster and use_overrides:
        overrides, override_warnings, override_error, override_debug = (
            load_afgeschermd_overrides_from_dropbox(debug_fetch)
        )

    match_overlap_index = {}
    if has_roster and use_matches:
        program_url = build_program_url(
            days_ahead,
            DEFAULT_CLIENT_ID,
            PROGRAM_FIELDS,
            eigenwedstrijden="JA",
            thuis="JA",
            uit="JA",
            gebruiklokaleteamgegevens="NEE",
        )
        program_json, program_fetch_debug = http_get_json(program_url, debug_fetch, stats)
        fetch_debug_lines.extend(program_fetch_debug)
        df_program = filter_from_current_week(normalize_program(program_json, TZ), TZ)
        match_overlap_index = build_match_index_for_overlap(df_program)

    bio = io.BytesIO()
    with pd.ExcelWriter(bio, engine="openpyxl") as writer:
        for sheet_name, location, duties, slots, roster_days in rosters:
            matrix = build_roster_matrix(slots, roster_days, weeks_pairs, week_mondays, TZ)
            placement_warnings.extend(fill_names(matrix, duties, slots))
            if use_overrides:
                override_debug.extend(
                    apply_afgeschermd_overrides(matrix, overrides, location, debug_fetch)
                )
            fill_manual(matrix, [a for a in annotations if a.get("location") == location], slots)
            if use_matches or use_activities:
                fill_schedule_items(matrix, match_overlap_index, slots, activities_overlap_index)

            matrix = prune_empty_subrows(matrix)
            if WEEK_LABEL == "short":
                short_labels = {f"{y}-W{w:02d}": f"Week {w}" for y, w in weeks_pairs}
                matrix = matrix.rename(columns=short_labels)

            matrix.to_excel(writer, sheet_name=sheet_name)
            ws = writer.sheets[sheet_name]
            ws.delete_cols(4)
            format_sheet(ws, matrix, slots, TZ)

        matrix_activities_calendar = (
            build_activities_calendar_matrix(df_activities) if add_activities_sheet else None
        )
        if matrix_activities_calendar is not None:
            sheet_name = "Activiteiten"

            matrix_activities_calendar.to_excel(
                writer,
                sheet_name=sheet_name,
                index=False,
                header=False,
            )

            ws_act = writer.sheets[sheet_name]
            if matrix_activities_calendar.empty:
                ws_act["A1"] = "Geen activiteiten gevonden in de gekozen periode."
            else:
                format_activities_calendar_sheet(ws_act, matrix_activities_calendar, TZ)

    bio.seek(0)
    return (
        bio,
        slot_warnings,
        placement_warnings,
        override_warnings,
        override_error,
        override_debug,
        fetch_debug_lines,
    )


# ====================================
# Streamlit UI
# ====================================

st.set_page_config(
    page_title=f"CKC Rooster generator v{__version__}",
    page_icon="🗓️",
    layout="centered",
)

st.markdown(
    f"""
    <style>
    .ckc-heading {{
        text-align: center;
        line-height: 1.2;
    }}
    .ckc-heading h1 {{
        font-size: 1.7rem;
        margin: 0;
        padding: 0;
    }}
    .ckc-version {{
        font-size: 0.85rem;
        opacity: 0.75;
    }}
    @media (max-width: 640px) {{
        [data-testid="stMainBlockContainer"],
        [data-testid="stAppViewContainer"] .block-container {{
            padding-top: 3.25rem;
        }}
        [data-testid="stMainBlockContainer"] [data-testid="stVerticalBlock"],
        [data-testid="stAppViewContainer"] .block-container [data-testid="stVerticalBlock"] {{
            gap: 0.65rem;
        }}
    }}
    </style>
    <div class="ckc-heading">
        <h1>CKC Rooster generator</h1>
        <div class="ckc-version">versie {__version__}</div>
    </div>
    """,
    unsafe_allow_html=True,
)

st.markdown('<div style="height: 0.75rem" aria-hidden="true"></div>', unsafe_allow_html=True)
st.markdown("**Excel-tabbladen**")
add_bar_sheet = st.checkbox("Bar rooster", value=True)
add_ck_sheet = st.checkbox("CommissieKamer rooster", value=True)
add_activities_sheet = st.checkbox("Activiteiten", value=True)
has_roster = add_bar_sheet or add_ck_sheet
has_selection = has_roster or add_activities_sheet

st.markdown('<div style="height: 0.75rem" aria-hidden="true"></div>', unsafe_allow_html=True)
st.markdown("**Opties**")
days_ahead = int(
    st.number_input(
        "Aantal dagen vooruit",
        min_value=1,
        max_value=365,
        value=DEFAULT_DAYS_AHEAD,
        step=1,
        help="Aantal dagen om diensten, wedstrijden en activiteiten op te halen.",
    )
)

use_dropbox = st.checkbox(
    "Handmatige invoer uit Dropbox",
    value=True,
    disabled=not has_roster,
)
use_matches = st.checkbox(
    "Wedstrijdinfo toevoegen",
    value=True,
    disabled=not has_roster,
)
use_overrides = st.checkbox(
    "Afgeschermd-overrides uit Dropbox",
    value=True,
    disabled=not has_roster,
)
use_activities = st.checkbox(
    "Verenigingsagenda toevoegen",
    value=True,
    disabled=not has_roster,
    help="Toont activiteiten als regel in de Bar- en CK-roosters.",
)

if st.checkbox("Sportlink-logboek (debugmodus)", key="debug_fetch"):
    st.cache_data.clear()
    debug_fetch = True
    st.info("Debugmodus actief (cache uitgeschakeld)")
else:
    debug_fetch = False

if not has_selection:
    st.info("Selecteer minstens één tabblad.")

st.markdown('<div style="height: 0.75rem" aria-hidden="true"></div>', unsafe_allow_html=True)
if st.button("Genereer rooster", use_container_width=True, disabled=not has_selection):
    try:
        with st.spinner("Ophalen en bouwen…"):
            # Leg de keuze vast bij de start, ook als het ophalen over middernacht loopt.
            temporary_saturday = temporary_bar_saturday_active()
            sportlink_stats = new_sportlink_stats()
            fetch_debug_lines = []

            roster_data = {}
            for selected, location, codes in (
                (add_bar_sheet, "bar", BAR_CODES),
                (add_ck_sheet, "ck", CK_CODES),
            ):
                if selected:
                    urls = build_urls(
                        codes,
                        days_ahead,
                        DEFAULT_CLIENT_ID,
                        weekoffset=WEEK_OFFSET,
                        fields=FIELDS,
                    )
                    duties, fetch_debug = fetch_all(urls, debug_fetch, sportlink_stats)
                    fetch_debug_lines.extend(fetch_debug)
                    roster_data[location] = filter_from_current_week(
                        normalize_dataframe(duties, TZ), TZ
                    )

            manual_text = ""
            if has_roster and use_dropbox:
                direct = _ensure_dropbox_direct(DROPBOX_INPUT_URL)
                try:
                    manual_text = session.get(direct, timeout=30).text
                except Exception:
                    manual_text = ""
                    st.warning("Dropbox handmatige input kon niet worden opgehaald.")

            annotations = parse_manual_text(manual_text, temporary_saturday=temporary_saturday)

            (
                xlsx,
                slot_warnings,
                placement_warnings,
                override_warnings,
                override_error,
                override_debug,
                make_excel_fetch_debug,
            ) = make_excel(
                roster_data.get("bar"),
                roster_data.get("ck"),
                annotations,
                days_ahead=days_ahead,
                use_matches=use_matches,
                use_overrides=use_overrides,
                use_activities=use_activities,
                add_activities_sheet=add_activities_sheet,
                stats=sportlink_stats,
                add_bar_sheet=add_bar_sheet,
                add_ck_sheet=add_ck_sheet,
                temporary_saturday=temporary_saturday,
            )

            fetch_debug_lines.extend(make_excel_fetch_debug)

        if slot_warnings:
            st.info("ℹ️ Tijdsloten automatisch toegevoegd:\n\n- " + "\n- ".join(slot_warnings))

        if placement_warnings:
            st.warning("⚠️ Niet alle diensten konden worden geplaatst:\n\n- " + "\n- ".join(placement_warnings))

        if override_warnings:
            st.warning(
                "⚠️ Ongeldige override regels overgeslagen:\n\n- " +
                "\n- ".join(override_warnings)
            )

        if override_error:
            st.error(override_error)

        if debug_fetch and override_debug:
            for msg in override_debug:
                st.write(msg)

        if debug_fetch and fetch_debug_lines:
            for msg in fetch_debug_lines:
                st.write(msg)

        retries = sportlink_stats["retries"]
        failures = sportlink_stats["failures"]

        if failures > 0:
            st.error(f"Sportlink status: probleem ({failures} fetch mislukt)")
        elif retries > 0:
            st.warning(f"Sportlink status: instabiel ({retries} retries nodig)")
        else:
            st.success("Sportlink status: OK")

        st.success("Klaar! Download hieronder het Excel-bestand.")
        st.download_button(
            "⬇️ Download rooster.xlsx",
            data=xlsx.getvalue(),
            file_name="rooster.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True,
        )

    except requests.HTTPError as e:
        st.error(f"Fout bij ophalen gegevens: {e}")
    except Exception as e:
        st.error(f"Er ging iets mis: {e}")



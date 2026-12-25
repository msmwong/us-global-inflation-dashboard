#!/usr/bin/env python3
"""
US & Global Inflation Monitor — Zero-Dependency Data Pipeline & Dashboard Builder.

Fetches live official inflation data from:
  - FRED (US CPI, Core CPI, PCE, Core PCE, PPI, Core PPI, Goods, Services,
    Shelter, OER, Rent, Services ex-Shelter, Dallas Trimmed PCE, Cleveland
    Trimmed/Median CPI, Atlanta Core Sticky CPI, Breakevens, UMich, NBER Recessions)
  - Federal Reserve Bank of Cleveland Inflation Nowcasting (historical pre-release
    nowcasts vs. actuals for US surprise tracking + live upcoming month nowcasts)
  - Eurostat (Eurozone HICP Headline & Core via prc_hicp_minr)
  - UK Office for National Statistics (ONS mm23 Headline & Core CPI)
  - Statistics Bureau of Japan / e-Stat (2025-Base Headline, Core ex-Fresh Food,
    Core-Core ex-Fresh Food & Energy, and SA MoM)
  - Bank of Canada Valet API (Headline CPI, CPI-Trim, CPI-Median, CPI Index)
  - Reserve Bank of Australia Table G1 (Headline & Trimmed Mean CPI) +
    OECD SDMX Monthly Australia CPI indicator
  - FairEconomy / ForexFactory Live Weekly Economic Calendar (G6 inflation consensus)
  - BEA Official Machine-Readable Release Schedule (US PCE / Core PCE dates)
  - High-Frequency & Leading US Signals: EIA weekly gas/diesel & daily WTI/NatGas/Broad USD +
    Regional Fed Prices Paid/Received (FRED), Zillow Observed Rent Index (ZORI), and Yahoo Finance
    daily commodities (RBOB Gasoline, Copper, Agriculture ETF)

Outputs:
  - data/inflation_data.json
  - data/weekly_email.html (Gmail-ready inline-CSS weekly digest)
  - index.html
  - us_global_inflation_dashboard.html
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import html as html_lib
import http.server
import io
import json
import math
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

START_DATE = "2004-01-01"
REPO_OWNER = "msmwong"
REPO_NAME = "us-global-inflation-dashboard"
WORKFLOW_FILE = "weekly-update.yml"
FRED_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={start_date}"
CLEVELAND_NOWCAST_YEAR_URL = (
    "https://www.clevelandfed.org/-/media/files/webcharts/inflationnowcasting/nowcast_year.json"
)
CLEVELAND_NOWCAST_MONTH_URL = (
    "https://www.clevelandfed.org/-/media/files/webcharts/inflationnowcasting/nowcast_month.json"
)
EUROSTAT_HICP_URL = (
    "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/prc_hicp_minr"
    "?geo=EA&coicop18=TOTAL&coicop18=TOT_X_NRG_FOOD&unit=RCH_A&unit=RCH_M&sinceTimePeriod={start_ym}"
)
ONS_CSV_URL = (
    "https://www.ons.gov.uk/generator?format=csv"
    "&uri=/economy/inflationandpriceindices/timeseries/{code}/mm23"
)
ESTAT_JP_YOY_URL = "https://www.e-stat.go.jp/stat-search/file-download?statInfId=000040482955&fileKind=1"
ESTAT_JP_SAMOM_URL = "https://www.e-stat.go.jp/stat-search/file-download?statInfId=000040482952&fileKind=1"
BOC_VALET_URL = (
    "https://www.bankofcanada.ca/valet/observations/"
    "STATIC_TOTALCPICHANGE,CPI_TRIM,CPI_MEDIAN,CPI_COMMON,V41690973/json?start_date={start_date}"
)
RBA_G1_URL = "https://www.rba.gov.au/statistics/tables/csv/g1-data.csv"
OECD_AUS_MONTHLY_URL = (
    "https://sdmx.oecd.org/public/rest/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,1.0/"
    "AUS.M.N.CPI.PA._T+_TXCP01_NRG.N.GY?startPeriod=2024-01&format=csvfile"
)
FF_CALENDAR_URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
BEA_RELEASE_DATES_URL = "https://apps.bea.gov/API/signup/release_dates.json"
BEA_UNDERLYING_PCE_URL = "https://apps.bea.gov/national/Release/XLS/Underlying/Section2All_xls.xlsx"
ZILLOW_ZORI_URL = "https://files.zillowstatic.com/research/public_csvs/zori/Metro_zori_uc_sfrcondomfr_sm_month.csv"
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?range={range_str}&interval={interval}"
DASHBOARD_URL = f"https://{REPO_OWNER}.github.io/{REPO_NAME}/"

# Confirmed official BLS 08:30 ET release schedules (2026-2027) for US CPI and PPI
BLS_CPI_SCHEDULE: List[Tuple[str, str]] = [
    ("2026-12-10", "Nov 2026"),
    ("2027-01-13", "Dec 2026"),
    ("2027-02-11", "Jan 2027"),
    ("2027-03-10", "Feb 2027"),
    ("2027-04-13", "Mar 2027"),
    ("2027-05-12", "Apr 2027"),
    ("2027-06-10", "May 2027"),
    ("2027-07-14", "Jun 2027"),
    ("2027-08-11", "Jul 2027"),
    ("2027-09-14", "Aug 2027"),
    ("2027-10-14", "Sep 2027"),
    ("2027-11-10", "Oct 2027"),
    ("2027-12-10", "Nov 2027"),
]

BLS_PPI_SCHEDULE: List[Tuple[str, str]] = [
    ("2026-12-15", "Nov 2026"),
    ("2027-01-14", "Dec 2026"),
    ("2027-02-12", "Jan 2027"),
    ("2027-03-12", "Feb 2027"),
    ("2027-04-14", "Mar 2027"),
    ("2027-05-13", "Apr 2027"),
    ("2027-06-11", "May 2027"),
    ("2027-07-15", "Jun 2027"),
    ("2027-08-12", "Jul 2027"),
    ("2027-09-10", "Aug 2027"),
    ("2027-10-15", "Sep 2027"),
    ("2027-11-12", "Oct 2027"),
    ("2027-12-15", "Nov 2027"),
]

FRED_SERIES: Dict[str, Dict[str, str]] = {
    "CPIAUCSL": {"name": "US Headline CPI (All Items, SA)", "units": "Index", "freq": "Monthly"},
    "CPILFESL": {"name": "US Core CPI (ex Food & Energy, SA)", "units": "Index", "freq": "Monthly"},
    "PCEPI": {"name": "US Headline PCE Price Index (SA)", "units": "Index", "freq": "Monthly"},
    "PCEPILFE": {"name": "US Core PCE Price Index (SA)", "units": "Index", "freq": "Monthly"},
    "PPIFIS": {"name": "US Headline PPI Final Demand (SA)", "units": "Index", "freq": "Monthly"},
    "PPIFES": {"name": "US Core PPI Final Demand (SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SAC": {"name": "US CPI Goods / Commodities (SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SACL1E": {"name": "US CPI Core Goods (ex Food & Energy, SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SAS": {"name": "US CPI Services (SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SASLE": {"name": "US CPI Core Services (ex Energy, SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SAH1": {"name": "US CPI Shelter (SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SEHC": {"name": "US CPI Owners' Equivalent Rent (SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SEHA": {"name": "US CPI Rent of Primary Residence (SA)", "units": "Index", "freq": "Monthly"},
    "CUSR0000SASL2RS": {"name": "US CPI Services ex-Shelter (Supercore, SA)", "units": "Index", "freq": "Monthly"},
    "PCETRIM12M159SFRBDAL": {"name": "Dallas Fed Trimmed Mean PCE (12M %)", "units": "Percent", "freq": "Monthly"},
    "PCETRIM1M158SFRBDAL": {"name": "Dallas Fed Trimmed Mean PCE (1M Ann %)", "units": "Percent", "freq": "Monthly"},
    "TRMMEANCPIM159SFRBCLE": {"name": "Cleveland Fed 16% Trimmed-Mean CPI (YoY %)", "units": "Percent", "freq": "Monthly"},
    "TRMMEANCPIM158SFRBCLE": {"name": "Cleveland Fed 16% Trimmed-Mean CPI (1M Ann %)", "units": "Percent", "freq": "Monthly"},
    "MEDCPIM159SFRBCLE": {"name": "Cleveland Fed Median CPI (YoY %)", "units": "Percent", "freq": "Monthly"},
    "MEDCPIM158SFRBCLE": {"name": "Cleveland Fed Median CPI (1M Ann %)", "units": "Percent", "freq": "Monthly"},
    "CORESTICKM159SFRBATL": {"name": "Atlanta Fed Core Sticky CPI (YoY %)", "units": "Percent", "freq": "Monthly"},
    "T5YIE": {"name": "5-Year Breakeven Inflation Rate", "units": "Percent", "freq": "Daily"},
    "T10YIE": {"name": "10-Year Breakeven Inflation Rate", "units": "Percent", "freq": "Daily"},
    "T5YIFR": {"name": "5Y5Y Forward Inflation Expectation Rate", "units": "Percent", "freq": "Daily"},
    "EXPINF1YR": {"name": "Cleveland Fed 1-Year Expected Inflation", "units": "Percent", "freq": "Monthly"},
    "EXPINF2YR": {"name": "Cleveland Fed 2-Year Expected Inflation", "units": "Percent", "freq": "Monthly"},
    "EXPINF5YR": {"name": "Cleveland Fed 5-Year Expected Inflation", "units": "Percent", "freq": "Monthly"},
    "EXPINF10YR": {"name": "Cleveland Fed 10-Year Expected Inflation", "units": "Percent", "freq": "Monthly"},
    "MICH": {"name": "UMich 1-Year Inflation Expectations", "units": "Percent", "freq": "Monthly"},
    "GASREGW": {"name": "US Regular Retail Gasoline Price ($/gal)", "units": "USD/gal", "freq": "Weekly"},
    "GASDESW": {"name": "US Retail Diesel Price ($/gal)", "units": "USD/gal", "freq": "Weekly"},
    "DCOILWTICO": {"name": "WTI Crude Oil Spot Price ($/bbl)", "units": "USD/bbl", "freq": "Daily"},
    "DHHNGSP": {"name": "Henry Hub Natural Gas Spot ($/MMBtu)", "units": "USD/MMBtu", "freq": "Daily"},
    "DTWEXBGS": {"name": "Nominal Broad US Dollar Index", "units": "Index", "freq": "Daily"},
    "PPCDISA066MSFRBNY": {"name": "Empire State Mfg Prices Paid (SA)", "units": "Diffusion", "freq": "Monthly"},
    "PPCDFSA066MSFRBPHI": {"name": "Philly Fed Mfg Prices Paid (SA)", "units": "Diffusion", "freq": "Monthly"},
    "PRCDISA066MSFRBNY": {"name": "Empire State Mfg Prices Received (SA)", "units": "Diffusion", "freq": "Monthly"},
    "PRCDFSA066MSFRBPHI": {"name": "Philly Fed Mfg Prices Received (SA)", "units": "Diffusion", "freq": "Monthly"},
    "USAUCSFRCONDOSMSAMID": {"name": "Zillow Home Value Index (US All Homes)", "units": "USD", "freq": "Monthly"},
    "USREC": {"name": "NBER Recession Indicator", "units": "Binary", "freq": "Monthly"},
}

MONTH_ABBR = {
    "JAN": "01", "FEB": "02", "MAR": "03", "APR": "04", "MAY": "05", "JUN": "06",
    "JUL": "07", "AUG": "08", "SEP": "09", "OCT": "10", "NOV": "11", "DEC": "12",
}


def fetch_bytes(
    url: str,
    timeout: int = 30,
    label: str = "",
    user_agent: Optional[str] = None,
) -> Tuple[bytes, str]:
    """Fetch raw bytes using curl (HTTP/2 -> HTTP/1.1 with retry), falling back to urllib."""
    curl_bin = shutil.which("curl")
    errors: List[str] = []

    if curl_bin:
        attempts = [
            ("--http2", "curl/http2", 1, 1.0),
            ("--http1.1", "curl/http1.1", 1, 2.5),
            ("--http1.1", "curl/http1.1", 2, 5.0),
            ("--http1.1", "curl/http1.1", 3, 0.0),
        ]
        for proto_flag, transport, attempt, delay in attempts:
            cmd = [
                curl_bin,
                "-fsSL",
                proto_flag,
                "--connect-timeout",
                "12",
                "--max-time",
                str(timeout),
            ]
            if user_agent:
                cmd.extend(["-H", f"User-Agent: {user_agent}"])
            cmd.append(url)
            try:
                proc = subprocess.run(cmd, capture_output=True, timeout=timeout + 5)
            except subprocess.TimeoutExpired:
                errors.append(f"{transport}#{attempt}: timeout")
                if delay > 0:
                    time.sleep(delay)
                continue
            if proc.returncode == 0 and proc.stdout:
                return proc.stdout, transport
            err = (proc.stderr.decode("utf-8", errors="replace") if proc.stderr else f"exit {proc.returncode}").strip()
            errors.append(f"{transport}#{attempt}: {err[:120]}")
            if delay > 0:
                time.sleep(delay)

    req = urllib.request.Request(url, headers={"User-Agent": user_agent or "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read()
            if data:
                return data, "urllib"
    except Exception as exc:
        errors.append(f"urllib: {exc}")

    raise RuntimeError(f"Failed to fetch {label or url}: " + " | ".join(errors))


def fetch_text(
    url: str,
    timeout: int = 30,
    label: str = "",
    encoding: str = "utf-8",
    user_agent: Optional[str] = None,
) -> Tuple[str, str]:
    raw, transport = fetch_bytes(url, timeout=timeout, label=label, user_agent=user_agent)
    return raw.decode(encoding, errors="replace"), transport


def parse_fred_csv(csv_text: str) -> List[Tuple[str, float]]:
    rows: List[Tuple[str, float]] = []
    reader = csv.reader(io.StringIO(csv_text))
    header = next(reader, None)
    if not header or len(header) < 2:
        return rows
    for row in reader:
        if len(row) < 2:
            continue
        date_str = row[0].strip()
        val_str = row[1].strip()
        if not date_str or not val_str or val_str == ".":
            continue
        try:
            val = float(val_str)
            if math.isfinite(val):
                rows.append((date_str, val))
        except ValueError:
            continue
    rows.sort(key=lambda x: x[0])
    return rows


def rnum(val: Optional[float], digits: int = 2) -> Optional[float]:
    if val is None or not math.isfinite(val):
        return None
    res = round(val, digits)
    return 0.0 if res == 0.0 else res


def rolling_mean(values: List[Optional[float]], window: int) -> List[Optional[float]]:
    out: List[Optional[float]] = []
    for i in range(len(values)):
        if i + 1 < window:
            out.append(None)
            continue
        sl = values[i + 1 - window : i + 1]
        if any(v is None for v in sl):
            out.append(None)
        else:
            out.append(sum(v for v in sl if v is not None) / window)
    return out


def mean_std(vals: List[float]) -> Tuple[Optional[float], Optional[float]]:
    if not vals:
        return None, None
    m = sum(vals) / len(vals)
    if len(vals) < 2:
        return m, None
    var = sum((x - m) ** 2 for x in vals) / (len(vals) - 1)
    return m, math.sqrt(var)


def classify_surprise(
    delta: Optional[float],
    mild_thresh: float = 0.03,
    strong_thresh: float = 0.08,
) -> Dict[str, str]:
    """Classify positive (hotter/upside) vs negative (cooler/downside) inflation surprise."""
    if delta is None or not math.isfinite(delta):
        return {"code": "na", "label": "N/A", "pill": "pill-neutral"}
    if delta >= strong_thresh:
        return {"code": "upside", "label": "Upside", "pill": "pill-alert"}
    if delta >= mild_thresh:
        return {"code": "mild_upside", "label": "Mild Upside", "pill": "pill-warn"}
    if delta <= -strong_thresh:
        return {"code": "downside", "label": "Downside", "pill": "pill-ok"}
    if delta <= -mild_thresh:
        return {"code": "mild_downside", "label": "Mild Downside", "pill": "pill-cool"}
    return {"code": "inline", "label": "In-Line", "pill": "pill-neutral"}


def compute_index_metrics(obs: List[Tuple[str, float]]) -> List[Dict[str, Any]]:
    """Given monthly (YYYY-MM-DD, index) observations, compute YoY, MoM, 3M SAAR, 6M SAAR, 3M MA of MoM."""
    by_date = dict(obs)
    dates = [d for d, _ in obs]
    vals = [v for _, v in obs]

    def shift_months(iso: str, delta_m: int) -> str:
        y, m, _ = map(int, iso.split("-"))
        total = y * 12 + (m - 1) + delta_m
        ny, nm = divmod(total, 12)
        return f"{ny:04d}-{nm + 1:02d}-01"

    def get_base(target_iso: str) -> Optional[float]:
        v = by_date.get(target_iso)
        if v is not None and v > 0:
            return v
        # Bridge a single missing interior survey month (e.g. Oct 2025 BLS CPI gap)
        v_prev = by_date.get(shift_months(target_iso, -1))
        v_next = by_date.get(shift_months(target_iso, 1))
        if v_prev is not None and v_next is not None and v_prev > 0 and v_next > 0:
            return math.sqrt(v_prev * v_next)
        return None

    moms: List[Optional[float]] = []
    yoys: List[Optional[float]] = []
    saar3s: List[Optional[float]] = []
    saar6s: List[Optional[float]] = []

    for d, cur in zip(dates, vals):
        p1 = get_base(shift_months(d, -1))
        p3 = get_base(shift_months(d, -3))
        p6 = get_base(shift_months(d, -6))
        p12 = get_base(shift_months(d, -12))
        mom = ((cur / p1) - 1.0) * 100.0 if (p1 and p1 > 0) else None
        s3 = (((cur / p3) ** 4) - 1.0) * 100.0 if (p3 and p3 > 0) else None
        s6 = (((cur / p6) ** 2) - 1.0) * 100.0 if (p6 and p6 > 0) else None
        yoy = ((cur / p12) - 1.0) * 100.0 if (p12 and p12 > 0) else None
        moms.append(mom)
        saar3s.append(s3)
        saar6s.append(s6)
        yoys.append(yoy)

    mom_ma3 = rolling_mean(moms, 3)
    mom_ma6 = rolling_mean(moms, 6)
    yoy_ma3 = rolling_mean(yoys, 3)

    rows: List[Dict[str, Any]] = []
    for i, d in enumerate(dates):
        # Prior 6M avg MoM (excluding current month) for statistical trend surprise
        prior_moms = [moms[j] for j in range(max(0, i - 6), i) if moms[j] is not None]
        prior_12m_moms = [moms[j] for j in range(max(0, i - 12), i) if moms[j] is not None]
        mom_surprise: Optional[float] = None
        mom_z: Optional[float] = None
        if moms[i] is not None and len(prior_moms) >= 3:
            pm6 = sum(prior_moms) / len(prior_moms)
            mom_surprise = moms[i] - pm6
        if moms[i] is not None and len(prior_12m_moms) >= 6:
            m12, sd12 = mean_std(prior_12m_moms)
            if m12 is not None and sd12 and sd12 > 1e-6:
                mom_z = (moms[i] - m12) / sd12
        momentum_gap = (saar3s[i] - yoys[i]) if (saar3s[i] is not None and yoys[i] is not None) else None
        rows.append(
            {
                "date": d,
                "level": rnum(vals[i], 3),
                "yoy": rnum(yoys[i], 2),
                "mom": rnum(moms[i], 2),
                "saar3": rnum(saar3s[i], 2),
                "saar6": rnum(saar6s[i], 2),
                "mom_ma3": rnum(mom_ma3[i], 2),
                "mom_ma6": rnum(mom_ma6[i], 2),
                "yoy_ma3": rnum(yoy_ma3[i], 2),
                "mom_vs_6m": rnum(mom_surprise, 2),
                "mom_z": rnum(mom_z, 2),
                "momentum_gap": rnum(momentum_gap, 2),
            }
        )
    return rows


def extract_recession_spans(usrec: List[Tuple[str, float]]) -> List[Dict[str, str]]:
    spans: List[Dict[str, str]] = []
    in_rec = False
    start = ""
    prev_date = ""
    for date_str, val in usrec:
        is_rec = val >= 0.5
        if is_rec and not in_rec:
            start = date_str
            in_rec = True
        elif not is_rec and in_rec:
            spans.append({"start": start, "end": date_str})
            in_rec = False
        prev_date = date_str
    if in_rec and start:
        spans.append({"start": start, "end": prev_date})
    return spans


def parse_cleveland_nowcast(json_text: str) -> Tuple[Dict[str, Dict[str, Optional[float]]], str]:
    """Parse Cleveland Fed nowcast_year.json or nowcast_month.json.

    Returns a dict keyed by 'YYYY-MM-01' containing pre-release final nowcasts,
    official actuals (when released), and computed surprises (actual - nowcast).
    """
    payload = json.loads(json_text)
    out: Dict[str, Dict[str, Optional[float]]] = {}
    as_of = ""

    name_map = {
        "CPI Inflation": "cpi_nc",
        "Core CPI Inflation": "core_cpi_nc",
        "PCE Inflation": "pce_nc",
        "Core PCE Inflation": "core_pce_nc",
        "Actual CPI Inflation": "cpi_act",
        "Actual Core CPI Inflation": "core_cpi_act",
        "Actual PCE Inflation": "pce_act",
        "Actual Core PCE Inflation": "core_pce_act",
    }

    for entry in payload:
        chart = entry.get("chart", {})
        sub = str(chart.get("subcaption", "")).strip()
        if chart.get("_comment"):
            as_of = str(chart["_comment"]).strip()
        if "-" not in sub:
            continue
        parts = sub.split("-")
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
            continue
        iso = f"{int(parts[0]):04d}-{int(parts[1]):02d}-01"
        rec: Dict[str, Optional[float]] = {k: None for k in name_map.values()}
        for ds in entry.get("dataset", []):
            sname = ds.get("seriesname", "").strip()
            key = name_map.get(sname)
            if not key:
                continue
            vals = []
            for d in ds.get("data", []):
                v = d.get("value")
                if v is not None and str(v).strip() != "":
                    try:
                        fv = float(v)
                        if math.isfinite(fv):
                            vals.append(fv)
                    except ValueError:
                        pass
            if vals:
                rec[key] = vals[-1]

        for base in ("cpi", "core_cpi", "pce", "core_pce"):
            act = rec.get(f"{base}_act")
            nc = rec.get(f"{base}_nc")
            rec[f"{base}_surp"] = (act - nc) if (act is not None and nc is not None) else None
        out[iso] = rec
    return out, as_of


def parse_eurostat_hicp(json_text: str) -> Dict[str, Dict[str, Dict[str, float]]]:
    """Parse Eurostat JSON-stat 2.0 response from prc_hicp_minr.

    Returns nested dict: out[coicop][unit][YYYY-MM-01] = float.
    """
    j = json.loads(json_text)
    dims = j["id"]
    sizes = j["size"]
    dim_maps: Dict[str, Dict[int, str]] = {}
    for d in dims:
        idx_map = j["dimension"][d]["category"]["index"]
        dim_maps[d] = {pos: code for code, pos in idx_map.items()}

    strides: List[int] = []
    acc = 1
    for s in reversed(sizes):
        strides.append(acc)
        acc *= s
    strides.reverse()

    out: Dict[str, Dict[str, Dict[str, float]]] = {}
    for flat_str, val in j.get("value", {}).items():
        if val is None:
            continue
        try:
            fv = float(val)
            if not math.isfinite(fv):
                continue
        except (TypeError, ValueError):
            continue
        rem = int(flat_str)
        coords: Dict[str, str] = {}
        for d, st in zip(dims, strides):
            pos, rem = divmod(rem, st)
            coords[d] = dim_maps[d][pos]
        t = coords.get("time", "")
        if len(t) == 7 and t[4] == "-":
            iso = f"{t}-01"
            coicop = coords.get("coicop18", "")
            unit = coords.get("unit", "")
            out.setdefault(coicop, {}).setdefault(unit, {})[iso] = fv
    return out


def parse_ons_mm23_csv(csv_text: str, start_date: str = START_DATE) -> Dict[str, float]:
    """Parse ONS mm23 CSV rows like '"2026 OCT","3.6"' into {YYYY-MM-01: float}."""
    out: Dict[str, float] = {}
    reader = csv.reader(io.StringIO(csv_text))
    for row in reader:
        if len(row) < 2:
            continue
        period = row[0].strip().upper()
        val_str = row[1].strip()
        parts = period.split()
        if len(parts) == 2 and parts[0].isdigit() and len(parts[0]) == 4 and parts[1] in MONTH_ABBR:
            iso = f"{parts[0]}-{MONTH_ABBR[parts[1]]}-01"
            if iso < start_date:
                continue
            try:
                fv = float(val_str)
                if math.isfinite(fv):
                    out[iso] = fv
            except ValueError:
                continue
    return out


def parse_estat_jp_csv(
    raw_bytes: bytes,
    target_codes: Dict[str, str],
    start_date: str = START_DATE,
) -> Dict[str, Dict[str, float]]:
    """Parse Japan e-Stat 2025-base CPI CSV matching Group/Item code row (row 2).

    target_codes maps output key -> e-Stat 4-digit code (e.g. '0001', '0161', '0178').
    """
    text = raw_bytes.decode("cp932", errors="replace") if b"\x82" in raw_bytes[:500] else raw_bytes.decode("utf-8", errors="replace")
    rows = list(csv.reader(io.StringIO(text)))
    col_indices: Dict[str, int] = {}
    # Search rows 1..4 for code row
    for r in rows[:5]:
        for idx, cell in enumerate(r):
            c = cell.strip()
            for out_key, code in target_codes.items():
                if c == code and out_key not in col_indices:
                    col_indices[out_key] = idx

    out: Dict[str, Dict[str, float]] = {k: {} for k in target_codes}
    for r in rows[4:]:
        if not r:
            continue
        ym = r[0].strip()
        if len(ym) == 6 and ym.isdigit():
            iso = f"{ym[:4]}-{ym[4:6]}-01"
            if iso < start_date:
                continue
            for out_key, col_i in col_indices.items():
                if col_i < len(r):
                    vs = r[col_i].strip()
                    if vs and vs not in ("-", "...", "x"):
                        try:
                            fv = float(vs)
                            if math.isfinite(fv):
                                out[out_key][iso] = fv
                        except ValueError:
                            pass
    return out


def parse_boc_valet(json_text: str) -> Dict[str, Dict[str, float]]:
    j = json.loads(json_text)
    keys = ["STATIC_TOTALCPICHANGE", "CPI_TRIM", "CPI_MEDIAN", "CPI_COMMON", "V41690973"]
    out: Dict[str, Dict[str, float]] = {k: {} for k in keys}
    for obs in j.get("observations", []):
        d = obs.get("d", "")
        if len(d) != 10:
            continue
        for k in keys:
            cell = obs.get(k)
            if isinstance(cell, dict) and cell.get("v") not in (None, ""):
                try:
                    fv = float(cell["v"])
                    if math.isfinite(fv):
                        out[k][d] = fv
                except ValueError:
                    pass
    return out


def parse_rba_g1(csv_text: str, start_date: str = START_DATE) -> Dict[str, Dict[str, float]]:
    """Parse RBA Table G1 quarterly inflation CSV."""
    rows = list(csv.reader(io.StringIO(csv_text)))
    sid_row_idx = -1
    for i, r in enumerate(rows[:20]):
        if r and "Series ID" in r[0]:
            sid_row_idx = i
            break
    if sid_row_idx < 0:
        raise RuntimeError("RBA Table G1: could not locate Series ID row.")

    col_map: Dict[str, int] = {c.strip(): idx for idx, c in enumerate(rows[sid_row_idx])}
    wanted = ["GCPIAGYP", "GCPIOCPMTMYP", "GCPIOCPMWMYP", "GCPIAGSAQP", "GCPIAGQP"]
    out: Dict[str, Dict[str, float]] = {k: {} for k in wanted}

    for r in rows[sid_row_idx + 1 :]:
        if not r or "/" not in r[0]:
            continue
        parts = r[0].strip().split("/")
        if len(parts) != 3:
            continue
        try:
            dd, mm, yyyy = int(parts[0]), int(parts[1]), int(parts[2])
        except ValueError:
            continue
        iso = f"{yyyy:04d}-{mm:02d}-01"
        if iso < start_date:
            continue
        for k in wanted:
            idx = col_map.get(k)
            if idx is not None and idx < len(r):
                vs = r[idx].strip()
                if vs:
                    try:
                        fv = float(vs)
                        if math.isfinite(fv):
                            out[k][iso] = fv
                    except ValueError:
                        pass
    return out


def parse_oecd_aus_monthly(csv_text: str) -> Dict[str, Dict[str, float]]:
    """Parse OECD monthly Australia CPI YoY CSV."""
    reader = csv.DictReader(io.StringIO(csv_text))
    out: Dict[str, Dict[str, float]] = {"headline": {}, "core": {}}
    for row in reader:
        exp = row.get("EXPENDITURE", "").strip()
        tp = row.get("TIME_PERIOD", "").strip()
        val_s = row.get("OBS_VALUE", "").strip()
        if len(tp) == 7 and tp[4] == "-" and val_s:
            try:
                fv = float(val_s)
            except ValueError:
                continue
            iso = f"{tp}-01"
            if exp == "_T":
                out["headline"][iso] = fv
            elif exp == "_TXCP01_NRG":
                out["core"][iso] = fv
    return out


def build_country_series(
    code: str,
    name: str,
    target: float,
    target_label: str,
    source: str,
    freq: str,
    headline_yoy: Dict[str, float],
    core_yoy: Dict[str, float],
    headline_mom: Dict[str, float],
    core_label: str = "Core CPI",
    extra_latest: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Assemble standardized international country inflation time series & surprise stats."""
    dates = sorted(set(headline_yoy.keys()) | set(core_yoy.keys()))
    h_vals = [headline_yoy.get(d) for d in dates]
    c_vals = [core_yoy.get(d) for d in dates]
    h_ma3 = rolling_mean(h_vals, 3)
    c_ma3 = rolling_mean(c_vals, 3)

    rows: List[Dict[str, Any]] = []
    for i, d in enumerate(dates):
        hv = h_vals[i]
        cv = c_vals[i]
        mv = headline_mom.get(d)
        # Prior 3 observations average for headline & core trend surprise
        p3_h = [h_vals[j] for j in range(max(0, i - 3), i) if h_vals[j] is not None]
        p3_c = [c_vals[j] for j in range(max(0, i - 3), i) if c_vals[j] is not None]
        p12_h = [h_vals[j] for j in range(max(0, i - 12), i) if h_vals[j] is not None]
        h_surp = (hv - (sum(p3_h) / len(p3_h))) if (hv is not None and len(p3_h) >= 2) else None
        c_surp = (cv - (sum(p3_c) / len(p3_c))) if (cv is not None and len(p3_c) >= 2) else None
        h_z: Optional[float] = None
        if hv is not None and len(p12_h) >= 4:
            # Z-score of change in YoY vs trailing 12M YoY changes
            diffs = [
                h_vals[j] - h_vals[j - 1]
                for j in range(max(1, i - 12), i)
                if h_vals[j] is not None and h_vals[j - 1] is not None
            ]
            if i >= 1 and h_vals[i - 1] is not None and len(diffs) >= 4:
                cur_diff = hv - h_vals[i - 1]
                m_d, sd_d = mean_std(diffs)
                if m_d is not None and sd_d and sd_d > 1e-6:
                    h_z = (cur_diff - m_d) / sd_d

        rows.append(
            {
                "date": d,
                "headline_yoy": rnum(hv, 2),
                "core_yoy": rnum(cv, 2),
                "headline_mom": rnum(mv, 2),
                "headline_ma3": rnum(h_ma3[i], 2),
                "core_ma3": rnum(c_ma3[i], 2),
                "headline_surp": rnum(h_surp, 2),
                "core_surp": rnum(c_surp, 2),
                "headline_z": rnum(h_z, 2),
            }
        )

    valid_h = [r for r in rows if r["headline_yoy"] is not None]
    latest = valid_h[-1] if valid_h else {}
    prev = valid_h[-2] if len(valid_h) >= 2 else {}
    valid_c = [r for r in rows if r["core_yoy"] is not None]
    latest_c = valid_c[-1] if valid_c else {}

    # Composite surprise metric: weight core & headline surprise vs prior 3-period trend
    hs = latest.get("headline_surp")
    cs = latest_c.get("core_surp")
    if hs is not None and cs is not None:
        comp_surp = 0.5 * hs + 0.5 * cs
    else:
        comp_surp = hs if hs is not None else cs

    # If extra monthly indicator exists (Australia ABS/OECD monthly), factor it cleanly into display
    sig = classify_surprise(comp_surp, mild_thresh=0.10, strong_thresh=0.25)

    return {
        "code": code,
        "name": name,
        "target": target,
        "target_label": target_label,
        "source": source,
        "freq": freq,
        "core_label": core_label,
        "latest": {
            "date": latest.get("date"),
            "headline_yoy": latest.get("headline_yoy"),
            "prev_headline_yoy": prev.get("headline_yoy"),
            "core_yoy": latest_c.get("core_yoy"),
            "core_date": latest_c.get("date"),
            "headline_mom": latest.get("headline_mom"),
            "headline_ma3": latest.get("headline_ma3"),
            "core_ma3": latest_c.get("core_ma3"),
            "headline_surp": hs,
            "core_surp": cs,
            "composite_surp": rnum(comp_surp, 2),
            "headline_z": latest.get("headline_z"),
            "vs_target": rnum(
                (latest["headline_yoy"] - target) if latest.get("headline_yoy") is not None else None, 2
            ),
            "signal": sig,
            "extra_monthly": extra_latest,
        },
        "rows": rows,
    }


def latest_pair(rows: List[Dict[str, Any]], key: str) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    valid = [r for r in rows if r.get(key) is not None]
    if not valid:
        return None, None
    return valid[-1], (valid[-2] if len(valid) >= 2 else None)


CURRENCY_TO_G6: Dict[str, Tuple[str, str]] = {
    "USD": ("US", "United States"),
    "EUR": ("EA", "Eurozone"),
    "GBP": ("UK", "United Kingdom"),
    "JPY": ("JP", "Japan"),
    "CAD": ("CA", "Canada"),
    "AUD": ("AU", "Australia"),
}

INFLATION_EVENT_KEYWORDS = (
    "cpi",
    "ppi",
    "pce",
    "inflation",
    "hicp",
    "import price",
    "export price",
    "producer price",
    "consumer price",
    "rpi",
    "trimmed mean",
    "gdp price",
)


def _parse_pct_num(val: Optional[str]) -> Optional[float]:
    if not val:
        return None
    m = re.search(r"[-+]?\d+(?:\.\d+)?", str(val).replace(",", ""))
    if not m:
        return None
    try:
        return float(m.group(0))
    except ValueError:
        return None


def _is_us_dst(d: dt.date) -> bool:
    """Return True if US Daylight Saving Time (EDT, UTC-4) is active on date d."""
    # 2nd Sunday in March
    mar1 = dt.date(d.year, 3, 1)
    dst_start = mar1 + dt.timedelta(days=((6 - mar1.weekday()) % 7) + 7)
    # 1st Sunday in November
    nov1 = dt.date(d.year, 11, 1)
    dst_end = nov1 + dt.timedelta(days=((6 - nov1.weekday()) % 7))
    return dst_start <= d < dst_end


def _et_to_utc(date_str: str, hour_et: int = 8, minute_et: int = 30) -> dt.datetime:
    d = dt.date.fromisoformat(date_str)
    offset_hours = 4 if _is_us_dst(d) else 5
    return dt.datetime(d.year, d.month, d.day, hour_et, minute_et, tzinfo=dt.timezone.utc) + dt.timedelta(hours=offset_hours)


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> dt.date:
    """Return the n-th (1-indexed) occurrence of weekday (0=Mon..6=Sun) in year/month."""
    first = dt.date(year, month, 1)
    delta = (weekday - first.weekday()) % 7
    return first + dt.timedelta(days=delta + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> dt.date:
    """Return the last occurrence of weekday (0=Mon..6=Sun) in year/month."""
    next_m = dt.date(year + (1 if month == 12 else 0), 1 if month == 12 else month + 1, 1)
    last_day = next_m - dt.timedelta(days=1)
    delta = (last_day.weekday() - weekday) % 7
    return last_day - dt.timedelta(days=delta)


def _prev_month_label(year: int, month: int) -> Tuple[str, str]:
    """Return (YYYY-MM-01, 'Mon YYYY') for the month preceding (year, month)."""
    py, pm = (year - 1, 12) if month == 1 else (year, month - 1)
    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    return f"{py:04d}-{pm:02d}-01", f"{months[pm - 1]} {py}"


def _ref_label_to_iso(ref_label: str) -> Optional[str]:
    parts = ref_label.strip().split()
    if len(parts) != 2:
        return None
    m_code = MONTH_ABBR.get(parts[0][:3].upper())
    if not m_code or not parts[1].isdigit():
        return None
    return f"{parts[1]}-{m_code}-01"


def parse_ff_inflation_calendar(json_text: str, now_utc: dt.datetime) -> List[Dict[str, Any]]:
    """Parse FairEconomy / ForexFactory weekly JSON feed for G6 inflation events & consensus."""
    raw = json.loads(json_text)
    if not isinstance(raw, list):
        return []
    out: List[Dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        ccy = str(item.get("country", "")).upper().strip()
        if ccy not in CURRENCY_TO_G6:
            continue
        title = str(item.get("title", "")).strip()
        tl = title.lower()
        if not any(kw in tl for kw in INFLATION_EVENT_KEYWORDS):
            continue
        raw_dt = str(item.get("date", "")).strip()
        if not raw_dt:
            continue
        try:
            ev_dt = dt.datetime.fromisoformat(raw_dt)
            if ev_dt.tzinfo is None:
                ev_dt = ev_dt.replace(tzinfo=dt.timezone.utc)
            ev_utc = ev_dt.astimezone(dt.timezone.utc)
        except ValueError:
            continue

        ev_hkt = ev_utc + dt.timedelta(hours=8)
        eco_code, eco_name = CURRENCY_TO_G6[ccy]
        impact = str(item.get("impact", "Low")).strip() or "Low"
        forecast = str(item.get("forecast", "")).strip()
        previous = str(item.get("previous", "")).strip()
        f_num = _parse_pct_num(forecast)
        p_num = _parse_pct_num(previous)
        delta = rnum(f_num - p_num, 2) if (f_num is not None and p_num is not None) else None

        if delta is None:
            bias = {"code": "na", "label": "No Consensus", "pill": "pill-neutral"}
        elif delta >= 0.05:
            bias = {"code": "hotter", "label": f"Hotter ({delta:+.2f})", "pill": "pill-alert"}
        elif delta <= -0.05:
            bias = {"code": "cooler", "label": f"Cooler ({delta:+.2f})", "pill": "pill-ok"}
        else:
            bias = {"code": "flat", "label": "In-Line vs Prior", "pill": "pill-neutral"}

        hours_away = round((ev_utc - now_utc).total_seconds() / 3600.0, 1)
        status = "upcoming" if ev_utc > now_utc else "released"
        out.append(
            {
                "date_utc": ev_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "date_hkt": ev_hkt.strftime("%a %b %d, %H:%M HKT"),
                "date_iso": ev_utc.strftime("%Y-%m-%d"),
                "economy_code": eco_code,
                "economy_name": eco_name,
                "currency": ccy,
                "title": title,
                "impact": impact,
                "forecast": forecast or "—",
                "previous": previous or "—",
                "forecast_num": rnum(f_num, 2),
                "previous_num": rnum(p_num, 2),
                "implied_delta": delta,
                "implied_bias": bias,
                "status": status,
                "hours_away": hours_away,
            }
        )
    out.sort(key=lambda r: (r["date_utc"], r["economy_code"], r["title"]))
    return out


def parse_bea_pce_dates(json_text: str) -> List[str]:
    """Extract official BEA Personal Income and Outlays (US PCE / Core PCE) ISO UTC release timestamps."""
    data = json.loads(json_text)
    if not isinstance(data, dict):
        return []
    entry = data.get("Personal Income and Outlays", {})
    dates = entry.get("release_dates", []) if isinstance(entry, dict) else []
    cleaned = []
    for ds in dates:
        try:
            parsed = dt.datetime.fromisoformat(str(ds).replace("Z", "+00:00"))
            cleaned.append(parsed.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        except ValueError:
            continue
    return sorted(set(cleaned))


def build_upcoming_major_schedule(
    now_utc: dt.datetime,
    bea_pce_dates: List[str],
    ff_events: List[Dict[str, Any]],
    nowcast_yoy: Dict[str, Dict[str, Optional[float]]],
    nowcast_mom: Dict[str, Dict[str, Optional[float]]],
    g6_countries: Dict[str, Dict[str, Any]],
    us_scorecard_by_key: Dict[str, Dict[str, Any]],
    horizon_days: int = 65,
) -> List[Dict[str, Any]]:
    """Build a 60-day major G6 inflation release schedule combining official dates, consensus, and Cleveland Fed nowcasts."""
    horizon_end = now_utc + dt.timedelta(days=horizon_days)
    items: List[Dict[str, Any]] = []
    seen_eco_month: set[Tuple[str, str, str]] = set()

    def fmt_hkt(u: dt.datetime) -> str:
        return (u + dt.timedelta(hours=8)).strftime("%a %b %d, %Y %H:%M HKT")

    def days_away_val(u: dt.datetime) -> int:
        return max(0, int(math.ceil((u - now_utc).total_seconds() / 86400.0)))

    def fmt_actual_g6(code: str) -> str:
        lat = g6_countries[code]["latest"]
        hl = lat.get("headline_yoy")
        cr = lat.get("core_yoy")
        parts = []
        if hl is not None:
            parts.append(f"HL {hl:.2f}%")
        if cr is not None:
            parts.append(f"Core {cr:.2f}%")
        return " / ".join(parts) if parts else "—"

    # 1. Include upcoming high/medium headline/core CPI/PCE/PPI releases from this week's live consensus calendar
    ff_by_slot: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for ev in ff_events:
        if ev["status"] != "upcoming":
            continue
        tl = ev["title"].lower()
        is_major_cpi = ("cpi" in tl or "pce" in tl or "ppi" in tl) and not any(
            skip in tl for skip in ("trimmed", "median", "common", "tokyo", "input", "output", "rpi", "import", "export")
        )
        if not is_major_cpi:
            continue
        # Group simultaneous releases (e.g., Headline + Core CPI at exact same timestamp)
        ff_by_slot.setdefault((ev["economy_code"], ev["date_utc"]), []).append(ev)

    for (eco_code, dt_utc_str), evs in ff_by_slot.items():
        ev_utc = dt.datetime.fromisoformat(dt_utc_str.replace("Z", "+00:00"))
        if ev_utc > horizon_end:
            continue
        ev_hkt = ev_utc + dt.timedelta(hours=8)
        ref_iso, ref_lbl = _prev_month_label(ev_utc.year, ev_utc.month)
        # Compact expectation string from live market consensus
        cons_bits = []
        primary_title = evs[0]["title"]
        for e in evs:
            if e["forecast"] != "—":
                short_t = e["title"].replace("Core ", "Core ").replace(" y/y", " YoY").replace(" m/m", " MoM")
                cons_bits.append(f"{short_t}: {e['forecast']} (prior {e['previous']})")
            if "y/y" in e["title"].lower() and "core" not in e["title"].lower():
                primary_title = e["title"]
        kind = "PCE" if "pce" in primary_title.lower() else ("PPI" if "ppi" in primary_title.lower() else "CPI")
        seen_eco_month.add((eco_code, kind, ev_utc.strftime("%Y-%m")))
        items.append(
            {
                "date_utc": dt_utc_str,
                "date_hkt": fmt_hkt(ev_utc),
                "days_away": days_away_val(ev_utc),
                "economy_code": eco_code,
                "economy_name": g6_countries[eco_code]["name"],
                "release": primary_title if len(evs) == 1 else f"{g6_countries[eco_code]['name']} {kind} & Core {kind}",
                "ref_period": ref_lbl,
                "expectation": " · ".join(cons_bits[:3]) if cons_bits else "Consensus pending",
                "expectation_source": "Live Market Consensus",
                "schedule_source": "Live Calendar (Confirmed)",
                "latest_actual": fmt_actual_g6(eco_code),
                "impact": "High",
            }
        )

    # 2. US PCE & Core PCE from official live BEA release_dates.json
    pce_act = us_scorecard_by_key.get("pce", {})
    cpce_act = us_scorecard_by_key.get("core_pce", {})
    us_pce_actual_str = (
        f"PCE {pce_act['yoy']:.2f}% / Core {cpce_act['yoy']:.2f}%"
        if (pce_act.get("yoy") is not None and cpce_act.get("yoy") is not None)
        else fmt_actual_g6("US")
    )
    for iso_utc in bea_pce_dates:
        ev_utc = dt.datetime.fromisoformat(iso_utc.replace("Z", "+00:00"))
        if not (now_utc < ev_utc <= horizon_end):
            continue
        if ("US", "PCE", ev_utc.strftime("%Y-%m")) in seen_eco_month:
            continue
        ref_iso, ref_lbl = _prev_month_label(ev_utc.year, ev_utc.month)
        ny = nowcast_yoy.get(ref_iso, {})
        nm = nowcast_mom.get(ref_iso, {})
        if ny.get("core_pce_nc") is not None or ny.get("pce_nc") is not None:
            exp_bits = []
            if ny.get("pce_nc") is not None:
                m_str = f" ({nm['pce_nc']:+.2f}% MoM)" if nm.get("pce_nc") is not None else ""
                exp_bits.append(f"PCE {ny['pce_nc']:.2f}% YoY{m_str}")
            if ny.get("core_pce_nc") is not None:
                cm_str = f" ({nm['core_pce_nc']:+.2f}% MoM)" if nm.get("core_pce_nc") is not None else ""
                exp_bits.append(f"Core PCE {ny['core_pce_nc']:.2f}% YoY{cm_str}")
            exp_str = " · ".join(exp_bits)
            exp_src = "Cleveland Fed Nowcast"
        else:
            exp_str = "Nowcast / consensus opens closer to release"
            exp_src = "BEA Official Schedule"
        seen_eco_month.add(("US", "PCE", ev_utc.strftime("%Y-%m")))
        items.append(
            {
                "date_utc": iso_utc,
                "date_hkt": fmt_hkt(ev_utc),
                "days_away": days_away_val(ev_utc),
                "economy_code": "US",
                "economy_name": "United States",
                "release": "US PCE & Core PCE Price Index (Fed Target)",
                "ref_period": ref_lbl,
                "expectation": exp_str,
                "expectation_source": exp_src,
                "schedule_source": "BEA Official API",
                "latest_actual": us_pce_actual_str,
                "impact": "High",
            }
        )

    # 3. US CPI & Core CPI from confirmed BLS schedule (paired with Cleveland Fed Nowcast)
    for rel_date_str, ref_lbl in BLS_CPI_SCHEDULE:
        ev_utc = _et_to_utc(rel_date_str, 8, 30)
        if not (now_utc < ev_utc <= horizon_end):
            continue
        if ("US", "CPI", ev_utc.strftime("%Y-%m")) in seen_eco_month:
            continue
        ref_iso = _ref_label_to_iso(ref_lbl) or ""
        ny = nowcast_yoy.get(ref_iso, {})
        nm = nowcast_mom.get(ref_iso, {})
        if ny.get("core_cpi_nc") is not None or ny.get("cpi_nc") is not None:
            exp_bits = []
            if ny.get("cpi_nc") is not None:
                m_str = f" ({nm['cpi_nc']:+.2f}% MoM)" if nm.get("cpi_nc") is not None else ""
                exp_bits.append(f"CPI {ny['cpi_nc']:.2f}% YoY{m_str}")
            if ny.get("core_cpi_nc") is not None:
                cm_str = f" ({nm['core_cpi_nc']:+.2f}% MoM)" if nm.get("core_cpi_nc") is not None else ""
                exp_bits.append(f"Core CPI {ny['core_cpi_nc']:.2f}% YoY{cm_str}")
            exp_str = " · ".join(exp_bits)
            exp_src = "Cleveland Fed Nowcast"
        else:
            exp_str = "Nowcast / consensus opens closer to release"
            exp_src = "BLS Official Schedule"
        seen_eco_month.add(("US", "CPI", ev_utc.strftime("%Y-%m")))
        items.append(
            {
                "date_utc": ev_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "date_hkt": fmt_hkt(ev_utc),
                "days_away": days_away_val(ev_utc),
                "economy_code": "US",
                "economy_name": "United States",
                "release": "US CPI & Core CPI",
                "ref_period": ref_lbl,
                "expectation": exp_str,
                "expectation_source": exp_src,
                "schedule_source": "BLS Official Schedule",
                "latest_actual": fmt_actual_g6("US"),
                "impact": "High",
            }
        )

    # 4. US PPI Final Demand from confirmed BLS schedule
    ppi_act = us_scorecard_by_key.get("ppi", {})
    cppi_act = us_scorecard_by_key.get("core_ppi", {})
    us_ppi_actual_str = (
        f"PPI {ppi_act['yoy']:.2f}% / Core {cppi_act['yoy']:.2f}%"
        if (ppi_act.get("yoy") is not None and cppi_act.get("yoy") is not None)
        else "—"
    )
    for rel_date_str, ref_lbl in BLS_PPI_SCHEDULE:
        ev_utc = _et_to_utc(rel_date_str, 8, 30)
        if not (now_utc < ev_utc <= horizon_end):
            continue
        if ("US", "PPI", ev_utc.strftime("%Y-%m")) in seen_eco_month:
            continue
        seen_eco_month.add(("US", "PPI", ev_utc.strftime("%Y-%m")))
        items.append(
            {
                "date_utc": ev_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "date_hkt": fmt_hkt(ev_utc),
                "days_away": days_away_val(ev_utc),
                "economy_code": "US",
                "economy_name": "United States",
                "release": "US PPI & Core PPI Final Demand",
                "ref_period": ref_lbl,
                "expectation": "Consensus published week of release",
                "expectation_source": "BLS Official Schedule",
                "schedule_source": "BLS Official Schedule",
                "latest_actual": us_ppi_actual_str,
                "impact": "Medium",
            }
        )

    # 5. Next-60-day recurring G6 international inflation releases (Eurostat, UK ONS, Japan SBJ, Canada StatCan, Australia ABS)
    cur_y, cur_m = now_utc.year, now_utc.month
    months_to_scan = []
    for offset in range(0, 4):
        mm = ((cur_m - 1 + offset) % 12) + 1
        yy = cur_y + ((cur_m - 1 + offset) // 12)
        months_to_scan.append((yy, mm))

    for yy, mm in months_to_scan:
        ym = f"{yy:04d}-{mm:02d}"
        _, ref_lbl = _prev_month_label(yy, mm)

        # Eurozone Flash HICP (early month: ~Jan 6 in Jan, else 1st Wed/Tue around day 2-4, 10:00 UTC)
        if ("EA", "CPI", ym) not in seen_eco_month:
            ea_day = _nth_weekday(yy, mm, 2, 1)  # 1st Wednesday
            if mm == 1 and ea_day.day < 5:
                ea_day = dt.date(yy, 1, 6)
            ea_utc = dt.datetime(ea_day.year, ea_day.month, ea_day.day, 10, 0, tzinfo=dt.timezone.utc)
            if now_utc < ea_utc <= horizon_end:
                seen_eco_month.add(("EA", "CPI", ym))
                items.append(
                    {
                        "date_utc": ea_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "date_hkt": fmt_hkt(ea_utc),
                        "days_away": days_away_val(ea_utc),
                        "economy_code": "EA",
                        "economy_name": "Eurozone",
                        "release": "Eurozone Flash HICP & Core HICP",
                        "ref_period": ref_lbl,
                        "expectation": "Consensus published week of release",
                        "expectation_source": "Eurostat Cadence",
                        "schedule_source": "Est. Eurostat Cadence",
                        "latest_actual": fmt_actual_g6("EA"),
                        "impact": "High",
                    }
                )

        # UK CPI & Core CPI (3rd Wednesday, 07:00 UTC)
        if ("UK", "CPI", ym) not in seen_eco_month:
            uk_day = _nth_weekday(yy, mm, 2, 3)
            uk_utc = dt.datetime(uk_day.year, uk_day.month, uk_day.day, 7, 0, tzinfo=dt.timezone.utc)
            if now_utc < uk_utc <= horizon_end:
                seen_eco_month.add(("UK", "CPI", ym))
                items.append(
                    {
                        "date_utc": uk_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "date_hkt": fmt_hkt(uk_utc),
                        "days_away": days_away_val(uk_utc),
                        "economy_code": "UK",
                        "economy_name": "United Kingdom",
                        "release": "UK CPI & Core CPI",
                        "ref_period": ref_lbl,
                        "expectation": "Consensus published week of release",
                        "expectation_source": "UK ONS Cadence",
                        "schedule_source": "Est. ONS Cadence",
                        "latest_actual": fmt_actual_g6("UK"),
                        "impact": "High",
                    }
                )

        # Japan National CPI (3rd Friday 08:30 JST = prev day 23:30 UTC)
        if ("JP", "CPI", ym) not in seen_eco_month:
            jp_fri = _nth_weekday(yy, mm, 4, 3)
            if jp_fri.day < 18:
                jp_fri += dt.timedelta(days=7)
            jp_utc = dt.datetime(jp_fri.year, jp_fri.month, jp_fri.day, 0, 0, tzinfo=dt.timezone.utc) - dt.timedelta(minutes=30)
            if now_utc < jp_utc <= horizon_end:
                seen_eco_month.add(("JP", "CPI", ym))
                items.append(
                    {
                        "date_utc": jp_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "date_hkt": fmt_hkt(jp_utc),
                        "days_away": days_away_val(jp_utc),
                        "economy_code": "JP",
                        "economy_name": "Japan",
                        "release": "Japan National CPI & Core CPI (ex-Fresh Food)",
                        "ref_period": ref_lbl,
                        "expectation": "Consensus published week of release",
                        "expectation_source": "Japan SBJ Cadence",
                        "schedule_source": "Est. SBJ Cadence",
                        "latest_actual": fmt_actual_g6("JP"),
                        "impact": "High",
                    }
                )

        # Canada CPI & CPI-Trim (3rd Tuesday, 13:30 UTC)
        if ("CA", "CPI", ym) not in seen_eco_month:
            ca_tue = _nth_weekday(yy, mm, 1, 3)
            ca_utc = dt.datetime(ca_tue.year, ca_tue.month, ca_tue.day, 13, 30, tzinfo=dt.timezone.utc)
            if now_utc < ca_utc <= horizon_end:
                seen_eco_month.add(("CA", "CPI", ym))
                items.append(
                    {
                        "date_utc": ca_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "date_hkt": fmt_hkt(ca_utc),
                        "days_away": days_away_val(ca_utc),
                        "economy_code": "CA",
                        "economy_name": "Canada",
                        "release": "Canada CPI, CPI-Trim & CPI-Median",
                        "ref_period": ref_lbl,
                        "expectation": "Consensus published week of release",
                        "expectation_source": "StatCan / BoC Cadence",
                        "schedule_source": "Est. StatCan Cadence",
                        "latest_actual": fmt_actual_g6("CA"),
                        "impact": "High",
                    }
                )

        # Australia CPI (last Wednesday of month, 00:30 UTC = 08:30 HKT; Jan/Apr/Jul/Oct includes Quarterly)
        if ("AU", "CPI", ym) not in seen_eco_month:
            au_wed = _last_weekday(yy, mm, 2)
            au_utc = dt.datetime(au_wed.year, au_wed.month, au_wed.day, 0, 30, tzinfo=dt.timezone.utc)
            if now_utc < au_utc <= horizon_end:
                seen_eco_month.add(("AU", "CPI", ym))
                is_q = mm in (1, 4, 7, 10)
                q_num = {1: "Q4", 4: "Q1", 7: "Q2", 10: "Q3"}.get(mm, "")
                q_yr = yy - 1 if mm == 1 else yy
                rel_name = "Australia Quarterly & Monthly CPI (RBA Trimmed Mean)" if is_q else "Australia Monthly CPI Indicator"
                items.append(
                    {
                        "date_utc": au_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "date_hkt": fmt_hkt(au_utc),
                        "days_away": days_away_val(au_utc),
                        "economy_code": "AU",
                        "economy_name": "Australia",
                        "release": rel_name,
                        "ref_period": f"{q_num} {q_yr}" if is_q else ref_lbl,
                        "expectation": "Consensus published week of release",
                        "expectation_source": "ABS / RBA Cadence",
                        "schedule_source": "Est. ABS Cadence",
                        "latest_actual": fmt_actual_g6("AU"),
                        "impact": "High",
                    }
                )

    items.sort(key=lambda r: (r["date_utc"], r["economy_code"]))
    return items


def parse_zillow_zori_csv(csv_text: str) -> List[Tuple[str, float]]:
    """Parse Zillow Observed Rent Index (ZORI) national row into sorted [(YYYY-MM-01, usd), ...]."""
    reader = csv.reader(io.StringIO(csv_text))
    header = next(reader, None)
    if not header:
        return []
    date_cols: List[Tuple[int, str]] = []
    for idx, col in enumerate(header):
        c = col.strip()
        if re.match(r"^\d{4}-\d{2}-\d{2}$", c):
            date_cols.append((idx, c[:7] + "-01"))
    if not date_cols:
        return []
    name_idx = header.index("RegionName") if "RegionName" in header else 2
    type_idx = header.index("RegionType") if "RegionType" in header else 3
    for row in reader:
        if len(row) <= max(name_idx, type_idx):
            continue
        rname = row[name_idx].strip()
        rtype = row[type_idx].strip().lower()
        if rtype == "country" or rname == "United States":
            out: List[Tuple[str, float]] = []
            for ci, ym_iso in date_cols:
                if ci >= len(row):
                    continue
                raw_v = row[ci].strip()
                if not raw_v:
                    continue
                try:
                    out.append((ym_iso, float(raw_v)))
                except ValueError:
                    continue
            out.sort(key=lambda x: x[0])
            return out
    return []


def parse_yahoo_chart_json(raw_text: str) -> List[Tuple[str, float]]:
    """Parse Yahoo Finance v8 chart JSON into sorted unique-date [(YYYY-MM-DD, close), ...]."""
    payload = json.loads(raw_text)
    results = (payload.get("chart") or {}).get("result") or []
    if not results:
        return []
    res = results[0]
    timestamps = res.get("timestamp") or []
    quotes = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    closes = quotes.get("close") or []
    by_date: Dict[str, float] = {}
    for ts, cl in zip(timestamps, closes):
        if ts is None or cl is None:
            continue
        try:
            fval = float(cl)
            if not math.isfinite(fval):
                continue
            d_iso = dt.datetime.fromtimestamp(int(ts), tz=dt.timezone.utc).strftime("%Y-%m-%d")
            by_date[d_iso] = fval
        except (ValueError, TypeError, OverflowError):
            continue
    return sorted(by_date.items(), key=lambda x: x[0])


def fetch_yahoo_series(symbol: str, timeout: int = 20) -> Tuple[List[Tuple[str, float]], str]:
    """Fetch 10Y weekly history + 1M daily tail from Yahoo Finance and merge into one clean series."""
    enc_sym = urllib.parse.quote(symbol, safe="")
    wk_url = YAHOO_CHART_URL.format(symbol=enc_sym, range_str="10y", interval="1wk")
    wk_txt, tr = fetch_text(wk_url, timeout=timeout, label=f"Yahoo:{symbol}:10y", user_agent="Mozilla/5.0")
    wk_rows = parse_yahoo_chart_json(wk_txt)
    by_date = dict(wk_rows)
    try:
        d_url = YAHOO_CHART_URL.format(symbol=enc_sym, range_str="1mo", interval="1d")
        d_txt, _ = fetch_text(d_url, timeout=timeout, label=f"Yahoo:{symbol}:1mo", user_agent="Mozilla/5.0")
        for d_iso, val in parse_yahoo_chart_json(d_txt):
            by_date[d_iso] = val
    except Exception:
        pass
    return sorted(by_date.items(), key=lambda x: x[0]), tr


def _iso_to_date(iso: str) -> dt.date:
    y, m, d = iso.split("-")
    return dt.date(int(y), int(m), int(d))


def _week_monday_iso(iso: str) -> str:
    d = _iso_to_date(iso)
    mon = d - dt.timedelta(days=d.weekday())
    return mon.isoformat()


def _nearest_val_days_ago(
    rows: List[Tuple[str, float]],
    target_days: int,
    tol_days: int = 14,
) -> Optional[float]:
    if not rows:
        return None
    latest_d = _iso_to_date(rows[-1][0])
    target_d = latest_d - dt.timedelta(days=target_days)
    best_val: Optional[float] = None
    best_diff = tol_days + 1
    for d_iso, val in rows:
        diff = abs((_iso_to_date(d_iso) - target_d).days)
        if diff < best_diff:
            best_diff = diff
            best_val = val
    return best_val if best_diff <= tol_days else None


def _pct_change(cur: Optional[float], prev: Optional[float]) -> Optional[float]:
    if cur is None or prev is None or prev <= 0:
        return None
    return ((cur / prev) - 1.0) * 100.0


def _weekly_level_and_yoy(
    rows: List[Tuple[str, float]],
    min_date: str = "2014-01-01",
) -> Tuple[Dict[str, float], Dict[str, Optional[float]]]:
    """Bucket daily/weekly observations by ISO week Monday and compute 52-week YoY %."""
    wk_map: Dict[str, float] = {}
    for d_iso, val in rows:
        if d_iso < min_date:
            continue
        wk_map[_week_monday_iso(d_iso)] = val
    wks = sorted(wk_map.keys())
    yoy_map: Dict[str, Optional[float]] = {}
    for wk in wks:
        d = _iso_to_date(wk)
        prev_d = d - dt.timedelta(days=364)  # 52 weeks exact
        prev_val: Optional[float] = None
        for delta in (0, -7, 7, -14, 14):
            cand = (prev_d + dt.timedelta(days=delta)).isoformat()
            if cand in wk_map and wk_map[cand] > 0:
                prev_val = wk_map[cand]
                break
        cur_val = wk_map[wk]
        yoy_map[wk] = rnum(((cur_val / prev_val) - 1.0) * 100.0, 2) if (prev_val is not None and prev_val > 0) else None
    return wk_map, yoy_map


def _classify_hf_market_signal(
    chg_1m: Optional[float],
    yoy: Optional[float],
    invert: bool = False,
) -> Dict[str, str]:
    c1 = (-chg_1m if (invert and chg_1m is not None) else chg_1m)
    cy = (-yoy if (invert and yoy is not None) else yoy)
    if invert:
        if c1 is not None and c1 >= 1.5:
            return {"code": "upside", "label": "Upside (Weak USD)", "pill": "pill-alert"}
        if c1 is not None and c1 <= -1.5:
            return {"code": "downside", "label": "Easing (Strong USD)", "pill": "pill-ok"}
        if (c1 is not None and c1 >= 0.6) or (cy is not None and cy >= 3.0):
            return {"code": "mild_upside", "label": "Mild Upside", "pill": "pill-warn"}
        if (c1 is not None and c1 <= -0.6) or (cy is not None and cy <= -3.0):
            return {"code": "mild_downside", "label": "Mild Easing", "pill": "pill-cool"}
        return {"code": "inline", "label": "Neutral", "pill": "pill-neutral"}
    if c1 is not None and (c1 >= 5.0 or (c1 >= 2.5 and cy is not None and cy >= 8.0)):
        return {"code": "upside", "label": "Upside Pressure", "pill": "pill-alert"}
    if c1 is not None and (c1 <= -5.0 or (c1 <= -2.5 and cy is not None and cy <= -8.0)):
        return {"code": "downside", "label": "Easing", "pill": "pill-ok"}
    if c1 is not None and c1 >= 1.5:
        return {"code": "mild_upside", "label": "Mild Upside", "pill": "pill-warn"}
    if c1 is not None and c1 <= -1.5:
        return {"code": "mild_downside", "label": "Mild Easing", "pill": "pill-cool"}
    if cy is not None and cy >= 8.0:
        return {"code": "mild_upside", "label": "Elevated YoY", "pill": "pill-warn"}
    if cy is not None and cy <= -8.0:
        return {"code": "mild_downside", "label": "Soft YoY", "pill": "pill-cool"}
    return {"code": "inline", "label": "Neutral", "pill": "pill-neutral"}


def build_high_frequency_block(
    fred_raw: Dict[str, List[Tuple[str, float]]],
    zori_rows: List[Tuple[str, float]],
    yahoo_data: Dict[str, List[Tuple[str, float]]],
    us_metrics: Dict[str, List[Dict[str, Any]]],
) -> Dict[str, Any]:
    """Assemble High-Frequency & Leading US Inflation Indicators (energy, inputs/FX, shelter, regional Fed)."""
    gas_rows = fred_raw.get("GASREGW", [])
    diesel_rows = fred_raw.get("GASDESW", [])
    wti_rows = fred_raw.get("DCOILWTICO", [])
    natgas_rows = fred_raw.get("DHHNGSP", [])
    usd_rows = fred_raw.get("DTWEXBGS", [])
    zhvi_rows = fred_raw.get("USAUCSFRCONDOSMSAMID", [])
    ny_paid_rows = fred_raw.get("PPCDISA066MSFRBNY", [])
    ph_paid_rows = fred_raw.get("PPCDFSA066MSFRBPHI", [])
    ny_rec_rows = fred_raw.get("PRCDISA066MSFRBNY", [])
    ph_rec_rows = fred_raw.get("PRCDFSA066MSFRBPHI", [])

    rbob_rows = yahoo_data.get("RB=F", [])
    copper_rows = yahoo_data.get("HG=F", [])
    agri_rows = yahoo_data.get("DBA", [])

    # 1. Weekly Energy & Fuel chart series (2015+)
    gas_wk, gas_yoy_wk = _weekly_level_and_yoy(gas_rows)
    dsl_wk, dsl_yoy_wk = _weekly_level_and_yoy(diesel_rows)
    wti_wk, wti_yoy_wk = _weekly_level_and_yoy(wti_rows)
    rbob_wk, rbob_yoy_wk = _weekly_level_and_yoy(rbob_rows)
    ng_wk, _ = _weekly_level_and_yoy(natgas_rows)

    energy_dates = sorted(
        d for d in (set(gas_wk) | set(dsl_wk) | set(wti_wk) | set(rbob_wk))
        if d >= "2015-01-01"
    )
    energy_weekly = [
        {
            "date": d,
            "gas": rnum(gas_wk.get(d), 3),
            "gas_yoy": gas_yoy_wk.get(d),
            "diesel": rnum(dsl_wk.get(d), 3),
            "diesel_yoy": dsl_yoy_wk.get(d),
            "wti": rnum(wti_wk.get(d), 2),
            "wti_yoy": wti_yoy_wk.get(d),
            "rbob": rnum(rbob_wk.get(d), 3),
            "rbob_yoy": rbob_yoy_wk.get(d),
            "natgas": rnum(ng_wk.get(d), 2),
        }
        for d in energy_dates
    ]

    # 2. Weekly Inputs & FX Goods Pipeline series (2015+)
    cop_wk, cop_yoy_wk = _weekly_level_and_yoy(copper_rows)
    agr_wk, agr_yoy_wk = _weekly_level_and_yoy(agri_rows)
    usd_wk, usd_yoy_wk = _weekly_level_and_yoy(usd_rows)
    ppi_by_ym = {r["date"][:7]: r["yoy"] for r in us_metrics.get("ppi", []) if r.get("yoy") is not None}

    inputs_dates = sorted(
        d for d in (set(cop_wk) | set(agr_wk) | set(usd_wk))
        if d >= "2015-01-01"
    )
    inputs_weekly = []
    for d in inputs_dates:
        u_yoy = usd_yoy_wk.get(d)
        inputs_weekly.append(
            {
                "date": d,
                "copper": rnum(cop_wk.get(d), 3),
                "copper_yoy": cop_yoy_wk.get(d),
                "agri": rnum(agr_wk.get(d), 2),
                "agri_yoy": agr_yoy_wk.get(d),
                "usd": rnum(usd_wk.get(d), 2),
                "usd_yoy": u_yoy,
                "usd_inv_yoy": rnum(-u_yoy, 2) if u_yoy is not None else None,
                "ppi_yoy": ppi_by_ym.get(d[:7]),
            }
        )

    # 3. Monthly Shelter Pipeline: Zillow ZORI & ZHVI vs CPI Shelter / Rent / OER (2015+)
    zori_metrics = compute_index_metrics(zori_rows) if zori_rows else []
    zhvi_metrics = compute_index_metrics(zhvi_rows) if zhvi_rows else []
    zori_by_d = {r["date"]: r for r in zori_metrics}
    zhvi_by_d = {r["date"]: r for r in zhvi_metrics}
    shlt_by_d = {r["date"]: r for r in us_metrics.get("shelter", [])}
    rent_by_d = {r["date"]: r for r in us_metrics.get("rent", [])}
    oer_by_d = {r["date"]: r for r in us_metrics.get("oer", [])}

    shelter_dates = sorted(
        d for d in (set(zori_by_d) | set(zhvi_by_d) | set(shlt_by_d))
        if d >= "2015-01-01"
    )
    shelter_monthly = [
        {
            "date": d,
            "zori": rnum(zori_by_d[d]["level"], 0) if d in zori_by_d else None,
            "zori_yoy": zori_by_d[d]["yoy"] if d in zori_by_d else None,
            "zori_saar3": zori_by_d[d]["saar3"] if d in zori_by_d else None,
            "zhvi_yoy": zhvi_by_d[d]["yoy"] if d in zhvi_by_d else None,
            "cpi_shelter_yoy": shlt_by_d[d]["yoy"] if d in shlt_by_d else None,
            "cpi_rent_yoy": rent_by_d[d]["yoy"] if d in rent_by_d else None,
            "cpi_oer_yoy": oer_by_d[d]["yoy"] if d in oer_by_d else None,
        }
        for d in shelter_dates
    ]

    # 4. Monthly Mid-Month Corporate Pricing Pipeline: Empire State + Philly Fed
    ny_p_d = dict(ny_paid_rows)
    ph_p_d = dict(ph_paid_rows)
    ny_r_d = dict(ny_rec_rows)
    ph_r_d = dict(ph_rec_rows)
    cg_by_d = {r["date"]: r["yoy"] for r in us_metrics.get("core_goods", [])}
    ppi_by_d = {r["date"]: r["yoy"] for r in us_metrics.get("ppi", [])}

    pipe_dates = sorted(set(ny_p_d) | set(ph_p_d) | set(ny_r_d) | set(ph_r_d))
    pipeline_monthly = []
    for d in pipe_dates:
        p_vals = [v for v in (ny_p_d.get(d), ph_p_d.get(d)) if v is not None]
        r_vals = [v for v in (ny_r_d.get(d), ph_r_d.get(d)) if v is not None]
        pipeline_monthly.append(
            {
                "date": d,
                "ny_paid": rnum(ny_p_d.get(d), 1),
                "philly_paid": rnum(ph_p_d.get(d), 1),
                "avg_paid": rnum(sum(p_vals) / len(p_vals), 1) if p_vals else None,
                "ny_rec": rnum(ny_r_d.get(d), 1),
                "philly_rec": rnum(ph_r_d.get(d), 1),
                "avg_rec": rnum(sum(r_vals) / len(r_vals), 1) if r_vals else None,
                "core_goods_yoy": cg_by_d.get(d),
                "ppi_yoy": ppi_by_d.get(d),
            }
        )

    # 5. Build Scorecard rows
    def make_market_row(
        rid: str,
        name: str,
        ticker: str,
        category: str,
        category_label: str,
        freq: str,
        rows: List[Tuple[str, float]],
        prefix: str = "$",
        suffix: str = "",
        dec: int = 2,
        cpi_link: str = "",
        invert: bool = False,
    ) -> Optional[Dict[str, Any]]:
        if not rows:
            return None
        d_lat, v_lat = rows[-1]
        v_1m = _nearest_val_days_ago(rows, 30, tol_days=12)
        v_3m = _nearest_val_days_ago(rows, 91, tol_days=16)
        v_1y = _nearest_val_days_ago(rows, 365, tol_days=18)
        c1 = rnum(_pct_change(v_lat, v_1m), 2)
        c3 = rnum(_pct_change(v_lat, v_3m), 2)
        cy = rnum(_pct_change(v_lat, v_1y), 2)
        sig = _classify_hf_market_signal(c1, cy, invert=invert)
        return {
            "id": rid,
            "name": name,
            "ticker": ticker,
            "category": category,
            "category_label": category_label,
            "freq": freq,
            "date": d_lat,
            "latest_val": rnum(v_lat, dec),
            "latest_fmt": f"{prefix}{v_lat:,.{dec}f}{suffix}",
            "chg_1m": c1,
            "chg_3m": c3,
            "yoy": cy,
            "chg_1m_fmt": f"{c1:+.1f}%" if c1 is not None else "—",
            "chg_3m_fmt": f"{c3:+.1f}%" if c3 is not None else "—",
            "yoy_fmt": f"{cy:+.1f}%" if cy is not None else "—",
            "cpi_link": cpi_link,
            "invert_color": invert,
            "signal": sig,
        }

    scorecard: List[Dict[str, Any]] = []
    market_defs = [
        ("gasregw", "US Retail Regular Gasoline", "EIA / GASREGW", "energy", "Energy", "Weekly", gas_rows, "$", "/gal", 3, "Maps ~1:1 to CPI Motor Fuel (~3.5% wt)", False),
        ("gasdesw", "US Retail Diesel Fuel", "EIA / GASDESW", "energy", "Energy", "Weekly", diesel_rows, "$", "/gal", 3, "Freight & goods transport pass-through", False),
        ("wti", "WTI Crude Oil Spot", "EIA / DCOILWTICO", "energy", "Energy", "Daily", wti_rows, "$", "/bbl", 2, "Leads retail fuel & CPI Energy (1–3 wks)", False),
        ("rbob", "RBOB Gasoline Futures", "NYMEX / RB=F", "energy", "Energy", "Daily", rbob_rows, "$", "/gal", 3, "Wholesale fuel; leads pump prices 1–2 wks", False),
        ("natgas", "Henry Hub Natural Gas", "EIA / DHHNGSP", "energy", "Energy", "Daily", natgas_rows, "$", "/MMBtu", 2, "Leads CPI Utility Piped Gas Service", False),
        ("copper", "COMEX Copper Futures", "COMEX / HG=F", "inputs", "Inputs & FX", "Daily", copper_rows, "$", "/lb", 3, "Industrial metals & Core Goods PPI pulse", False),
        ("agri", "Agriculture Commodity Basket", "ETF / DBA", "inputs", "Inputs & FX", "Daily", agri_rows, "$", "", 2, "Grains, livestock & softs → CPI Food", False),
        ("usd", "Broad US Dollar Index", "Fed / DTWEXBGS", "inputs", "Inputs & FX", "Daily", usd_rows, "", "", 2, "Inverse: stronger USD cools import/goods prices", True),
    ]
    for args in market_defs:
        row_obj = make_market_row(*args)
        if row_obj:
            scorecard.append(row_obj)

    # Shelter rows: Zillow ZORI & ZHVI
    latest_shlt = us_metrics["shelter"][-1] if us_metrics.get("shelter") else None
    latest_rent = us_metrics["rent"][-1] if us_metrics.get("rent") else None
    cpi_shlt_yoy = latest_shlt["yoy"] if latest_shlt else None
    cpi_rent_yoy = latest_rent["yoy"] if latest_rent else None

    zori_lat = zori_metrics[-1] if zori_metrics else None
    zori_gap_pp: Optional[float] = None
    zori_sig = {"code": "inline", "label": "Unavailable", "pill": "pill-neutral"}
    if zori_lat:
        zy = zori_lat.get("yoy")
        zori_gap_pp = rnum(zy - cpi_shlt_yoy, 2) if (zy is not None and cpi_shlt_yoy is not None) else None
        if zori_gap_pp is not None and zori_gap_pp <= -0.50:
            zori_sig = {"code": "downside", "label": "Disinflationary Drag", "pill": "pill-ok"}
        elif zori_gap_pp is not None and zori_gap_pp >= 0.50:
            zori_sig = {"code": "upside", "label": "Upside Risk", "pill": "pill-alert"}
        else:
            zori_sig = {"code": "inline", "label": "In-Line w/ Shelter", "pill": "pill-neutral"}
        z_chg3 = rnum(((zori_lat["level"] / zori_metrics[-4]["level"]) - 1.0) * 100.0, 2) if len(zori_metrics) >= 4 else None
        scorecard.append(
            {
                "id": "zori",
                "name": "Zillow Asking Rents (ZORI)",
                "ticker": "Zillow US Metro",
                "category": "shelter",
                "category_label": "Shelter",
                "freq": "Monthly",
                "date": zori_lat["date"],
                "latest_val": rnum(zori_lat["level"], 0),
                "latest_fmt": f"${zori_lat['level']:,.0f}/mo",
                "chg_1m": zori_lat.get("mom"),
                "chg_3m": z_chg3,
                "yoy": zy,
                "chg_1m_fmt": f"{zori_lat['mom']:+.2f}%" if zori_lat.get("mom") is not None else "—",
                "chg_3m_fmt": f"{zori_lat['saar3']:.2f}% SAAR" if zori_lat.get("saar3") is not None else "—",
                "yoy_fmt": f"{zy:+.2f}%" if zy is not None else "—",
                "cpi_link": f"Leads CPI Shelter (~35% wt) by 9–12m ({zori_gap_pp:+.2f} pp vs CPI Shelter)" if zori_gap_pp is not None else "Leads CPI Shelter by 9–12m",
                "invert_color": False,
                "signal": zori_sig,
            }
        )

    zhvi_lat = zhvi_metrics[-1] if zhvi_metrics else None
    if zhvi_lat:
        hy = zhvi_lat.get("yoy")
        zhvi_sig = (
            {"code": "upside", "label": "Upside Pressure", "pill": "pill-warn"}
            if (hy is not None and hy >= 4.0)
            else {"code": "downside", "label": "Cooling", "pill": "pill-ok"}
            if (hy is not None and hy <= 1.0)
            else {"code": "inline", "label": "Moderate", "pill": "pill-neutral"}
        )
        scorecard.append(
            {
                "id": "zhvi",
                "name": "Zillow Home Value Index (ZHVI)",
                "ticker": "FRED / ZHVI",
                "category": "shelter",
                "category_label": "Shelter",
                "freq": "Monthly",
                "date": zhvi_lat["date"],
                "latest_val": rnum(zhvi_lat["level"], 0),
                "latest_fmt": f"${zhvi_lat['level']/1000:,.1f}k",
                "chg_1m": zhvi_lat.get("mom"),
                "chg_3m": zhvi_lat.get("saar3"),
                "yoy": hy,
                "chg_1m_fmt": f"{zhvi_lat['mom']:+.2f}%" if zhvi_lat.get("mom") is not None else "—",
                "chg_3m_fmt": f"{zhvi_lat['saar3']:.2f}% SAAR" if zhvi_lat.get("saar3") is not None else "—",
                "yoy_fmt": f"{hy:+.2f}%" if hy is not None else "—",
                "cpi_link": "Leads CPI Owners' Equivalent Rent (12–18m)",
                "invert_color": False,
                "signal": zhvi_sig,
            }
        )

    # Regional Fed Pricing Pipeline row(s)
    valid_pipe = [r for r in pipeline_monthly if r["avg_paid"] is not None]
    pipe_lat = valid_pipe[-1] if valid_pipe else None
    pipe_avg6: Optional[float] = None
    pipe_delta: Optional[float] = None
    pipe_sig = {"code": "inline", "label": "Steady", "pill": "pill-neutral"}
    if pipe_lat:
        prev6 = [r["avg_paid"] for r in valid_pipe[-7:-1] if r["avg_paid"] is not None]
        pipe_avg6 = rnum(sum(prev6) / len(prev6), 1) if prev6 else None
        pipe_delta = rnum(pipe_lat["avg_paid"] - pipe_avg6, 1) if pipe_avg6 is not None else None
        prev1 = valid_pipe[-2]["avg_paid"] if len(valid_pipe) >= 2 else None
        prev3 = valid_pipe[-4]["avg_paid"] if len(valid_pipe) >= 4 else None
        d1 = rnum(pipe_lat["avg_paid"] - prev1, 1) if prev1 is not None else None
        d3 = rnum(pipe_lat["avg_paid"] - prev3, 1) if prev3 is not None else None
        if (pipe_delta is not None and pipe_delta >= 5.0) or pipe_lat["avg_paid"] >= 50.0:
            pipe_sig = {"code": "upside", "label": "Hotter Pipeline", "pill": "pill-alert"}
        elif pipe_delta is not None and pipe_delta >= 2.0:
            pipe_sig = {"code": "mild_upside", "label": "Mild Upside", "pill": "pill-warn"}
        elif pipe_delta is not None and pipe_delta <= -5.0:
            pipe_sig = {"code": "downside", "label": "Cooling Pipeline", "pill": "pill-ok"}
        elif pipe_delta is not None and pipe_delta <= -2.0:
            pipe_sig = {"code": "mild_downside", "label": "Mild Cooling", "pill": "pill-cool"}
        scorecard.append(
            {
                "id": "fed_paid",
                "name": "Regional Fed Prices Paid (NY + Philly)",
                "ticker": "Empire + Philly Avg",
                "category": "pipeline",
                "category_label": "Pricing Pipeline",
                "freq": "Mid-Month",
                "date": pipe_lat["date"],
                "latest_val": pipe_lat["avg_paid"],
                "latest_fmt": f"{pipe_lat['avg_paid']:.1f}",
                "chg_1m": d1,
                "chg_3m": d3,
                "yoy": pipe_delta,
                "chg_1m_fmt": f"{d1:+.1f} pts" if d1 is not None else "—",
                "chg_3m_fmt": f"{d3:+.1f} pts" if d3 is not None else "—",
                "yoy_fmt": f"{pipe_delta:+.1f} vs 6M" if pipe_delta is not None else "—",
                "cpi_link": "Released mid-month (3–4 wks ahead of PPI/CPI)",
                "invert_color": False,
                "signal": pipe_sig,
            }
        )
        if pipe_lat.get("avg_rec") is not None:
            rec_prev6 = [r["avg_rec"] for r in valid_pipe[-7:-1] if r.get("avg_rec") is not None]
            rec_avg6 = rnum(sum(rec_prev6) / len(rec_prev6), 1) if rec_prev6 else None
            rec_delta = rnum(pipe_lat["avg_rec"] - rec_avg6, 1) if rec_avg6 is not None else None
            r1 = rnum(pipe_lat["avg_rec"] - valid_pipe[-2]["avg_rec"], 1) if (len(valid_pipe) >= 2 and valid_pipe[-2].get("avg_rec") is not None) else None
            r3 = rnum(pipe_lat["avg_rec"] - valid_pipe[-4]["avg_rec"], 1) if (len(valid_pipe) >= 4 and valid_pipe[-4].get("avg_rec") is not None) else None
            rec_sig = (
                {"code": "upside", "label": "Pass-Through Rising", "pill": "pill-alert"}
                if ((rec_delta is not None and rec_delta >= 4.0) or pipe_lat["avg_rec"] >= 28.0)
                else {"code": "downside", "label": "Pass-Through Easing", "pill": "pill-ok"}
                if (rec_delta is not None and rec_delta <= -4.0)
                else {"code": "inline", "label": "Steady", "pill": "pill-neutral"}
            )
            scorecard.append(
                {
                    "id": "fed_rec",
                    "name": "Regional Fed Prices Received (NY + Philly)",
                    "ticker": "Empire + Philly Avg",
                    "category": "pipeline",
                    "category_label": "Pricing Pipeline",
                    "freq": "Mid-Month",
                    "date": pipe_lat["date"],
                    "latest_val": pipe_lat["avg_rec"],
                    "latest_fmt": f"{pipe_lat['avg_rec']:.1f}",
                    "chg_1m": r1,
                    "chg_3m": r3,
                    "yoy": rec_delta,
                    "chg_1m_fmt": f"{r1:+.1f} pts" if r1 is not None else "—",
                    "chg_3m_fmt": f"{r3:+.1f} pts" if r3 is not None else "—",
                    "yoy_fmt": f"{rec_delta:+.1f} vs 6M" if rec_delta is not None else "—",
                    "cpi_link": "Tracks firm pricing power → Core Goods CPI",
                    "invert_color": False,
                    "signal": rec_sig,
                }
            )

    sc_map = {r["id"]: r for r in scorecard}
    up_cnt = sum(1 for r in scorecard if r["signal"]["code"] in ("upside", "mild_upside"))
    dn_cnt = sum(1 for r in scorecard if r["signal"]["code"] in ("downside", "mild_downside"))
    ne_cnt = len(scorecard) - up_cnt - dn_cnt

    return {
        "summary": {
            "gas": sc_map.get("gasregw"),
            "diesel": sc_map.get("gasdesw"),
            "wti": sc_map.get("wti"),
            "rbob": sc_map.get("rbob"),
            "natgas": sc_map.get("natgas"),
            "copper": sc_map.get("copper"),
            "agri": sc_map.get("agri"),
            "usd": sc_map.get("usd"),
            "shelter": {
                "zori_date": zori_lat["date"] if zori_lat else None,
                "zori_level": rnum(zori_lat["level"], 0) if zori_lat else None,
                "zori_yoy": zori_lat.get("yoy") if zori_lat else None,
                "zori_saar3": zori_lat.get("saar3") if zori_lat else None,
                "zhvi_yoy": zhvi_lat.get("yoy") if zhvi_lat else None,
                "cpi_shelter_yoy": cpi_shlt_yoy,
                "cpi_rent_yoy": cpi_rent_yoy,
                "gap_pp": zori_gap_pp,
                "signal": zori_sig,
            },
            "pipeline": {
                "date": pipe_lat["date"] if pipe_lat else None,
                "avg_paid": pipe_lat["avg_paid"] if pipe_lat else None,
                "ny_paid": pipe_lat["ny_paid"] if pipe_lat else None,
                "philly_paid": pipe_lat["philly_paid"] if pipe_lat else None,
                "avg_rec": pipe_lat["avg_rec"] if pipe_lat else None,
                "avg6_paid": pipe_avg6,
                "delta_vs_6m": pipe_delta,
                "signal": pipe_sig,
            },
            "pulse": {"upside": up_cnt, "downside": dn_cnt, "neutral": ne_cnt},
        },
        "scorecard": scorecard,
        "series": {
            "energy_weekly": energy_weekly,
            "inputs_weekly": inputs_weekly,
            "shelter_monthly": shelter_monthly,
            "pipeline_monthly": pipeline_monthly,
        },
    }


def _xlsx_col_to_idx(ref: str) -> int:
    m = re.match(r"^([A-Z]+)", ref)
    if not m:
        return 0
    idx = 0
    for ch in m.group(1):
        idx = idx * 26 + (ord(ch) - 64)
    return idx - 1


def parse_bea_pce_breadth_xlsx(
    raw_bytes: bytes,
    start_date: str = START_DATE,
) -> Dict[str, Any]:
    """
    Parse BEA Underlying Detail Section2All_xls.xlsx (sheet U20404-M: Monthly PCE Price Indexes
    by Type of Product) and compute Fed Chair Warsh's PCE inflation breadth metric:
    share of disaggregated leaf PCE components rising >3% (12M YoY & 6M annualized), >4%, >2%,
    plus 2000-2019 pre-pandemic baseline, Goods/Services split, 5-bucket distribution, and top categories.
    """
    ns = {
        "m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
        "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
    }
    zf = zipfile.ZipFile(io.BytesIO(raw_bytes))
    wb = ET.fromstring(zf.read("xl/workbook.xml"))
    rels = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
    rel_map = {el.attrib["Id"]: el.attrib["Target"] for el in rels}

    sheet_path: Optional[str] = None
    for sh_el in wb.findall(".//m:sheet", ns):
        if sh_el.attrib.get("name") == "U20404-M":
            rid = sh_el.attrib.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
            if rid and rid in rel_map:
                target = rel_map[rid].lstrip("/")
                sheet_path = target if target.startswith("xl/") else f"xl/{target}"
            break
    if not sheet_path:
        raise RuntimeError("Sheet U20404-M not found in BEA Section2All_xls.xlsx")

    shared_strings: List[str] = []
    if "xl/sharedStrings.xml" in zf.namelist():
        ss_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
        for si in ss_root.findall("m:si", ns):
            shared_strings.append("".join(t.text or "" for t in si.findall(".//m:t", ns)))

    sh_root = ET.fromstring(zf.read(sheet_path))
    raw_rows: List[Dict[int, str]] = []
    for row_el in sh_root.findall(".//m:sheetData/m:row", ns):
        cells: Dict[int, str] = {}
        for c_el in row_el.findall("m:c", ns):
            ci = _xlsx_col_to_idx(c_el.attrib.get("r", "A1"))
            ctype = c_el.attrib.get("t")
            v_el = c_el.find("m:v", ns)
            if ctype == "s" and v_el is not None and v_el.text is not None:
                cells[ci] = shared_strings[int(v_el.text)]
            elif v_el is not None and v_el.text is not None:
                cells[ci] = v_el.text
        if cells:
            raw_rows.append(cells)

    # Find date header row (contains YYYYMM patterns like 2020M01)
    hdr_row: Optional[Dict[int, str]] = None
    for r in raw_rows[:20]:
        if any(re.match(r"^\d{4}M\d{2}$", v.strip()) for v in r.values()):
            hdr_row = r
            break
    if not hdr_row:
        raise RuntimeError("Date header row not found in BEA U20404-M")

    date_cols = sorted(
        (ci, v.strip())
        for ci, v in hdr_row.items()
        if re.match(r"^\d{4}M\d{2}$", v.strip())
    )
    col_by_ym = {ym: ci for ci, ym in date_cols}

    # Extract main PCE hierarchy lines (Line 2 'Goods' up to right before Addenda / Control group)
    body: List[Tuple[int, int, str, str, str, Dict[int, str]]] = []
    grp = "Goods"
    for r in raw_rows:
        ln_str = r.get(0, "").strip()
        desc = r.get(1, "")
        code = r.get(2, "").strip()
        if code == "DCGPRG" or "Control group" in desc or "Addenda" in desc:
            break
        if not (ln_str.isdigit() and int(ln_str) >= 2):
            continue
        lead = len(desc) - len(desc.lstrip(" "))
        name = re.sub(r"\s*\(\d+\)\s*$", "", desc.strip())
        if lead == 0 and name.startswith("Goods"):
            grp = "Goods"
        elif lead == 0 and name.startswith("Services"):
            grp = "Services"
        elif lead <= 2 and "nonprofit" in name.lower():
            grp = "NPISHs"
        body.append((int(ln_str), lead, name, code, grp, r))

    # Pure leaf components: no immediately following row has strictly deeper leading-space indentation
    leaves = [
        body[i]
        for i in range(len(body))
        if not (i + 1 < len(body) and body[i + 1][1] > body[i][1])
    ]

    def calc_month(ym: str) -> Optional[Dict[str, Any]]:
        y, mo = int(ym[:4]), int(ym[5:7])
        ym12 = f"{y - 1:04d}M{mo:02d}"
        tot6 = y * 12 + (mo - 1) - 6
        ym6 = f"{tot6 // 12:04d}M{(tot6 % 12) + 1:02d}"
        c0 = col_by_ym.get(ym)
        c12 = col_by_ym.get(ym12)
        c6 = col_by_ym.get(ym6)
        if c0 is None or c12 is None:
            return None
        n12 = gt3 = gt4 = gt2 = lt0 = 0
        n6 = gt3_6 = 0
        g_tot = g_gt3 = s_tot = s_gt3 = 0
        for _, _, _, _, g, r in leaves:
            s0 = r.get(c0, "")
            s12 = r.get(c12, "")
            if s0 and s12:
                try:
                    v0, v12 = float(s0), float(s12)
                    if v12 > 0:
                        yoy = ((v0 / v12) - 1.0) * 100.0
                        n12 += 1
                        if yoy < 0.0:
                            lt0 += 1
                        if yoy > 2.0:
                            gt2 += 1
                        if yoy > 3.0:
                            gt3 += 1
                        if yoy > 4.0:
                            gt4 += 1
                        if g == "Goods":
                            g_tot += 1
                            if yoy > 3.0:
                                g_gt3 += 1
                        elif g == "Services":
                            s_tot += 1
                            if yoy > 3.0:
                                s_gt3 += 1
                except ValueError:
                    pass
            if c6 is not None:
                s6_raw = r.get(c6, "")
                if s0 and s6_raw:
                    try:
                        v0, v6 = float(s0), float(s6_raw)
                        if v6 > 0:
                            ann6 = (((v0 / v6) ** 2) - 1.0) * 100.0
                            n6 += 1
                            if ann6 > 3.0:
                                gt3_6 += 1
                    except ValueError:
                        pass
        if n12 < 50:
            return None
        return {
            "date": f"{y:04d}-{mo:02d}-01",
            "total": n12,
            "cnt_gt3": gt3,
            "cnt_gt4": gt4,
            "cnt_gt2": gt2,
            "cnt_lt0": lt0,
            "pct_gt3": rnum((gt3 / n12) * 100.0, 1),
            "pct_gt4": rnum((gt4 / n12) * 100.0, 1),
            "pct_gt2": rnum((gt2 / n12) * 100.0, 1),
            "pct_lt0": rnum((lt0 / n12) * 100.0, 1),
            "cnt_6m_gt3": gt3_6 if n6 >= 50 else None,
            "pct_6m_gt3": rnum((gt3_6 / n6) * 100.0, 1) if n6 >= 50 else None,
            "goods_pct_gt3": rnum((g_gt3 / g_tot) * 100.0, 1) if g_tot > 0 else None,
            "services_pct_gt3": rnum((s_gt3 / s_tot) * 100.0, 1) if s_tot > 0 else None,
        }

    # Compute 2000-2019 pre-pandemic baseline (Warsh's exact 20-year benchmark)
    pre_gt3: List[float] = []
    pre_6m_gt3: List[float] = []
    pre_gt4: List[float] = []
    for yr in range(2000, 2020):
        for mo in range(1, 13):
            res = calc_month(f"{yr:04d}M{mo:02d}")
            if res and res["pct_gt3"] is not None:
                pre_gt3.append(res["pct_gt3"])
                if res["pct_6m_gt3"] is not None:
                    pre_6m_gt3.append(res["pct_6m_gt3"])
                if res["pct_gt4"] is not None:
                    pre_gt4.append(res["pct_gt4"])
    pre_avg_gt3 = rnum(sum(pre_gt3) / len(pre_gt3), 1) if pre_gt3 else 32.5
    pre_avg_6m_gt3 = rnum(sum(pre_6m_gt3) / len(pre_6m_gt3), 1) if pre_6m_gt3 else 32.0
    pre_avg_gt4 = rnum(sum(pre_gt4) / len(pre_gt4), 1) if pre_gt4 else 21.0

    # Build monthly series from start_date onward
    series: List[Dict[str, Any]] = []
    for _, ym in date_cols:
        iso_d = f"{ym[:4]}-{ym[5:7]}-01"
        if iso_d < start_date:
            continue
        res = calc_month(ym)
        if res:
            series.append(res)

    if not series:
        raise RuntimeError("No monthly breadth observations parsed from BEA U20404-M")

    latest = series[-1]
    prev = series[-2] if len(series) >= 2 else None
    peak_2022 = max((r["pct_gt3"] for r in series if r["date"].startswith("2022-") and r["pct_gt3"] is not None), default=None)

    # Latest month detailed component snapshot (5 buckets + top 8 hottest + top 5 coolest)
    lat_ym = f"{latest['date'][:4]}M{latest['date'][5:7]}"
    ly, lm = int(lat_ym[:4]), int(lat_ym[5:7])
    c_now = col_by_ym[lat_ym]
    c_12 = col_by_ym.get(f"{ly - 1:04d}M{lm:02d}")
    tot6 = ly * 12 + (lm - 1) - 6
    c_6 = col_by_ym.get(f"{tot6 // 12:04d}M{(tot6 % 12) + 1:02d}")
    tot1 = ly * 12 + (lm - 1) - 1
    c_1 = col_by_ym.get(f"{tot1 // 12:04d}M{(tot1 % 12) + 1:02d}")

    comp_items: List[Dict[str, Any]] = []
    buckets = {"lt0": 0, "b0_2": 0, "b2_3": 0, "b3_4": 0, "gt4": 0}
    for _, _, name, code, g, r in leaves:
        s0 = r.get(c_now, "")
        s12 = r.get(c_12, "") if c_12 is not None else ""
        if not (s0 and s12):
            continue
        try:
            v0, v12 = float(s0), float(s12)
            if v12 <= 0:
                continue
            yoy = ((v0 / v12) - 1.0) * 100.0
        except ValueError:
            continue
        if yoy < 0.0:
            buckets["lt0"] += 1
        elif yoy < 2.0:
            buckets["b0_2"] += 1
        elif yoy <= 3.0:
            buckets["b2_3"] += 1
        elif yoy <= 4.0:
            buckets["b3_4"] += 1
        else:
            buckets["gt4"] += 1

        ann6 = None
        if c_6 is not None and r.get(c_6, ""):
            try:
                v6 = float(r[c_6])
                if v6 > 0:
                    ann6 = rnum((((v0 / v6) ** 2) - 1.0) * 100.0, 2)
            except ValueError:
                pass
        mom = None
        if c_1 is not None and r.get(c_1, ""):
            try:
                v1 = float(r[c_1])
                if v1 > 0:
                    mom = rnum(((v0 / v1) - 1.0) * 100.0, 2)
            except ValueError:
                pass
        comp_items.append(
            {
                "name": name,
                "code": code,
                "group": g,
                "yoy": rnum(yoy, 2),
                "ann6": ann6,
                "mom": mom,
            }
        )

    comp_items.sort(key=lambda x: x["yoy"], reverse=True)
    gap_vs_norm = rnum(latest["pct_gt3"] - pre_avg_gt3, 1) if (latest["pct_gt3"] is not None and pre_avg_gt3 is not None) else None
    mom_chg_pp = rnum(latest["pct_gt3"] - prev["pct_gt3"], 1) if (prev and latest["pct_gt3"] is not None and prev["pct_gt3"] is not None) else None
    if gap_vs_norm is not None and gap_vs_norm >= 12.0:
        sig = {"code": "upside", "label": "Broad / Hawkish", "pill": "pill-alert"}
    elif gap_vs_norm is not None and gap_vs_norm >= 5.0:
        sig = {"code": "mild_upside", "label": "Elevated Breadth", "pill": "pill-warn"}
    elif gap_vs_norm is not None and gap_vs_norm <= -5.0:
        sig = {"code": "downside", "label": "Narrow / Cool", "pill": "pill-ok"}
    else:
        sig = {"code": "inline", "label": "Near Pre-COVID Norm", "pill": "pill-neutral"}

    tot_n = max(1, len(comp_items))
    bucket_list = [
        {"key": "lt0", "label": "<0% Deflation", "count": buckets["lt0"], "pct": rnum(buckets["lt0"] / tot_n * 100.0, 1)},
        {"key": "b0_2", "label": "0–2% On Target", "count": buckets["b0_2"], "pct": rnum(buckets["b0_2"] / tot_n * 100.0, 1)},
        {"key": "b2_3", "label": "2–3% Mild", "count": buckets["b2_3"], "pct": rnum(buckets["b2_3"] / tot_n * 100.0, 1)},
        {"key": "b3_4", "label": "3–4% Elevated", "count": buckets["b3_4"], "pct": rnum(buckets["b3_4"] / tot_n * 100.0, 1)},
        {"key": "gt4", "label": ">4% Hot Tail", "count": buckets["gt4"], "pct": rnum(buckets["gt4"] / tot_n * 100.0, 1)},
    ]

    return {
        "latest": {
            **latest,
            "prev_pct_gt3": prev["pct_gt3"] if prev else None,
            "mom_chg_pp": mom_chg_pp,
            "pre_covid_avg_gt3": pre_avg_gt3,
            "pre_covid_avg_6m_gt3": pre_avg_6m_gt3,
            "pre_covid_avg_gt4": pre_avg_gt4,
            "gap_vs_norm_pp": gap_vs_norm,
            "peak_2022_gt3": peak_2022,
            "signal": sig,
        },
        "buckets": bucket_list,
        "top_hottest": comp_items[:8],
        "top_coolest": list(reversed(comp_items[-5:])),
        "series": series,
    }


def build_dataset(
    fred_raw: Dict[str, List[Tuple[str, float]]],
    fred_transports: Dict[str, str],
    nowcast_yoy: Dict[str, Dict[str, Optional[float]]],
    nowcast_mom: Dict[str, Dict[str, Optional[float]]],
    nowcast_as_of: str,
    eurostat_data: Dict[str, Dict[str, Dict[str, float]]],
    ons_data: Dict[str, Dict[str, float]],
    jp_yoy_data: Dict[str, Dict[str, float]],
    jp_mom_data: Dict[str, Dict[str, float]],
    boc_data: Dict[str, Dict[str, float]],
    rba_data: Dict[str, Dict[str, float]],
    oecd_aus_monthly: Dict[str, Dict[str, float]],
    source_status: Dict[str, Dict[str, Any]],
    ff_events: Optional[List[Dict[str, Any]]] = None,
    bea_pce_dates: Optional[List[str]] = None,
    zori_rows: Optional[List[Tuple[str, float]]] = None,
    yahoo_data: Optional[Dict[str, List[Tuple[str, float]]]] = None,
    pce_breadth: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    # 1. Compute full monthly US metrics for every index-based FRED series
    us_metrics: Dict[str, List[Dict[str, Any]]] = {}
    index_keys = [
        ("cpi", "CPIAUCSL"),
        ("core_cpi", "CPILFESL"),
        ("pce", "PCEPI"),
        ("core_pce", "PCEPILFE"),
        ("ppi", "PPIFIS"),
        ("core_ppi", "PPIFES"),
        ("goods", "CUSR0000SAC"),
        ("core_goods", "CUSR0000SACL1E"),
        ("services", "CUSR0000SAS"),
        ("core_services", "CUSR0000SASLE"),
        ("shelter", "CUSR0000SAH1"),
        ("oer", "CUSR0000SEHC"),
        ("rent", "CUSR0000SEHA"),
        ("supercore", "CUSR0000SASL2RS"),
    ]
    for alias, sid in index_keys:
        us_metrics[alias] = compute_index_metrics(fred_raw[sid])

    # Build quick lookup maps by date
    def by_d(alias: str) -> Dict[str, Dict[str, Any]]:
        return {r["date"]: r for r in us_metrics[alias]}

    m_cpi = by_d("cpi")
    m_ccpi = by_d("core_cpi")
    m_pce = by_d("pce")
    m_cpce = by_d("core_pce")
    m_ppi = by_d("ppi")
    m_cppi = by_d("core_ppi")
    m_goods = by_d("goods")
    m_cgoods = by_d("core_goods")
    m_svcs = by_d("services")
    m_csvcs = by_d("core_services")
    m_shlt = by_d("shelter")
    m_oer = by_d("oer")
    m_rent = by_d("rent")
    m_sup = by_d("supercore")

    f_maps = {sid: dict(rows) for sid, rows in fred_raw.items()}

    # 2. Combined US Headline & Core series (monthly)
    all_us_dates = sorted(
        set(m_cpi.keys()) | set(m_pce.keys()) | set(m_ppi.keys()) | set(m_shlt.keys())
    )
    us_headline_core_rows: List[Dict[str, Any]] = []
    us_components_rows: List[Dict[str, Any]] = []
    us_shelter_rows: List[Dict[str, Any]] = []
    us_underlying_rows: List[Dict[str, Any]] = []

    dallas_1m_list = [f_maps["PCETRIM1M158SFRBDAL"].get(d) for d in all_us_dates]
    cleve_trim_1m_list = [f_maps["TRMMEANCPIM158SFRBCLE"].get(d) for d in all_us_dates]
    cleve_med_1m_list = [f_maps["MEDCPIM158SFRBCLE"].get(d) for d in all_us_dates]
    dallas_1m_ma3 = rolling_mean(dallas_1m_list, 3)
    cleve_trim_1m_ma3 = rolling_mean(cleve_trim_1m_list, 3)
    cleve_med_1m_ma3 = rolling_mean(cleve_med_1m_list, 3)

    for i, d in enumerate(all_us_dates):
        us_headline_core_rows.append(
            {
                "date": d,
                "cpi_yoy": m_cpi.get(d, {}).get("yoy"),
                "cpi_mom": m_cpi.get(d, {}).get("mom"),
                "cpi_saar3": m_cpi.get(d, {}).get("saar3"),
                "cpi_saar6": m_cpi.get(d, {}).get("saar6"),
                "core_cpi_yoy": m_ccpi.get(d, {}).get("yoy"),
                "core_cpi_mom": m_ccpi.get(d, {}).get("mom"),
                "core_cpi_saar3": m_ccpi.get(d, {}).get("saar3"),
                "core_cpi_saar6": m_ccpi.get(d, {}).get("saar6"),
                "pce_yoy": m_pce.get(d, {}).get("yoy"),
                "pce_mom": m_pce.get(d, {}).get("mom"),
                "pce_saar3": m_pce.get(d, {}).get("saar3"),
                "pce_saar6": m_pce.get(d, {}).get("saar6"),
                "core_pce_yoy": m_cpce.get(d, {}).get("yoy"),
                "core_pce_mom": m_cpce.get(d, {}).get("mom"),
                "core_pce_saar3": m_cpce.get(d, {}).get("saar3"),
                "core_pce_saar6": m_cpce.get(d, {}).get("saar6"),
                "ppi_yoy": m_ppi.get(d, {}).get("yoy"),
                "ppi_mom": m_ppi.get(d, {}).get("mom"),
                "ppi_saar3": m_ppi.get(d, {}).get("saar3"),
                "core_ppi_yoy": m_cppi.get(d, {}).get("yoy"),
                "core_ppi_mom": m_cppi.get(d, {}).get("mom"),
                "core_ppi_saar3": m_cppi.get(d, {}).get("saar3"),
            }
        )
        us_components_rows.append(
            {
                "date": d,
                "goods_yoy": m_goods.get(d, {}).get("yoy"),
                "goods_saar3": m_goods.get(d, {}).get("saar3"),
                "core_goods_yoy": m_cgoods.get(d, {}).get("yoy"),
                "core_goods_saar3": m_cgoods.get(d, {}).get("saar3"),
                "core_goods_mom": m_cgoods.get(d, {}).get("mom"),
                "services_yoy": m_svcs.get(d, {}).get("yoy"),
                "services_saar3": m_svcs.get(d, {}).get("saar3"),
                "core_services_yoy": m_csvcs.get(d, {}).get("yoy"),
                "core_services_saar3": m_csvcs.get(d, {}).get("saar3"),
                "core_services_mom": m_csvcs.get(d, {}).get("mom"),
            }
        )
        us_shelter_rows.append(
            {
                "date": d,
                "shelter_yoy": m_shlt.get(d, {}).get("yoy"),
                "shelter_saar3": m_shlt.get(d, {}).get("saar3"),
                "shelter_mom": m_shlt.get(d, {}).get("mom"),
                "oer_yoy": m_oer.get(d, {}).get("yoy"),
                "oer_saar3": m_oer.get(d, {}).get("saar3"),
                "rent_yoy": m_rent.get(d, {}).get("yoy"),
                "rent_saar3": m_rent.get(d, {}).get("saar3"),
                "supercore_yoy": m_sup.get(d, {}).get("yoy"),
                "supercore_saar3": m_sup.get(d, {}).get("saar3"),
                "supercore_mom": m_sup.get(d, {}).get("mom"),
            }
        )
        us_underlying_rows.append(
            {
                "date": d,
                "dallas_trim_pce_12m": rnum(f_maps["PCETRIM12M159SFRBDAL"].get(d), 2),
                "dallas_trim_pce_1m": rnum(f_maps["PCETRIM1M158SFRBDAL"].get(d), 2),
                "dallas_trim_pce_ma3": rnum(dallas_1m_ma3[i], 2),
                "cleve_trim_cpi_yoy": rnum(f_maps["TRMMEANCPIM159SFRBCLE"].get(d), 2),
                "cleve_trim_cpi_1m": rnum(f_maps["TRMMEANCPIM158SFRBCLE"].get(d), 2),
                "cleve_trim_cpi_ma3": rnum(cleve_trim_1m_ma3[i], 2),
                "cleve_med_cpi_yoy": rnum(f_maps["MEDCPIM159SFRBCLE"].get(d), 2),
                "cleve_med_cpi_1m": rnum(f_maps["MEDCPIM158SFRBCLE"].get(d), 2),
                "cleve_med_cpi_ma3": rnum(cleve_med_1m_ma3[i], 2),
                "atlanta_sticky_core": rnum(f_maps["CORESTICKM159SFRBATL"].get(d), 2),
            }
        )

    # 3. Inflation Expectations (monthly aggregated daily breakevens + Cleveland Fed Model + UMich)
    exp_monthly_t5yie: Dict[str, List[float]] = {}
    exp_monthly_t10yie: Dict[str, List[float]] = {}
    exp_monthly_t5yifr: Dict[str, List[float]] = {}
    for d, v in fred_raw["T5YIE"]:
        exp_monthly_t5yie.setdefault(d[:7] + "-01", []).append(v)
    for d, v in fred_raw["T10YIE"]:
        exp_monthly_t10yie.setdefault(d[:7] + "-01", []).append(v)
    for d, v in fred_raw["T5YIFR"]:
        exp_monthly_t5yifr.setdefault(d[:7] + "-01", []).append(v)

    exp_dates = sorted(
        set(exp_monthly_t5yie.keys())
        | set(exp_monthly_t10yie.keys())
        | set(exp_monthly_t5yifr.keys())
        | set(f_maps["EXPINF1YR"].keys())
        | set(f_maps["EXPINF10YR"].keys())
        | set(f_maps["MICH"].keys())
    )
    us_expectations_rows = []
    for d in exp_dates:
        v5 = exp_monthly_t5yie.get(d)
        v10 = exp_monthly_t10yie.get(d)
        v55 = exp_monthly_t5yifr.get(d)
        us_expectations_rows.append(
            {
                "date": d,
                "t5yie": rnum(sum(v5) / len(v5), 2) if v5 else None,
                "t10yie": rnum(sum(v10) / len(v10), 2) if v10 else None,
                "t5yifr": rnum(sum(v55) / len(v55), 2) if v55 else None,
                "expinf_1y": rnum(f_maps["EXPINF1YR"].get(d), 2),
                "expinf_2y": rnum(f_maps["EXPINF2YR"].get(d), 2),
                "expinf_5y": rnum(f_maps["EXPINF5YR"].get(d), 2),
                "expinf_10y": rnum(f_maps["EXPINF10YR"].get(d), 2),
                "mich": rnum(f_maps["MICH"].get(d), 2),
            }
        )
    latest_t5yie = fred_raw["T5YIE"][-1] if fred_raw["T5YIE"] else (None, None)
    latest_t10yie = fred_raw["T10YIE"][-1] if fred_raw["T10YIE"] else (None, None)
    latest_t5yifr = fred_raw["T5YIFR"][-1] if fred_raw["T5YIFR"] else (None, None)
    latest_exp1y = fred_raw["EXPINF1YR"][-1] if fred_raw["EXPINF1YR"] else (None, None)
    latest_exp2y = fred_raw["EXPINF2YR"][-1] if fred_raw["EXPINF2YR"] else (None, None)
    latest_exp5y = fred_raw["EXPINF5YR"][-1] if fred_raw["EXPINF5YR"] else (None, None)
    latest_exp10y = fred_raw["EXPINF10YR"][-1] if fred_raw["EXPINF10YR"] else (None, None)

    # 4. US Surprise Series (Actual minus Pre-Release Cleveland Fed Nowcast)
    nc_dates = sorted(set(nowcast_yoy.keys()) | set(nowcast_mom.keys()))
    us_surprises_rows: List[Dict[str, Any]] = []
    upcoming_nowcasts: List[Dict[str, Any]] = []

    cpi_mom_s_list: List[Optional[float]] = []
    ccpi_mom_s_list: List[Optional[float]] = []
    pce_mom_s_list: List[Optional[float]] = []
    cpce_mom_s_list: List[Optional[float]] = []

    released_nc_dates: List[str] = []
    for d in nc_dates:
        ry = nowcast_yoy.get(d, {})
        rm = nowcast_mom.get(d, {})
        has_any_actual = any(
            ry.get(k) is not None or rm.get(k) is not None
            for k in ("cpi_act", "core_cpi_act", "pce_act", "core_pce_act")
        )
        if not has_any_actual:
            if any(ry.get(k) is not None for k in ("cpi_nc", "core_cpi_nc", "pce_nc", "core_pce_nc")):
                upcoming_nowcasts.append(
                    {
                        "date": d,
                        "cpi_yoy_nc": rnum(ry.get("cpi_nc"), 2),
                        "core_cpi_yoy_nc": rnum(ry.get("core_cpi_nc"), 2),
                        "pce_yoy_nc": rnum(ry.get("pce_nc"), 2),
                        "core_pce_yoy_nc": rnum(ry.get("core_pce_nc"), 2),
                        "cpi_mom_nc": rnum(rm.get("cpi_nc"), 2),
                        "core_cpi_mom_nc": rnum(rm.get("core_cpi_nc"), 2),
                        "pce_mom_nc": rnum(rm.get("pce_nc"), 2),
                        "core_pce_mom_nc": rnum(rm.get("core_pce_nc"), 2),
                    }
                )
            continue
        released_nc_dates.append(d)
        cpi_mom_s_list.append(rm.get("cpi_surp"))
        ccpi_mom_s_list.append(rm.get("core_cpi_surp"))
        pce_mom_s_list.append(rm.get("pce_surp"))
        cpce_mom_s_list.append(rm.get("core_pce_surp"))

    cpi_ms_ma3 = rolling_mean(cpi_mom_s_list, 3)
    ccpi_ms_ma3 = rolling_mean(ccpi_mom_s_list, 3)
    pce_ms_ma3 = rolling_mean(pce_mom_s_list, 3)
    cpce_ms_ma3 = rolling_mean(cpce_mom_s_list, 3)

    for i, d in enumerate(released_nc_dates):
        ry = nowcast_yoy.get(d, {})
        rm = nowcast_mom.get(d, {})
        us_surprises_rows.append(
            {
                "date": d,
                "cpi_yoy_surp": rnum(ry.get("cpi_surp"), 2),
                "core_cpi_yoy_surp": rnum(ry.get("core_cpi_surp"), 2),
                "pce_yoy_surp": rnum(ry.get("pce_surp"), 2),
                "core_pce_yoy_surp": rnum(ry.get("core_pce_surp"), 2),
                "cpi_mom_surp": rnum(rm.get("cpi_surp"), 2),
                "core_cpi_mom_surp": rnum(rm.get("core_cpi_surp"), 2),
                "pce_mom_surp": rnum(rm.get("pce_surp"), 2),
                "core_pce_mom_surp": rnum(rm.get("core_pce_surp"), 2),
                "cpi_mom_surp_ma3": rnum(cpi_ms_ma3[i], 2),
                "core_cpi_mom_surp_ma3": rnum(ccpi_ms_ma3[i], 2),
                "pce_mom_surp_ma3": rnum(pce_ms_ma3[i], 2),
                "core_pce_mom_surp_ma3": rnum(cpce_ms_ma3[i], 2),
                "cpi_yoy_nc": rnum(ry.get("cpi_nc"), 2),
                "core_cpi_yoy_nc": rnum(ry.get("core_cpi_nc"), 2),
                "pce_yoy_nc": rnum(ry.get("pce_nc"), 2),
                "core_pce_yoy_nc": rnum(ry.get("core_pce_nc"), 2),
                "cpi_mom_nc": rnum(rm.get("cpi_nc"), 2),
                "core_cpi_mom_nc": rnum(rm.get("core_cpi_nc"), 2),
                "pce_mom_nc": rnum(rm.get("pce_nc"), 2),
                "core_pce_mom_nc": rnum(rm.get("core_pce_nc"), 2),
            }
        )

    latest_surp_map = {r["date"]: r for r in us_surprises_rows}

    # 5. Build US Surprise & Momentum Scorecard (all requested US inflation measures)
    def build_us_scorecard_row(
        key: str,
        label: str,
        category: str,
        rows: List[Dict[str, Any]],
        nc_prefix: Optional[str] = None,
    ) -> Dict[str, Any]:
        cur, prev = latest_pair(rows, "yoy")
        if not cur:
            return {"key": key, "label": label, "category": category}
        d = cur["date"]
        nc_row = latest_surp_map.get(d, {}) if nc_prefix else {}
        nc_mom_surp = nc_row.get(f"{nc_prefix}_mom_surp") if nc_prefix else None
        nc_yoy_surp = nc_row.get(f"{nc_prefix}_yoy_surp") if nc_prefix else None
        nc_mom_est = nc_row.get(f"{nc_prefix}_mom_nc") if nc_prefix else None

        if nc_mom_surp is not None:
            sig = classify_surprise(nc_mom_surp, mild_thresh=0.03, strong_thresh=0.07)
            surp_basis = "vs Cleve Fed Nowcast (MoM)"
            surp_val = nc_mom_surp
        else:
            # Trend surprise: MoM vs trailing 6M avg MoM
            surp_val = cur.get("mom_vs_6m")
            sig = classify_surprise(surp_val, mild_thresh=0.05, strong_thresh=0.12)
            surp_basis = "vs 6M Avg MoM"

        return {
            "key": key,
            "label": label,
            "category": category,
            "date": d,
            "yoy": cur.get("yoy"),
            "prev_yoy": prev.get("yoy") if prev else None,
            "mom": cur.get("mom"),
            "saar3": cur.get("saar3"),
            "saar6": cur.get("saar6"),
            "mom_ma3": cur.get("mom_ma3"),
            "mom_vs_6m": cur.get("mom_vs_6m"),
            "mom_z": cur.get("mom_z"),
            "momentum_gap": cur.get("momentum_gap"),
            "nc_mom_est": nc_mom_est,
            "nc_mom_surp": nc_mom_surp,
            "nc_yoy_surp": nc_yoy_surp,
            "surp_val": surp_val,
            "surp_basis": surp_basis,
            "signal": sig,
        }

    def build_rate_scorecard_row(
        key: str,
        label: str,
        category: str,
        yoy_sid: str,
        m1_sid: Optional[str] = None,
    ) -> Dict[str, Any]:
        yoy_obs = fred_raw[yoy_sid]
        if not yoy_obs:
            return {"key": key, "label": label, "category": category}
        d, cur_yoy = yoy_obs[-1]
        prev_yoy = yoy_obs[-2][1] if len(yoy_obs) >= 2 else None
        p3 = [v for _, v in yoy_obs[-4:-1]]
        yoy_surp = (cur_yoy - (sum(p3) / len(p3))) if p3 else None

        m1_val = None
        m1_ma3 = None
        m1_ma6 = None
        if m1_sid and fred_raw.get(m1_sid):
            m1_map = dict(fred_raw[m1_sid])
            m1_val = m1_map.get(d)
            m1_vals = [v for _, v in fred_raw[m1_sid]]
            if len(m1_vals) >= 3:
                m1_ma3 = sum(m1_vals[-3:]) / 3.0
            if len(m1_vals) >= 6:
                m1_ma6 = sum(m1_vals[-6:]) / 6.0

        # If 1M annualized is available, compare 3M avg of 1M ann against 12M YoY for momentum
        mom_gap = (m1_ma3 - cur_yoy) if (m1_ma3 is not None) else yoy_surp
        basis = "3M Ann vs 12M YoY" if m1_ma3 is not None else "vs Prior 3M Avg YoY"
        sig = classify_surprise(
            mom_gap,
            mild_thresh=0.15 if m1_ma3 is not None else 0.08,
            strong_thresh=0.40 if m1_ma3 is not None else 0.20,
        )
        return {
            "key": key,
            "label": label,
            "category": category,
            "date": d,
            "yoy": rnum(cur_yoy, 2),
            "prev_yoy": rnum(prev_yoy, 2),
            "mom": rnum(m1_val / 12.0, 2) if m1_val is not None else None,
            "saar3": rnum(m1_ma3, 2),
            "saar6": rnum(m1_ma6, 2),
            "mom_ma3": rnum(m1_val, 2) if m1_val is not None else None,
            "mom_vs_6m": rnum(yoy_surp, 2),
            "mom_z": None,
            "momentum_gap": rnum(mom_gap, 2),
            "nc_mom_est": None,
            "nc_mom_surp": None,
            "nc_yoy_surp": None,
            "surp_val": rnum(mom_gap, 2),
            "surp_basis": basis,
            "signal": sig,
            "is_rate_only": True,
        }

    us_scorecard = [
        build_us_scorecard_row("cpi", "Headline CPI", "Headline & Core", us_metrics["cpi"], "cpi"),
        build_us_scorecard_row("core_cpi", "Core CPI", "Headline & Core", us_metrics["core_cpi"], "core_cpi"),
        build_us_scorecard_row("pce", "Headline PCE", "Headline & Core", us_metrics["pce"], "pce"),
        build_us_scorecard_row("core_pce", "Core PCE (Fed Target)", "Headline & Core", us_metrics["core_pce"], "core_pce"),
        build_us_scorecard_row("ppi", "Headline PPI Final Demand", "Producer Prices", us_metrics["ppi"]),
        build_us_scorecard_row("core_ppi", "Core PPI Final Demand", "Producer Prices", us_metrics["core_ppi"]),
        build_us_scorecard_row("core_goods", "Core Goods CPI", "Decomposition", us_metrics["core_goods"]),
        build_us_scorecard_row("core_services", "Core Services CPI", "Decomposition", us_metrics["core_services"]),
        build_us_scorecard_row("shelter", "Shelter CPI", "Decomposition", us_metrics["shelter"]),
        build_us_scorecard_row("supercore", "Services ex-Shelter (Supercore)", "Decomposition", us_metrics["supercore"]),
        build_rate_scorecard_row(
            "dallas_trim_pce", "Dallas Fed Trimmed Mean PCE", "Underlying",
            "PCETRIM12M159SFRBDAL", "PCETRIM1M158SFRBDAL",
        ),
        build_rate_scorecard_row(
            "cleve_trim_cpi", "Cleveland Fed 16% Trimmed CPI", "Underlying",
            "TRMMEANCPIM159SFRBCLE", "TRMMEANCPIM158SFRBCLE",
        ),
        build_rate_scorecard_row(
            "cleve_med_cpi", "Cleveland Fed Median CPI", "Underlying",
            "MEDCPIM159SFRBCLE", "MEDCPIM158SFRBCLE",
        ),
        build_rate_scorecard_row(
            "atlanta_sticky", "Atlanta Fed Core Sticky CPI", "Underlying",
            "CORESTICKM159SFRBATL", None,
        ),
    ]

    # 6. Global G6 Countries (High-Level)
    # US high-level entry
    us_hl_yoy = {r["date"]: r["yoy"] for r in us_metrics["cpi"] if r["yoy"] is not None}
    us_core_yoy = {r["date"]: r["yoy"] for r in us_metrics["core_cpi"] if r["yoy"] is not None}
    us_hl_mom = {r["date"]: r["mom"] for r in us_metrics["cpi"] if r["mom"] is not None}

    # Eurozone (Eurostat prc_hicp_minr)
    ea_hl_yoy = eurostat_data.get("TOTAL", {}).get("RCH_A", {})
    ea_core_yoy = eurostat_data.get("TOT_X_NRG_FOOD", {}).get("RCH_A", {})
    ea_hl_mom = eurostat_data.get("TOTAL", {}).get("RCH_M", {})

    # UK (ONS mm23)
    uk_hl_yoy = ons_data.get("d7g7", {})
    uk_core_yoy = ons_data.get("dko8", {})
    uk_hl_mom = ons_data.get("d7oe", {})

    # Japan (SBJ / e-Stat 2025-base)
    jp_hl_yoy = jp_yoy_data.get("headline", {})
    jp_core_yoy = jp_yoy_data.get("core_ex_fresh", {})
    jp_hl_mom = jp_mom_data.get("headline_sa", {})
    jp_core_core_yoy = jp_yoy_data.get("core_core", {})
    jp_cc_latest = sorted(jp_core_core_yoy.items())[-1] if jp_core_core_yoy else None

    # Canada (Bank of Canada Valet)
    ca_hl_yoy = boc_data.get("STATIC_TOTALCPICHANGE", {})
    ca_core_yoy = boc_data.get("CPI_TRIM", {})
    ca_idx_items = sorted(boc_data.get("V41690973", {}).items())
    ca_hl_mom: Dict[str, float] = {}
    for idx_i in range(1, len(ca_idx_items)):
        d_cur, v_cur = ca_idx_items[idx_i]
        _, v_prev = ca_idx_items[idx_i - 1]
        if v_prev > 0:
            ca_hl_mom[d_cur] = ((v_cur / v_prev) - 1.0) * 100.0
    ca_med_latest = sorted(boc_data.get("CPI_MEDIAN", {}).items())[-1] if boc_data.get("CPI_MEDIAN") else None

    # Australia (RBA Table G1 Quarterly + OECD/ABS Monthly latest indicator)
    au_hl_yoy = rba_data.get("GCPIAGYP", {})
    au_core_yoy = rba_data.get("GCPIOCPMTMYP", {})
    au_qoq_sa = rba_data.get("GCPIAGSAQP", {})
    au_m_hl_items = sorted(oecd_aus_monthly.get("headline", {}).items())
    au_m_core_items = sorted(oecd_aus_monthly.get("core", {}).items())
    au_extra_monthly = None
    if au_m_hl_items:
        m_date, m_hl = au_m_hl_items[-1]
        m_core = oecd_aus_monthly.get("core", {}).get(m_date)
        p3_m = [v for _, v in au_m_hl_items[-4:-1]]
        m_surp = (m_hl - (sum(p3_m) / len(p3_m))) if p3_m else None
        au_extra_monthly = {
            "date": m_date,
            "headline_yoy": rnum(m_hl, 2),
            "core_yoy": rnum(m_core, 2) if m_core is not None else None,
            "surp_vs_3m": rnum(m_surp, 2),
            "signal": classify_surprise(m_surp, mild_thresh=0.15, strong_thresh=0.35),
        }

    g6_countries = {
        "US": build_country_series(
            "US", "United States", 2.0, "Fed 2.0%", "FRED / BLS", "Monthly",
            us_hl_yoy, us_core_yoy, us_hl_mom, core_label="Core CPI",
        ),
        "EA": build_country_series(
            "EA", "Eurozone", 2.0, "ECB 2.0%", "Eurostat (HICP)", "Monthly",
            ea_hl_yoy, ea_core_yoy, ea_hl_mom, core_label="Core HICP",
        ),
        "UK": build_country_series(
            "UK", "United Kingdom", 2.0, "BoE 2.0%", "UK ONS (MM23)", "Monthly",
            uk_hl_yoy, uk_core_yoy, uk_hl_mom, core_label="Core CPI",
        ),
        "JP": build_country_series(
            "JP", "Japan", 2.0, "BoJ 2.0%", "SBJ / e-Stat (2025-Base)", "Monthly",
            jp_hl_yoy, jp_core_yoy, jp_hl_mom, core_label="Core (ex-Fresh Food)",
            extra_latest={
                "label": "Core-Core (ex-Fresh Food & Energy)",
                "date": jp_cc_latest[0],
                "value": rnum(jp_cc_latest[1], 2),
            } if jp_cc_latest else None,
        ),
        "CA": build_country_series(
            "CA", "Canada", 2.0, "BoC 2.0% (1–3%)", "Bank of Canada (Valet)", "Monthly",
            ca_hl_yoy, ca_core_yoy, ca_hl_mom, core_label="CPI-Trim",
            extra_latest={
                "label": "CPI-Median",
                "date": ca_med_latest[0],
                "value": rnum(ca_med_latest[1], 2),
            } if ca_med_latest else None,
        ),
        "AU": build_country_series(
            "AU", "Australia", 2.5, "RBA 2–3% (Mid 2.5%)", "RBA Table G1 + ABS/OECD Monthly", "Quarterly (+ Monthly)",
            au_hl_yoy, au_core_yoy, au_qoq_sa, core_label="RBA Trimmed Mean",
            extra_latest=au_extra_monthly,
        ),
    }

    # Override US G6 surprise badge with Cleveland Fed Nowcast surprise if available so US is consistent across tabs
    us_cpi_sc = us_scorecard[0]
    us_ccpi_sc = us_scorecard[1]
    if us_cpi_sc.get("nc_yoy_surp") is not None:
        g6_countries["US"]["latest"]["nowcast_yoy_surp"] = us_cpi_sc["nc_yoy_surp"]
        g6_countries["US"]["latest"]["nowcast_core_yoy_surp"] = us_ccpi_sc.get("nc_yoy_surp")
        g6_countries["US"]["latest"]["nowcast_mom_surp"] = us_cpi_sc.get("nc_mom_surp")
        g6_countries["US"]["latest"]["signal"] = us_cpi_sc["signal"]

    # Build aligned G6 multi-country comparison series (monthly grid; AU quarterly forward-filled or plotted on its dates)
    g6_all_dates = sorted(
        set(us_hl_yoy.keys())
        | set(ea_hl_yoy.keys())
        | set(uk_hl_yoy.keys())
        | set(jp_hl_yoy.keys())
        | set(ca_hl_yoy.keys())
        | set(au_hl_yoy.keys())
    )
    g6_headline_compare = []
    g6_core_compare = []
    for d in g6_all_dates:
        g6_headline_compare.append(
            {
                "date": d,
                "US": rnum(us_hl_yoy.get(d), 2),
                "EA": rnum(ea_hl_yoy.get(d), 2),
                "UK": rnum(uk_hl_yoy.get(d), 2),
                "JP": rnum(jp_hl_yoy.get(d), 2),
                "CA": rnum(ca_hl_yoy.get(d), 2),
                "AU": rnum(au_hl_yoy.get(d), 2),
            }
        )
        g6_core_compare.append(
            {
                "date": d,
                "US": rnum(us_core_yoy.get(d), 2),
                "EA": rnum(ea_core_yoy.get(d), 2),
                "UK": rnum(uk_core_yoy.get(d), 2),
                "JP": rnum(jp_core_yoy.get(d), 2),
                "CA": rnum(ca_core_yoy.get(d), 2),
                "AU": rnum(au_core_yoy.get(d), 2),
            }
        )

    # Count G6 surprise pulse
    pulse = {"upside": 0, "downside": 0, "inline": 0}
    for c_obj in g6_countries.values():
        code_sig = c_obj["latest"]["signal"]["code"]
        if code_sig in ("upside", "mild_upside"):
            pulse["upside"] += 1
        elif code_sig in ("downside", "mild_downside"):
            pulse["downside"] += 1
        else:
            pulse["inline"] += 1

    us_pulse = {"upside": 0, "downside": 0, "inline": 0}
    for row in us_scorecard:
        sc = row.get("signal", {}).get("code", "na")
        if sc in ("upside", "mild_upside"):
            us_pulse["upside"] += 1
        elif sc in ("downside", "mild_downside"):
            us_pulse["downside"] += 1
        else:
            us_pulse["inline"] += 1

    now_utc = dt.datetime.now(dt.timezone.utc)
    now_hkt = now_utc + dt.timedelta(hours=8)

    recessions = extract_recession_spans(fred_raw["USREC"])

    # Summary object for top KPI cards & email digest
    sc_by_key = {r["key"]: r for r in us_scorecard}
    ff_list = ff_events or []
    bea_list = bea_pce_dates or []
    upcoming_major = build_upcoming_major_schedule(
        now_utc=now_utc,
        bea_pce_dates=bea_list,
        ff_events=ff_list,
        nowcast_yoy=nowcast_yoy,
        nowcast_mom=nowcast_mom,
        g6_countries=g6_countries,
        us_scorecard_by_key=sc_by_key,
    )

    exp_curve = [
        {"horizon": "1Y", "years": 1, "model": rnum(latest_exp1y[1], 2), "market": None, "consumer": rnum(fred_raw["MICH"][-1][1], 1) if fred_raw["MICH"] else None},
        {"horizon": "2Y", "years": 2, "model": rnum(latest_exp2y[1], 2), "market": None, "consumer": None},
        {"horizon": "5Y", "years": 5, "model": rnum(latest_exp5y[1], 2), "market": rnum(latest_t5yie[1], 2), "consumer": None},
        {"horizon": "10Y", "years": 10, "model": rnum(latest_exp10y[1], 2), "market": rnum(latest_t10yie[1], 2), "consumer": None},
    ]

    summary = {
        "us_cpi": sc_by_key["cpi"],
        "us_core_cpi": sc_by_key["core_cpi"],
        "us_pce": sc_by_key["pce"],
        "us_core_pce": sc_by_key["core_pce"],
        "us_ppi": sc_by_key["ppi"],
        "us_core_ppi": sc_by_key["core_ppi"],
        "us_core_goods": sc_by_key["core_goods"],
        "us_core_services": sc_by_key["core_services"],
        "us_shelter": sc_by_key["shelter"],
        "us_supercore": sc_by_key["supercore"],
        "us_dallas_trim": sc_by_key["dallas_trim_pce"],
        "us_cleve_trim": sc_by_key["cleve_trim_cpi"],
        "us_cleve_med": sc_by_key["cleve_med_cpi"],
        "us_atlanta_sticky": sc_by_key["atlanta_sticky"],
        "expectations": {
            "t5yie_date": latest_t5yie[0],
            "t5yie": rnum(latest_t5yie[1], 2),
            "t10yie_date": latest_t10yie[0],
            "t10yie": rnum(latest_t10yie[1], 2),
            "t5yifr_date": latest_t5yifr[0],
            "t5yifr": rnum(latest_t5yifr[1], 2),
            "expinf_date": latest_exp1y[0],
            "expinf_1y": rnum(latest_exp1y[1], 2),
            "expinf_2y": rnum(latest_exp2y[1], 2),
            "expinf_5y": rnum(latest_exp5y[1], 2),
            "expinf_10y": rnum(latest_exp10y[1], 2),
            "mich_date": fred_raw["MICH"][-1][0] if fred_raw["MICH"] else None,
            "mich": rnum(fred_raw["MICH"][-1][1], 1) if fred_raw["MICH"] else None,
            "curve": exp_curve,
        },
        "upcoming_nowcasts": upcoming_nowcasts,
        "nowcast_as_of": nowcast_as_of,
        "us_pulse": us_pulse,
        "g6_pulse": pulse,
    }

    high_freq = build_high_frequency_block(
        fred_raw=fred_raw,
        zori_rows=zori_rows or [],
        yahoo_data=yahoo_data or {},
        us_metrics=us_metrics,
    )

    return {
        "meta": {
            "title": "US & Global Inflation Monitor",
            "generated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "generated_at_hkt": now_hkt.strftime("%Y-%m-%d %H:%M HKT"),
            "start_date": START_DATE,
            "dashboard_url": DASHBOARD_URL,
            "repo_owner": REPO_OWNER,
            "repo_name": REPO_NAME,
            "workflow_file": WORKFLOW_FILE,
            "sources": source_status,
            "fred_series": {
                sid: {
                    **meta,
                    "count": len(fred_raw[sid]),
                    "first_date": fred_raw[sid][0][0] if fred_raw[sid] else None,
                    "last_date": fred_raw[sid][-1][0] if fred_raw[sid] else None,
                    "transport": fred_transports.get(sid, "unknown"),
                }
                for sid, meta in FRED_SERIES.items()
            },
        },
        "summary": summary,
        "recessions": recessions,
        "us_scorecard": us_scorecard,
        "series": {
            "us_headline_core": us_headline_core_rows,
            "us_components": us_components_rows,
            "us_shelter": us_shelter_rows,
            "us_underlying": us_underlying_rows,
            "us_expectations": us_expectations_rows,
            "us_surprises": us_surprises_rows,
            "g6_headline": g6_headline_compare,
            "g6_core": g6_core_compare,
        },
        "g6": g6_countries,
        "calendar": {
            "generated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "this_week": ff_list,
            "upcoming_major": upcoming_major,
        },
        "high_freq": high_freq,
        "pce_breadth": pce_breadth,
    }


def render_weekly_email_html(dataset: Dict[str, Any]) -> str:
    """Build a crisp, Gmail-safe inline-CSS weekly HTML summary email."""
    m = dataset["meta"]
    s = dataset["summary"]
    us_sc = dataset["us_scorecard"]
    g6 = dataset["g6"]
    cal = dataset.get("calendar", {})
    hf = dataset.get("high_freq", {})
    pb = dataset.get("pce_breadth") or {}

    def fmt(v: Optional[float], dec: int = 2, suffix: str = "%", signed: bool = False) -> str:
        if v is None:
            return "—"
        sign = "+" if (signed and v > 0) else ""
        return f"{sign}{v:.{dec}f}{suffix}"

    def fmt_d(iso: Optional[str]) -> str:
        if not iso:
            return "—"
        try:
            y, mo, _ = iso.split("-")
            months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
            return f"{months[int(mo)-1]} {y}"
        except Exception:
            return iso

    def badge_style(pill: str) -> str:
        styles = {
            "pill-alert": "background:#fee2e2;color:#b91c1c;border:1px solid #fca5a5;",
            "pill-warn": "background:#fef3c7;color:#b45309;border:1px solid #fcd34d;",
            "pill-ok": "background:#d1fae5;color:#047857;border:1px solid #6ee7b7;",
            "pill-cool": "background:#e0f2fe;color:#0369a1;border:1px solid #7dd3fc;",
            "pill-neutral": "background:#f1f5f9;color:#475569;border:1px solid #cbd5e1;",
        }
        return (
            "display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;"
            "font-weight:700;white-space:nowrap;" + styles.get(pill, styles["pill-neutral"])
        )

    us_up = s["us_pulse"]["upside"]
    us_dn = s["us_pulse"]["downside"]
    g6_up = s["g6_pulse"]["upside"]
    g6_dn = s["g6_pulse"]["downside"]
    us_tone = "Upside-Leaning" if us_up > us_dn else ("Downside-Leaning" if us_dn > us_up else "Balanced / Mixed")
    g6_tone = "Upside-Leaning" if g6_up > g6_dn else ("Downside-Leaning" if g6_dn > g6_up else "Balanced / Mixed")

    # US rows HTML
    us_rows_html = []
    for i, r in enumerate(us_sc):
        bg = "#ffffff" if i % 2 == 0 else "#f8fafc"
        sig = r.get("signal", {"label": "N/A", "pill": "pill-neutral"})
        surp_txt = fmt(r.get("surp_val"), 2, " pp", signed=True)
        basis_txt = html_lib.escape(r.get("surp_basis", ""))
        us_rows_html.append(
            f'<tr style="background:{bg};">'
            f'<td style="padding:7px 10px;border-bottom:1px solid #e2e8f0;font-weight:600;color:#0f172a;">{html_lib.escape(r["label"])}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;color:#64748b;text-align:center;">{fmt_d(r.get("date"))}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:700;color:#0f172a;">{fmt(r.get("yoy"))}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#334155;">{fmt(r.get("mom"), 2, "%", signed=True)}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#334155;">{fmt(r.get("saar3"))}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#334155;">{surp_txt}<div style="font-size:10px;color:#64748b;">{basis_txt}</div></td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:center;"><span style="{badge_style(sig["pill"])}">{html_lib.escape(sig["label"])}</span></td>'
            f"</tr>"
        )

    # Nowcast block
    nc_items = []
    for nc in s.get("upcoming_nowcasts", [])[:2]:
        nc_items.append(
            f'<td style="padding:10px 12px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;">'
            f'<div style="font-size:11px;font-weight:700;color:#0284c7;text-transform:uppercase;">Cleveland Fed Nowcast — {fmt_d(nc["date"])}</div>'
            f'<div style="margin-top:4px;font-size:13px;color:#0f172a;">'
            f'CPI: <b>{fmt(nc["cpi_yoy_nc"])}</b> YoY ({fmt(nc["cpi_mom_nc"], 2, "%", True)} MoM) &nbsp;|&nbsp; '
            f'Core CPI: <b>{fmt(nc["core_cpi_yoy_nc"])}</b> YoY ({fmt(nc["core_cpi_mom_nc"], 2, "%", True)} MoM)<br>'
            f'PCE: <b>{fmt(nc["pce_yoy_nc"])}</b> YoY ({fmt(nc["pce_mom_nc"], 2, "%", True)} MoM) &nbsp;|&nbsp; '
            f'Core PCE: <b>{fmt(nc["core_pce_yoy_nc"])}</b> YoY ({fmt(nc["core_pce_mom_nc"], 2, "%", True)} MoM)'
            f"</div></td>"
        )

    # G6 rows HTML
    g6_rows_html = []
    for idx, code in enumerate(["US", "EA", "UK", "JP", "CA", "AU"]):
        c = g6[code]
        lat = c["latest"]
        bg = "#ffffff" if idx % 2 == 0 else "#f8fafc"
        sig = lat["signal"]
        extra_note = ""
        if code == "AU" and lat.get("extra_monthly"):
            em = lat["extra_monthly"]
            extra_note = f'<div style="font-size:10px;color:#0369a1;">ABS/OECD Monthly ({fmt_d(em["date"])}): {fmt(em["headline_yoy"])} HL / {fmt(em["core_yoy"])} Core</div>'
        elif code == "JP" and lat.get("extra_monthly"):
            em = lat["extra_monthly"]
            extra_note = f'<div style="font-size:10px;color:#64748b;">Core-Core: {fmt(em.get("value"))}</div>'
        elif code == "CA" and lat.get("extra_monthly"):
            em = lat["extra_monthly"]
            extra_note = f'<div style="font-size:10px;color:#64748b;">CPI-Median: {fmt(em.get("value"))}</div>'
        surp_num = lat.get("nowcast_yoy_surp") if code == "US" and lat.get("nowcast_yoy_surp") is not None else lat.get("composite_surp")
        surp_lbl = "vs Cleve Nowcast" if (code == "US" and lat.get("nowcast_yoy_surp") is not None) else "vs Prior 3P Avg"
        g6_rows_html.append(
            f'<tr style="background:{bg};">'
            f'<td style="padding:7px 10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;">{html_lib.escape(c["name"])}<div style="font-size:10px;font-weight:400;color:#64748b;">{html_lib.escape(c["target_label"])}</div></td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:center;color:#64748b;white-space:nowrap;">{fmt_d(lat.get("date"))}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:700;color:#0f172a;">{fmt(lat.get("headline_yoy"))}{extra_note}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#334155;">{fmt(lat.get("core_yoy"))}<div style="font-size:10px;color:#64748b;">{html_lib.escape(c["core_label"])}</div></td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#334155;">{fmt(lat.get("headline_mom"), 2, "%", signed=True)}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#334155;">{fmt(surp_num, 2, " pp", signed=True)}<div style="font-size:10px;color:#64748b;">{surp_lbl}</div></td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:center;"><span style="{badge_style(sig["pill"])}">{html_lib.escape(sig["label"])}</span></td>'
            f"</tr>"
        )

    # Section 3: Upcoming Releases & Consensus Expectations (this week upcoming + next major G6 schedule)
    cal_rows_html = []
    upcoming_ff = [ev for ev in cal.get("this_week", []) if ev.get("status") == "upcoming"]
    upcoming_major = cal.get("upcoming_major", [])
    if upcoming_ff:
        for i, ev in enumerate(upcoming_ff[:8]):
            bg = "#ffffff" if i % 2 == 0 else "#f8fafc"
            bias = ev.get("implied_bias", {"label": "—", "pill": "pill-neutral"})
            cal_rows_html.append(
                f'<tr style="background:{bg};">'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;color:#475569;white-space:nowrap;">{html_lib.escape(ev["date_hkt"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;text-align:center;">{html_lib.escape(ev["economy_code"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-weight:600;color:#0f172a;">{html_lib.escape(ev["title"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:700;color:#0284c7;">{html_lib.escape(ev["forecast"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#475569;">{html_lib.escape(ev["previous"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:center;"><span style="{badge_style(bias["pill"])}">{html_lib.escape(bias["label"])}</span></td>'
                f"</tr>"
            )
    else:
        for i, ev in enumerate(upcoming_major[:8]):
            bg = "#ffffff" if i % 2 == 0 else "#f8fafc"
            cal_rows_html.append(
                f'<tr style="background:{bg};">'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;color:#475569;white-space:nowrap;">{html_lib.escape(ev["date_hkt"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;text-align:center;">{html_lib.escape(ev["economy_code"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-weight:600;color:#0f172a;">{html_lib.escape(ev["release"])} <span style="font-size:10px;color:#64748b;">({html_lib.escape(ev["ref_period"])})</span></td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#0284c7;font-weight:600;">{html_lib.escape(ev["expectation"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:right;color:#475569;">{html_lib.escape(ev["latest_actual"])}</td>'
                f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;text-align:center;"><span style="{badge_style("pill-cool")}">In {ev["days_away"]}d</span></td>'
                f"</tr>"
            )

    next_us_major = [ev for ev in upcoming_major if ev["economy_code"] == "US"][:3]
    next_us_note = ""
    if next_us_major:
        bits = [
            f'<b>{html_lib.escape(ev["release"])}</b> ({html_lib.escape(ev["ref_period"])}) on {html_lib.escape(ev["date_hkt"])}: {html_lib.escape(ev["expectation"])}'
            for ev in next_us_major
        ]
        next_us_note = (
            '<div style="margin-top:8px;padding:9px 12px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;font-size:11px;color:#334155;line-height:1.55;">'
            '<b style="color:#0284c7;">Next Major US Releases &amp; Cleveland Fed Nowcasts:</b><br>' + "<br>".join(bits) + "</div>"
        )

    hf_sum = hf.get("summary") or {}
    hf_cards_html: List[str] = []
    if hf_sum.get("gas"):
        g = hf_sum["gas"]
        w = hf_sum.get("wti") or {}
        hf_cards_html.append(
            '<td width="25%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:9px 10px;vertical-align:top;">'
            '<div style="font-size:10px;color:#64748b;font-weight:700;text-transform:uppercase;">Retail Gas (Weekly)</div>'
            f'<div style="font-size:14px;font-weight:700;color:#0f172a;margin-top:2px;">{html_lib.escape(g["latest_fmt"])}</div>'
            f'<div style="font-size:10px;color:#475569;margin-top:2px;">1M: {html_lib.escape(g["chg_1m_fmt"])} · WTI: {html_lib.escape(w.get("latest_fmt", "—"))}</div>'
            '</td>'
        )
    if hf_sum.get("copper") or hf_sum.get("agri"):
        cp = hf_sum.get("copper") or {}
        ag = hf_sum.get("agri") or {}
        hf_cards_html.append(
            '<td width="25%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:9px 10px;vertical-align:top;">'
            '<div style="font-size:10px;color:#64748b;font-weight:700;text-transform:uppercase;">Commodities (Daily)</div>'
            f'<div style="font-size:14px;font-weight:700;color:#0f172a;margin-top:2px;">Cu {html_lib.escape(cp.get("yoy_fmt", "—"))} YoY</div>'
            f'<div style="font-size:10px;color:#475569;margin-top:2px;">Agri DBA YoY: {html_lib.escape(ag.get("yoy_fmt", "—"))}</div>'
            '</td>'
        )
    sh = hf_sum.get("shelter") or {}
    if sh.get("zori_yoy") is not None:
        hf_cards_html.append(
            '<td width="25%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:9px 10px;vertical-align:top;">'
            '<div style="font-size:10px;color:#64748b;font-weight:700;text-transform:uppercase;">Zillow Rents (ZORI)</div>'
            f'<div style="font-size:14px;font-weight:700;color:#0f172a;margin-top:2px;">{fmt(sh.get("zori_yoy"))} YoY</div>'
            f'<div style="font-size:10px;color:#475569;margin-top:2px;">vs Shelter: {fmt(sh.get("gap_pp"), 2, " pp", signed=True)}</div>'
            '</td>'
        )
    pl = hf_sum.get("pipeline") or {}
    if pl.get("avg_paid") is not None:
        hf_cards_html.append(
            '<td width="25%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:9px 10px;vertical-align:top;">'
            '<div style="font-size:10px;color:#64748b;font-weight:700;text-transform:uppercase;">Fed Prices Paid</div>'
            f'<div style="font-size:14px;font-weight:700;color:#0f172a;margin-top:2px;">{pl["avg_paid"]:.1f}</div>'
            f'<div style="font-size:10px;color:#475569;margin-top:2px;">NY {pl.get("ny_paid", "—")} · Philly {pl.get("philly_paid", "—")}</div>'
            '</td>'
        )
    hf_strip_html = (
        '<div style="margin-top:10px;">'
        '<div style="font-size:11px;font-weight:700;color:#0369a1;text-transform:uppercase;letter-spacing:0.04em;margin-bottom:5px;">High-Frequency &amp; Leading US Signals</div>'
        f'<table role="presentation" width="100%" cellspacing="6" cellpadding="0"><tr>{"".join(hf_cards_html)}</tr></table>'
        '</div>'
    ) if hf_cards_html else ""

    pb_lat = pb.get("latest") or {}
    breadth_note_html = ""
    if pb_lat.get("pct_gt3") is not None:
        pb_sig = pb_lat.get("signal") or {"label": "Elevated", "pill": "pill-warn"}
        breadth_note_html = (
            '<div style="margin-top:10px;padding:10px 12px;background:#fff1f2;border:1px solid #fecdd3;border-radius:8px;font-size:12px;color:#0f172a;line-height:1.5;">'
            f'<span style="font-size:10px;font-weight:700;text-transform:uppercase;color:#be123c;letter-spacing:0.04em;">Fed Chair Warsh PCE Inflation Breadth ({fmt_d(pb_lat.get("date"))} — BEA Table 2.4.4U)</span>'
            f' <span style="{badge_style(pb_sig["pill"])}">{html_lib.escape(pb_sig["label"])}</span><br>'
            f'<b>{pb_lat["pct_gt3"]:.1f}%</b> of {pb_lat["total"]} PCE components rising &gt;3% YoY ({pb_lat["cnt_gt3"]} items; <b>{fmt(pb_lat.get("gap_vs_norm_pp"), 1, " pp", signed=True)}</b> vs. {pb_lat.get("pre_covid_avg_gt3", 32.5):.1f}% pre-COVID norm) · '
            f'6M Ann &gt;3%: <b>{fmt(pb_lat.get("pct_6m_gt3"), 1)}</b> · &gt;4% YoY: <b>{fmt(pb_lat.get("pct_gt4"), 1)}</b> · '
            f'Goods: <b>{fmt(pb_lat.get("goods_pct_gt3"), 1)}</b> / Services: <b>{fmt(pb_lat.get("services_pct_gt3"), 1)}</b>'
            '</div>'
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"><title>Weekly US &amp; Global Inflation Monitor</title></head>
<body style="margin:0;padding:0;background:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#0f172a;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#f1f5f9;padding:20px 10px;">
    <tr>
      <td align="center">
        <table role="presentation" width="760" cellspacing="0" cellpadding="0" style="max-width:760px;width:100%;background:#ffffff;border-radius:12px;border:1px solid #cbd5e1;overflow:hidden;">
          <tr>
            <td style="background:#0f172a;padding:22px 26px;color:#ffffff;">
              <div style="font-size:11px;letter-spacing:0.08em;text-transform:uppercase;color:#38bdf8;font-weight:700;">Weekly Macro Inflation Briefing</div>
              <h1 style="margin:6px 0 4px;font-size:22px;font-weight:700;color:#ffffff;">US &amp; Global Inflation Monitor</h1>
              <div style="font-size:12px;color:#94a3b8;">Refreshed {html_lib.escape(m["generated_at_hkt"])} ({html_lib.escape(m["generated_at_utc"])})</div>
              <div style="margin-top:12px;">
                <a href="{html_lib.escape(m["dashboard_url"])}" style="display:inline-block;background:#0284c7;color:#ffffff;text-decoration:none;font-size:12px;font-weight:700;padding:8px 14px;border-radius:6px;">Open Interactive Dashboard &rarr;</a>
              </div>
            </td>
          </tr>

          <tr>
            <td style="padding:18px 26px 8px;">
              <table role="presentation" width="100%" cellspacing="8" cellpadding="0">
                <tr>
                  <td width="33%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
                    <div style="font-size:11px;color:#64748b;font-weight:700;text-transform:uppercase;">US Surprise Pulse</div>
                    <div style="font-size:17px;font-weight:700;color:#0f172a;margin-top:3px;">{us_tone}</div>
                    <div style="font-size:12px;color:#475569;margin-top:2px;">{us_up} Upside · {us_dn} Downside · {s["us_pulse"]["inline"]} In-Line</div>
                  </td>
                  <td width="33%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
                    <div style="font-size:11px;color:#64748b;font-weight:700;text-transform:uppercase;">Global G6 Pulse</div>
                    <div style="font-size:17px;font-weight:700;color:#0f172a;margin-top:3px;">{g6_tone}</div>
                    <div style="font-size:12px;color:#475569;margin-top:2px;">{g6_up} Upside · {g6_dn} Downside · {s["g6_pulse"]["inline"]} In-Line</div>
                  </td>
                  <td width="33%" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;">
                    <div style="font-size:11px;color:#64748b;font-weight:700;text-transform:uppercase;">Market Expectations</div>
                    <div style="font-size:17px;font-weight:700;color:#0f172a;margin-top:3px;">5Y5Y {fmt(s["expectations"]["t5yifr"])}</div>
                    <div style="font-size:12px;color:#475569;margin-top:2px;">5Y: {fmt(s["expectations"]["t5yie"])} · 10Y: {fmt(s["expectations"].get("t10yie"))} · 1Y Model: {fmt(s["expectations"].get("expinf_1y"))}</div>
                  </td>
                </tr>
              </table>
            </td>
          </tr>

          <tr>
            <td style="padding:10px 26px;">
              <h2 style="margin:0 0 10px;font-size:15px;color:#0f172a;border-bottom:2px solid #0284c7;padding-bottom:5px;">1. US Inflation Breakdown &amp; Surprise Scorecard</h2>
              <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:12px;border:1px solid #e2e8f0;">
                <thead>
                  <tr style="background:#f1f5f9;color:#475569;text-transform:uppercase;font-size:10px;letter-spacing:0.04em;">
                    <th style="padding:8px 10px;text-align:left;border-bottom:1px solid #cbd5e1;">Measure</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Period</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">YoY %</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">MoM %</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">3M SAAR</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">Surprise</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Signal</th>
                  </tr>
                </thead>
                <tbody>
                  {"".join(us_rows_html)}
                </tbody>
              </table>
              {f'<table role="presentation" width="100%" cellspacing="6" cellpadding="0" style="margin-top:10px;"><tr>{"".join(nc_items)}</tr></table>' if nc_items else ''}
              {breadth_note_html}
              {hf_strip_html}
            </td>
          </tr>

          <tr>
            <td style="padding:14px 26px;">
              <h2 style="margin:0 0 10px;font-size:15px;color:#0f172a;border-bottom:2px solid #0284c7;padding-bottom:5px;">2. Global G6 High-Level Inflation &amp; Surprise Monitor</h2>
              <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:12px;border:1px solid #e2e8f0;">
                <thead>
                  <tr style="background:#f1f5f9;color:#475569;text-transform:uppercase;font-size:10px;letter-spacing:0.04em;">
                    <th style="padding:8px 10px;text-align:left;border-bottom:1px solid #cbd5e1;">Economy</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Period</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">Headline YoY</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">Core / Trimmed</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">MoM / QoQ</th>
                    <th style="padding:8px 6px;text-align:right;border-bottom:1px solid #cbd5e1;">Surprise</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Signal</th>
                  </tr>
                </thead>
                <tbody>
                  {"".join(g6_rows_html)}
                </tbody>
              </table>
            </td>
          </tr>

          {f'''<tr>
            <td style="padding:10px 26px 14px;">
              <h2 style="margin:0 0 10px;font-size:15px;color:#0f172a;border-bottom:2px solid #0284c7;padding-bottom:5px;">3. Week Ahead — Upcoming Inflation Releases &amp; Market Expectations</h2>
              <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:12px;border:1px solid #e2e8f0;">
                <thead>
                  <tr style="background:#f1f5f9;color:#475569;text-transform:uppercase;font-size:10px;letter-spacing:0.04em;">
                    <th style="padding:8px 8px;text-align:left;border-bottom:1px solid #cbd5e1;">Release Time (HKT)</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Econ</th>
                    <th style="padding:8px 8px;text-align:left;border-bottom:1px solid #cbd5e1;">Release</th>
                    <th style="padding:8px 8px;text-align:right;border-bottom:1px solid #cbd5e1;">Consensus / Est.</th>
                    <th style="padding:8px 8px;text-align:right;border-bottom:1px solid #cbd5e1;">Prior</th>
                    <th style="padding:8px 6px;text-align:center;border-bottom:1px solid #cbd5e1;">Expectation</th>
                  </tr>
                </thead>
                <tbody>
                  {"".join(cal_rows_html)}
                </tbody>
              </table>
              {next_us_note}
            </td>
          </tr>''' if cal_rows_html else ''}

          <tr>
            <td style="padding:14px 26px 20px;background:#f8fafc;border-top:1px solid #e2e8f0;font-size:11px;color:#64748b;line-height:1.5;">
              <b>Methodology &amp; Sources:</b> US series from FRED (BLS/BEA/EIA/Dallas/Cleveland/Atlanta/NY/Philly Fed). US CPI &amp; PCE surprises compare official releases against final pre-release Federal Reserve Bank of Cleveland Inflation Nowcasts; US sub-components compare latest MoM against trailing 6M average; G6 economies compare latest Headline &amp; Core YoY against prior 3-period averages. High-frequency &amp; leading signals combine EIA weekly fuel &amp; daily energy/USD, Regional Fed mid-month pricing surveys, Zillow Observed Rent Index (ZORI), and Yahoo Finance daily commodity futures. International data from Eurostat (<code>prc_hicp_minr</code>), UK ONS (<code>mm23</code>), Japan SBJ/e-Stat (2025-base), Bank of Canada Valet, and RBA Table G1 + ABS/OECD Monthly. Calendar consensus from FairEconomy/ForexFactory + BEA/BLS schedules.<br>
              Interactive self-contained HTML dashboard is also attached or live at <a href="{html_lib.escape(m["dashboard_url"])}" style="color:#0284c7;">{html_lib.escape(m["dashboard_url"])}</a>.
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>
"""


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>US &amp; Global Inflation Monitor — Live Macro Dashboard</title>
<style>
  :root {
    --bg: #0b1019;
    --bg-elev: #121a28;
    --bg-card: #151f30;
    --bg-hover: #1b2840;
    --border: #25344d;
    --text: #e8eef7;
    --text-muted: #93a4bd;
    --text-dim: #6b7d97;
    --grid: rgba(147, 164, 189, 0.14);
    --axis: rgba(147, 164, 189, 0.38);
    --recession: rgba(239, 68, 68, 0.13);
    --recession-stroke: rgba(239, 68, 68, 0.25);
    --accent: #38bdf8;
    --blue: #3b82f6;
    --cyan: #22d3ee;
    --emerald: #10b981;
    --amber: #f59e0b;
    --rose: #f43f5e;
    --violet: #a78bfa;
    --orange: #fb923c;
    --slate: #94a3b8;
    --shadow: 0 8px 24px rgba(0, 0, 0, 0.28);
    --tooltip-bg: rgba(11, 16, 25, 0.96);
    --row-alt: rgba(255, 255, 255, 0.02);
  }
  [data-theme="light"] {
    --bg: #f4f6fa;
    --bg-elev: #ffffff;
    --bg-card: #ffffff;
    --bg-hover: #eef2f8;
    --border: #dce3ee;
    --text: #0f172a;
    --text-muted: #475569;
    --text-dim: #64748b;
    --grid: rgba(15, 23, 42, 0.08);
    --axis: rgba(15, 23, 42, 0.26);
    --recession: rgba(225, 29, 72, 0.10);
    --recession-stroke: rgba(225, 29, 72, 0.22);
    --accent: #0284c7;
    --blue: #2563eb;
    --cyan: #0891b2;
    --emerald: #059669;
    --amber: #d97706;
    --rose: #e11d48;
    --violet: #7c3aed;
    --orange: #ea580c;
    --slate: #64748b;
    --shadow: 0 4px 16px rgba(15, 23, 42, 0.07);
    --tooltip-bg: rgba(255, 255, 255, 0.98);
    --row-alt: rgba(15, 23, 42, 0.025);
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, Helvetica, Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.45;
    font-variant-numeric: tabular-nums;
    min-height: 100vh;
  }
  .container {
    max-width: 1480px;
    margin: 0 auto;
    padding: 20px 22px 52px;
  }
  header {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    padding-bottom: 16px;
    margin-bottom: 16px;
    border-bottom: 1px solid var(--border);
  }
  .brand h1 {
    font-size: 1.48rem;
    font-weight: 700;
    letter-spacing: -0.02em;
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .badge-live {
    font-size: 0.7rem;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    padding: 3px 8px;
    border-radius: 999px;
    background: rgba(16, 185, 129, 0.14);
    color: var(--emerald);
    border: 1px solid rgba(16, 185, 129, 0.35);
  }
  .subtitle {
    margin-top: 4px;
    font-size: 0.82rem;
    color: var(--text-muted);
  }
  .controls {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
  }
  .btn-group {
    display: inline-flex;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 2px;
  }
  .btn-group button {
    background: transparent;
    border: none;
    color: var(--text-muted);
    font-size: 0.78rem;
    font-weight: 600;
    padding: 6px 11px;
    border-radius: 6px;
    cursor: pointer;
    transition: background 0.15s, color 0.15s;
  }
  .btn-group button:hover { color: var(--text); background: var(--bg-hover); }
  .btn-group button.active { background: var(--accent); color: #fff; }
  .ctrl-btn {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    color: var(--text);
    font-size: 0.78rem;
    font-weight: 600;
    padding: 7px 12px;
    border-radius: 8px;
    cursor: pointer;
    transition: background 0.15s, border-color 0.15s;
  }
  .ctrl-btn:hover { background: var(--bg-hover); }
  .ctrl-btn.active {
    border-color: var(--amber);
    background: rgba(245, 158, 11, 0.14);
    color: var(--amber);
  }

  .nav-tabs {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    margin-bottom: 18px;
  }
  .nav-tab {
    background: var(--bg-elev);
    border: 1px solid var(--border);
    color: var(--text-muted);
    font-size: 0.82rem;
    font-weight: 600;
    padding: 7px 14px;
    border-radius: 999px;
    cursor: pointer;
    transition: all 0.15s;
  }
  .nav-tab:hover { color: var(--text); border-color: var(--accent); }
  .nav-tab.active {
    background: rgba(56, 189, 248, 0.16);
    border-color: var(--accent);
    color: var(--accent);
  }

  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 12px;
    margin-bottom: 22px;
  }
  @media (max-width: 1120px) { .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  @media (max-width: 600px) { .kpi-grid { grid-template-columns: 1fr; } }
  .kpi-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 14px 16px;
    box-shadow: var(--shadow);
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .kpi-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .kpi-label {
    font-size: 0.73rem;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--text-muted);
  }
  .kpi-date { font-size: 0.72rem; color: var(--text-dim); }
  .kpi-value {
    font-size: 1.52rem;
    font-weight: 700;
    letter-spacing: -0.02em;
    margin-top: 2px;
  }
  .kpi-sub {
    font-size: 0.77rem;
    color: var(--text-muted);
    display: flex;
    flex-wrap: wrap;
    gap: 7px;
    align-items: center;
  }
  .pill {
    font-size: 0.7rem;
    font-weight: 700;
    padding: 2px 8px;
    border-radius: 999px;
    display: inline-flex;
    align-items: center;
    white-space: nowrap;
  }
  .pill-ok { background: rgba(16, 185, 129, 0.16); color: var(--emerald); }
  .pill-cool { background: rgba(56, 189, 248, 0.16); color: var(--accent); }
  .pill-warn { background: rgba(245, 158, 11, 0.18); color: var(--amber); }
  .pill-alert { background: rgba(244, 63, 94, 0.18); color: var(--rose); }
  .pill-neutral { background: rgba(148, 163, 184, 0.16); color: var(--text-muted); }

  .section-block { margin-bottom: 26px; }
  .section-block.hidden { display: none; }
  .section-header {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 12px;
  }
  .section-title {
    font-size: 1.12rem;
    font-weight: 700;
    letter-spacing: -0.015em;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .section-dot {
    width: 9px;
    height: 9px;
    border-radius: 50%;
    background: var(--accent);
    display: inline-block;
  }
  .section-sub { font-size: 0.8rem; color: var(--text-muted); }

  .table-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px;
    box-shadow: var(--shadow);
    margin-bottom: 16px;
    overflow-x: auto;
  }
  table.scorecard {
    width: 100%;
    border-collapse: collapse;
    font-size: 0.81rem;
    min-width: 760px;
  }
  table.scorecard th {
    text-align: right;
    font-size: 0.7rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--text-dim);
    padding: 8px 10px;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
  }
  table.scorecard th:first-child,
  table.scorecard td:first-child { text-align: left; }
  table.scorecard th.center,
  table.scorecard td.center { text-align: center; white-space: nowrap; }
  table.scorecard td {
    padding: 8px 10px;
    border-bottom: 1px solid var(--grid);
    text-align: right;
    vertical-align: middle;
  }
  table.scorecard tbody tr:nth-child(even) { background: var(--row-alt); }
  table.scorecard tbody tr:hover { background: var(--bg-hover); }
  .sc-name { font-weight: 600; color: var(--text); }
  .sc-cat { font-size: 0.7rem; color: var(--text-dim); display: block; }
  .val-hot { color: var(--rose); font-weight: 600; }
  .val-cool { color: var(--emerald); font-weight: 600; }

  .nowcast-strip {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px;
    margin-top: 12px;
    padding-top: 12px;
    border-top: 1px solid var(--border);
  }
  @media (max-width: 820px) { .nowcast-strip { grid-template-columns: 1fr; } }
  .nowcast-box {
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 9px;
    padding: 10px 14px;
    display: flex;
    flex-direction: column;
    gap: 5px;
  }
  .nowcast-title {
    font-size: 0.73rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--accent);
    display: flex;
    justify-content: space-between;
  }
  .nowcast-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 8px;
    font-size: 0.78rem;
  }
  .nc-cell-lbl { font-size: 0.69rem; color: var(--text-dim); }
  .nc-cell-val { font-weight: 700; color: var(--text); }

  .charts-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 16px;
  }
  @media (max-width: 980px) { .charts-grid { grid-template-columns: 1fr; } }
  .mini-grid {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 14px;
    margin-top: 16px;
  }
  @media (max-width: 1120px) { .mini-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  @media (max-width: 720px) { .mini-grid { grid-template-columns: 1fr; } }

  .chart-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 15px 16px 12px;
    box-shadow: var(--shadow);
    display: flex;
    flex-direction: column;
  }
  .chart-card.wide { grid-column: span 2; }
  @media (max-width: 980px) { .chart-card.wide { grid-column: span 1; } }
  .chart-head {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-bottom: 6px;
  }
  .chart-title { font-size: 0.96rem; font-weight: 700; letter-spacing: -0.01em; }
  .chart-meta { font-size: 0.74rem; color: var(--text-dim); }
  .chart-toggle {
    display: inline-flex;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 7px;
    padding: 2px;
  }
  .chart-toggle button {
    background: transparent;
    border: none;
    color: var(--text-muted);
    font-size: 0.71rem;
    font-weight: 600;
    padding: 3px 8px;
    border-radius: 5px;
    cursor: pointer;
  }
  .chart-toggle button.active { background: var(--accent); color: #fff; }
  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: 11px;
    font-size: 0.74rem;
    color: var(--text-muted);
    margin-bottom: 8px;
  }
  .legend-item { display: inline-flex; align-items: center; gap: 5px; }
  .swatch { width: 11px; height: 3px; border-radius: 2px; display: inline-block; }
  .swatch.box { height: 9px; width: 9px; border-radius: 2px; }
  .swatch.dashed { background: transparent !important; border-top: 2px dashed; height: 0; }
  .chart-wrap { position: relative; width: 100%; height: 275px; }
  .chart-card.wide .chart-wrap { height: 315px; }
  .chart-card.mini .chart-wrap { height: 210px; }
  .chart-wrap svg { width: 100%; height: 100%; display: block; overflow: visible; }

  .tooltip {
    position: fixed;
    pointer-events: none;
    z-index: 999;
    background: var(--tooltip-bg);
    border: 1px solid var(--border);
    border-radius: 9px;
    padding: 9px 12px;
    font-size: 0.77rem;
    box-shadow: 0 10px 28px rgba(0, 0, 0, 0.35);
    min-width: 205px;
    display: none;
  }
  .tooltip-date {
    font-weight: 700;
    margin-bottom: 5px;
    padding-bottom: 4px;
    border-bottom: 1px solid var(--border);
    color: var(--text);
  }
  .tooltip-row {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 14px;
    padding: 1.5px 0;
  }
  .tooltip-label { display: inline-flex; align-items: center; gap: 6px; color: var(--text-muted); }
  .tooltip-dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; }
  .tooltip-val { font-weight: 600; color: var(--text); }

  footer {
    margin-top: 26px;
    padding-top: 16px;
    border-top: 1px solid var(--border);
    font-size: 0.77rem;
    color: var(--text-muted);
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .verify-bar {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 14px;
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    gap: 10px;
    align-items: center;
    line-height: 1.5;
  }
  .series-tags { display: flex; flex-wrap: wrap; gap: 6px; }
  .series-tag {
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 0.7rem;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    padding: 2px 7px;
    border-radius: 5px;
    color: var(--text-muted);
  }
  .ctrl-btn.primary {
    border-color: rgba(56, 189, 248, 0.55);
    background: rgba(56, 189, 248, 0.14);
    color: var(--accent);
  }
  .ctrl-btn.primary:hover {
    background: rgba(56, 189, 248, 0.24);
  }
  .spin { display: inline-block; animation: spin 0.9s linear infinite; }
  @keyframes spin { from { transform: rotate(0deg); } to { transform: rotate(360deg); } }

  .modal-backdrop {
    position: fixed;
    inset: 0;
    z-index: 1000;
    background: rgba(6, 10, 18, 0.72);
    backdrop-filter: blur(4px);
    display: none;
    align-items: center;
    justify-content: center;
    padding: 18px;
  }
  .modal-backdrop.open { display: flex; }
  .modal-panel {
    width: 100%;
    max-width: 560px;
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 14px;
    box-shadow: 0 24px 60px rgba(0, 0, 0, 0.45);
    overflow: hidden;
  }
  .modal-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 15px 18px;
    border-bottom: 1px solid var(--border);
    background: var(--bg-elev);
  }
  .modal-title { font-size: 1rem; font-weight: 700; display: flex; align-items: center; gap: 8px; }
  .modal-close {
    background: transparent;
    border: 1px solid var(--border);
    color: var(--text-muted);
    width: 28px;
    height: 28px;
    border-radius: 7px;
    cursor: pointer;
    font-size: 1rem;
    line-height: 1;
  }
  .modal-close:hover { color: var(--text); background: var(--bg-hover); }
  .modal-body {
    padding: 16px 18px 18px;
    display: flex;
    flex-direction: column;
    gap: 14px;
    max-height: 80vh;
    overflow-y: auto;
  }
  .refresh-box {
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 13px 14px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .refresh-box-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    font-size: 0.84rem;
    font-weight: 700;
  }
  .refresh-desc { font-size: 0.77rem; color: var(--text-muted); line-height: 1.45; }
  .field-row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
  .text-input {
    flex: 1;
    min-width: 180px;
    background: var(--bg);
    border: 1px solid var(--border);
    color: var(--text);
    border-radius: 7px;
    padding: 7px 10px;
    font-size: 0.79rem;
    font-family: inherit;
  }
  .text-input:focus { outline: none; border-color: var(--accent); }
  .check-row {
    display: flex;
    align-items: center;
    gap: 7px;
    font-size: 0.78rem;
    color: var(--text-muted);
    cursor: pointer;
    user-select: none;
  }
  .status-log {
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 0.73rem;
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 9px 11px;
    color: var(--text-muted);
    line-height: 1.5;
    display: none;
  }
  .status-log.visible { display: block; }
  .status-log a { color: var(--accent); text-decoration: none; }
  .status-log a:hover { text-decoration: underline; }
  .action-btn {
    background: var(--accent);
    color: #fff;
    border: none;
    border-radius: 8px;
    padding: 8px 14px;
    font-size: 0.8rem;
    font-weight: 600;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 6px;
    text-decoration: none;
    transition: opacity 0.15s;
  }
  .action-btn:hover { opacity: 0.9; }
  .action-btn:disabled { opacity: 0.5; cursor: not-allowed; }
  .action-btn.secondary {
    background: var(--bg-card);
    color: var(--text);
    border: 1px solid var(--border);
  }
  .action-btn.secondary:hover { background: var(--bg-hover); opacity: 1; }
  .pat-details summary {
    font-size: 0.76rem;
    font-weight: 600;
    color: var(--accent);
    cursor: pointer;
    user-select: none;
  }
  .pat-details[open] summary { margin-bottom: 8px; }
  .toast {
    position: fixed;
    right: 20px;
    bottom: 20px;
    z-index: 1100;
    background: var(--bg-card);
    border: 1px solid var(--emerald);
    color: var(--text);
    border-radius: 10px;
    padding: 10px 15px;
    font-size: 0.81rem;
    font-weight: 600;
    box-shadow: 0 12px 32px rgba(0, 0, 0, 0.35);
    display: none;
    max-width: 380px;
  }
  .toast.error { border-color: var(--rose); }
  .toast.show { display: block; }

  .table-toolbar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 12px;
    padding-bottom: 10px;
    border-bottom: 1px solid var(--border);
  }
  .table-toolbar-title {
    font-size: 0.92rem;
    font-weight: 700;
    color: var(--text);
  }
  .table-toolbar-sub {
    font-size: 0.74rem;
    color: var(--text-dim);
    margin-top: 2px;
  }
  .filter-bar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px;
  }
  .filter-chip {
    background: var(--bg-elev);
    border: 1px solid var(--border);
    color: var(--text-muted);
    font-size: 0.73rem;
    font-weight: 600;
    padding: 4px 10px;
    border-radius: 999px;
    cursor: pointer;
    transition: all 0.14s;
  }
  .filter-chip:hover { color: var(--text); border-color: var(--accent); }
  .filter-chip.active {
    background: rgba(56, 189, 248, 0.16);
    border-color: var(--accent);
    color: var(--accent);
  }
  .eco-tag {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    min-width: 30px;
    padding: 2px 7px;
    border-radius: 6px;
    font-size: 0.7rem;
    font-weight: 700;
    background: var(--bg-elev);
    border: 1px solid var(--border);
    color: var(--text);
  }
  .row-dimmed { opacity: 0.62; }
  .cal-empty {
    text-align: center !important;
    padding: 22px 12px !important;
    color: var(--text-dim);
    font-size: 0.8rem;
  }
  .breadth-bar {
    display: flex;
    height: 22px;
    border-radius: 7px;
    overflow: hidden;
    background: var(--bg-soft);
    border: 1px solid var(--border);
    margin: 6px 0 8px;
  }
  .breadth-seg {
    display: flex;
    align-items: center;
    justify-content: center;
    font-size: 0.68rem;
    font-weight: 700;
    color: #ffffff;
    white-space: nowrap;
    overflow: hidden;
    transition: opacity 0.15s;
  }
  .breadth-legend {
    display: flex;
    flex-wrap: wrap;
    gap: 8px 14px;
    font-size: 0.72rem;
    color: var(--text-muted);
    margin-bottom: 12px;
  }
  .breadth-legend-item { display: inline-flex; align-items: center; gap: 5px; }
  .breadth-dot { width: 8px; height: 8px; border-radius: 2px; display: inline-block; }
  table.breadth-mini {
    width: 100%;
    border-collapse: collapse;
    font-size: 0.76rem;
  }
  table.breadth-mini th {
    text-align: right;
    font-size: 0.66rem;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--text-dim);
    padding: 5px 6px;
    border-bottom: 1px solid var(--border);
  }
  table.breadth-mini th:first-child, table.breadth-mini td:first-child { text-align: left; }
  table.breadth-mini td {
    padding: 5px 6px;
    border-bottom: 1px solid var(--grid);
    text-align: right;
    vertical-align: middle;
  }
  table.breadth-mini tbody tr:last-child td { border-bottom: none; }
</style>
</head>
<body>
<div class="container">
  <header>
    <div class="brand">
      <h1>US &amp; Global Inflation Monitor <span class="badge-live">Live Official Feeds</span></h1>
      <div class="subtitle" id="metaSubtitle">Loading inflation series...</div>
    </div>
    <div class="controls">
      <div class="btn-group" id="rangeGroup" role="group" aria-label="Timeframe">
        <button data-range="1Y">1Y</button>
        <button data-range="3Y">3Y</button>
        <button data-range="5Y" class="active">5Y</button>
        <button data-range="10Y">10Y</button>
        <button data-range="MAX">MAX</button>
      </div>
      <button class="ctrl-btn" id="clampToggle" title="Exclude 2021-2022 inflation spike from Y-axis auto-scaling to zoom into recent prints">
        Clamp 2021–22 Peak: OFF
      </button>
      <button class="ctrl-btn" id="themeToggle" title="Toggle Light / Dark theme">
        Light Mode
      </button>
      <button class="ctrl-btn" id="csvExport" title="Download visible dataset as CSV">
        Export CSV
      </button>
      <button class="ctrl-btn primary" id="refreshOpenBtn" title="Fetch newly released inflation data on demand">
        <span id="refreshBtnIcon">&#8635;</span> Refresh Data
      </button>
    </div>
  </header>

  <nav class="nav-tabs" id="navTabs">
    <button class="nav-tab active" data-view="all">Overview (All)</button>
    <button class="nav-tab" data-view="surprises">US Surprises &amp; Momentum</button>
    <button class="nav-tab" data-view="us">US Inflation Breakdown</button>
    <button class="nav-tab" data-view="global">Global G6 Monitor</button>
    <button class="nav-tab" data-view="calendar">Calendar &amp; Expectations</button>
    <button class="nav-tab" data-view="highfreq">High-Frequency &amp; Leading</button>
  </nav>

  <section class="kpi-grid" id="kpiGrid"></section>

  <!-- SECTION 1: US SURPRISES & MOMENTUM -->
  <div class="section-block" data-section="surprises">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--rose)"></span>US Inflation Surprises &amp; Short-Run Momentum</div>
      <div class="section-sub">Headline &amp; Core CPI/PCE benchmarked vs. Cleveland Fed Pre-Release Nowcast · Sub-components vs. 6M Avg MoM</div>
    </div>

    <div class="table-card">
      <table class="scorecard" id="usScorecardTable"></table>
      <div class="nowcast-strip" id="nowcastStrip"></div>
    </div>

    <section class="charts-grid">
      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">US CPI Surprise History (Actual &minus; Cleveland Fed Nowcast)</div>
            <div class="chart-meta">Monthly MoM surprise in pp · Positive = Upside (Hot), Negative = Downside (Cool)</div>
          </div>
          <div class="chart-toggle" id="cpiSurpToggle">
            <button data-mode="core" class="active">Core CPI</button>
            <button data-mode="headline">Headline CPI</button>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch box" style="background:var(--rose)"></span>Upside Surprise (+)</span>
          <span class="legend-item"><span class="swatch box" style="background:var(--emerald)"></span>Downside Surprise (&minus;)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>3M Avg Surprise</span>
        </div>
        <div class="chart-wrap" id="chart-cpi-surp"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">US PCE Surprise History (Actual &minus; Cleveland Fed Nowcast)</div>
            <div class="chart-meta">Monthly MoM surprise in pp · Fed's preferred gauge vs. pre-release nowcast</div>
          </div>
          <div class="chart-toggle" id="pceSurpToggle">
            <button data-mode="core" class="active">Core PCE</button>
            <button data-mode="headline">Headline PCE</button>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch box" style="background:var(--rose)"></span>Upside Surprise (+)</span>
          <span class="legend-item"><span class="swatch box" style="background:var(--emerald)"></span>Downside Surprise (&minus;)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>3M Avg Surprise</span>
        </div>
        <div class="chart-wrap" id="chart-pce-surp"></div>
      </article>

      <article class="chart-card wide">
        <div class="chart-head">
          <div>
            <div class="chart-title">US Inflation Momentum — YoY vs. 3M &amp; 6M Annualized Run-Rates</div>
            <div class="chart-meta">3M SAAR above YoY signals upside re-acceleration; below YoY signals disinflation</div>
          </div>
          <div class="chart-toggle" id="momMetricToggle">
            <button data-metric="core_cpi" class="active">Core CPI</button>
            <button data-metric="core_pce">Core PCE</button>
            <button data-metric="cpi">Headline CPI</button>
            <button data-metric="supercore">Supercore</button>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>12M YoY %</span>
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>3M Annualized (SAAR)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>6M Annualized (SAAR)</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>2.0% Fed Target</span>
        </div>
        <div class="chart-wrap" id="chart-us-momentum"></div>
      </article>
    </section>
  </div>

  <!-- SECTION 2: US INFLATION BREAKDOWN -->
  <div class="section-block" data-section="us">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--blue)"></span>US Inflation Deep Dive — Headline, Core, Goods, Services, Shelter &amp; Trimmed Mean</div>
      <div class="section-sub">All US series sourced live from FRED (BLS, BEA, Dallas Fed, Cleveland Fed, Atlanta Fed)</div>
    </div>

    <section class="charts-grid">
      <article class="chart-card">
        <div class="chart-head">
          <div class="chart-title">US Headline Inflation — CPI, PCE &amp; PPI Final Demand</div>
          <div class="chart-meta">YoY %, SA (CPIAUCSL, PCEPI, PPIFIS)</div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>Headline CPI</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>Headline PCE</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Headline PPI</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>2.0% Target</span>
        </div>
        <div class="chart-wrap" id="chart-us-headline"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div class="chart-title">US Core Inflation — Core CPI, Core PCE &amp; Core PPI</div>
          <div class="chart-meta">YoY %, SA (CPILFESL, PCEPILFE, PPIFES)</div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>Core CPI</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Core PCE</span>
          <span class="legend-item"><span class="swatch" style="background:var(--orange)"></span>Core PPI</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>2.0% Target</span>
        </div>
        <div class="chart-wrap" id="chart-us-core"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">US Goods vs. Services Inflation</div>
            <div class="chart-meta">Core Goods, Core Services &amp; Headline Goods (SA)</div>
          </div>
          <div class="chart-toggle" id="gsModeToggle">
            <button data-mode="yoy" class="active">YoY %</button>
            <button data-mode="saar3">3M SAAR</button>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>Core Goods</span>
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>Core Services</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--slate)"></span>Headline Goods</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>2.0%</span>
        </div>
        <div class="chart-wrap" id="chart-us-goods-services"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">US Shelter vs. Services ex-Shelter ("Supercore")</div>
            <div class="chart-meta">Shelter, OER, Rent &amp; Services Less Rent of Shelter (SA)</div>
          </div>
          <div class="chart-toggle" id="shltModeToggle">
            <button data-mode="yoy" class="active">YoY %</button>
            <button data-mode="saar3">3M SAAR</button>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Shelter</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Services ex-Shelter</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--blue)"></span>OER</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--cyan)"></span>Rent</span>
        </div>
        <div class="chart-wrap" id="chart-us-shelter"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div class="chart-title">US Underlying Gauges — Trimmed Mean, Median &amp; Sticky</div>
          <div class="chart-meta">12M / YoY % (Dallas Fed, Cleveland Fed, Atlanta Fed)</div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--emerald)"></span>Dallas Trimmed PCE</span>
          <span class="legend-item"><span class="swatch" style="background:var(--accent)"></span>Cleve 16% Trimmed CPI</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Cleve Median CPI</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Atlanta Core Sticky</span>
        </div>
        <div class="chart-wrap" id="chart-us-underlying"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div class="chart-title">US Inflation Expectations — Market Breakevens &amp; Consumer</div>
          <div class="chart-meta">Monthly avg % (T5YIE, T5YIFR, UMich 1Y MICH)</div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>5Y Breakeven (T5YIE)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>5Y5Y Forward (T5YIFR)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>UMich 1Y Expect.</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>2.0%</span>
        </div>
        <div class="chart-wrap" id="chart-us-expectations"></div>
      </article>
    </section>

    <div class="section-header" style="margin-top:20px;">
      <div class="section-title"><span class="section-dot" style="background:var(--rose)"></span>Fed Chair Warsh&#8217;s PCE Inflation Breadth Tracker (BEA Table 2.4.4U)</div>
      <div class="section-sub">Share of ~243 disaggregated PCE leaf components growing &gt;3% (12M YoY &amp; 6M Ann.) vs. 2000–2019 pre-pandemic norm (~32.5%)</div>
    </div>

    <section class="kpi-grid" id="breadthKpiGrid"></section>

    <section class="charts-grid">
      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">PCE Inflation Breadth History (% of Detailed Components)</div>
            <div class="chart-meta">BEA Underlying Detail Table 2.4.4U · Horizontal green line = 2000–2019 pre-pandemic average (32.5%)</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>&gt;3% YoY (12M — Warsh Gauge)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>&gt;3% (6M Annualized)</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--amber)"></span>&gt;4% YoY (Hot Tail)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>&gt;2% YoY (Above Target)</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>Pre-COVID Norm (32.5%)</span>
        </div>
        <div class="chart-wrap" id="chart-warsh-breadth"></div>
      </article>

      <article class="chart-card" id="breadthBreakdownCard">
        <div class="chart-head">
          <div>
            <div class="chart-title">Latest Month Component Distribution &amp; Hottest Categories</div>
            <div class="chart-meta" id="breadthDistMeta">Distribution across all disaggregated BEA PCE leaf items</div>
          </div>
        </div>
        <div id="breadthDistBody"></div>
      </article>
    </section>
  </div>

  <!-- SECTION 3: GLOBAL G6 HIGH-LEVEL MONITOR -->
  <div class="section-block" data-section="global">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--emerald)"></span>Global G6 Inflation Monitor — US, Eurozone, UK, Japan, Canada &amp; Australia</div>
      <div class="section-sub">High-level cross-country comparison &amp; surprise impulse vs. prior 3-period trend and central bank targets</div>
    </div>

    <div class="table-card">
      <table class="scorecard" id="g6ScorecardTable"></table>
    </div>

    <section class="charts-grid">
      <article class="chart-card wide">
        <div class="chart-head">
          <div class="chart-title">Global G6 Headline Inflation Comparison (YoY %)</div>
          <div class="chart-meta">US CPI · Eurozone HICP · UK CPI · Japan CPI · Canada CPI · Australia CPI</div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>US</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>Eurozone</span>
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>UK</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Japan</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Canada</span>
          <span class="legend-item"><span class="swatch" style="background:var(--emerald)"></span>Australia (Q)</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--slate)"></span>2.0% Target</span>
        </div>
        <div class="chart-wrap" id="chart-g6-headline"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div class="chart-title">Global G6 Core / Trimmed Inflation (YoY %)</div>
          <div class="chart-meta">US Core CPI · EA Core HICP · UK Core · JP ex-Fresh · CA Trim · AU Trim</div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>US</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>Eurozone</span>
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>UK</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Japan</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Canada</span>
          <span class="legend-item"><span class="swatch" style="background:var(--emerald)"></span>Australia</span>
        </div>
        <div class="chart-wrap" id="chart-g6-core"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div class="chart-title">Global G6 Latest Surprise Impulse (pp)</div>
          <div class="chart-meta">Latest Headline &amp; Core YoY vs. prior 3-period avg (+ Upside / &minus; Downside)</div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch box" style="background:var(--rose)"></span>Headline Upside (+)</span>
          <span class="legend-item"><span class="swatch box" style="background:var(--emerald)"></span>Headline Downside (&minus;)</span>
          <span class="legend-item"><span class="swatch box" style="background:var(--amber)"></span>Core Impulse</span>
        </div>
        <div class="chart-wrap" id="chart-g6-surprises"></div>
      </article>
    </section>

    <section class="mini-grid" id="g6MiniGrid"></section>
  </div>

  <!-- SECTION 4: UPCOMING RELEASES & MARKET EXPECTATIONS -->
  <div class="section-block" data-section="calendar">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--violet)"></span>Upcoming Inflation Releases &amp; Market Expectations</div>
      <div class="section-sub">Live G6 economic calendar consensus (HKT), 60-day major release schedule paired with Cleveland Fed Nowcasts, and TIPS / Fed model expectations curve</div>
    </div>

    <section class="kpi-grid" id="calKpiGrid"></section>

    <div class="table-card">
      <div class="table-toolbar">
        <div>
          <div class="table-toolbar-title">This Week's G6 Inflation Calendar &amp; Market Consensus</div>
          <div class="table-toolbar-sub">Live weekly consensus feed (FairEconomy / ForexFactory) · All timestamps in Hong Kong Time (UTC+8)</div>
        </div>
        <div class="filter-bar">
          <div class="filter-bar" id="calEcoFilter">
            <button class="filter-chip active" data-eco="ALL">All G6</button>
            <button class="filter-chip" data-eco="US">US</button>
            <button class="filter-chip" data-eco="EA">EA</button>
            <button class="filter-chip" data-eco="UK">UK</button>
            <button class="filter-chip" data-eco="JP">JP</button>
            <button class="filter-chip" data-eco="CA">CA</button>
            <button class="filter-chip" data-eco="AU">AU</button>
          </div>
          <button class="filter-chip" id="calUpcomingToggle" title="Hide already-released prints from earlier this week">Upcoming Only</button>
        </div>
      </div>
      <table class="scorecard" id="ffCalendarTable"></table>
    </div>

    <div class="table-card">
      <div class="table-toolbar">
        <div>
          <div class="table-toolbar-title">Upcoming Major G6 Inflation Release Schedule (Next 60 Days)</div>
          <div class="table-toolbar-sub">Confirmed BEA API &amp; BLS release dates paired with Cleveland Fed Live Nowcasts + G6 central bank / statistical agency release cadence</div>
        </div>
      </div>
      <table class="scorecard" id="majorScheduleTable"></table>
    </div>

    <section class="charts-grid">
      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">US Inflation Expectations Term Structure (1Y &rarr; 10Y)</div>
            <div class="chart-meta">Cleveland Fed Expected Inflation Model vs. TIPS Market Breakevens &amp; UMich 1Y</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Cleve Fed Model (1Y–10Y)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>TIPS Breakeven (5Y, 10Y)</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--blue)"></span>5Y5Y Forward BEI</span>
          <span class="legend-item"><span class="swatch box" style="background:var(--rose)"></span>UMich 1Y Consumer</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>2.0% Fed Target</span>
        </div>
        <div class="chart-wrap" id="chart-exp-curve"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Market Breakevens &amp; Fed Model Expectations History</div>
            <div class="chart-meta">5Y/10Y TIPS Breakevens, 5Y5Y Forward &amp; Cleveland Fed 1Y/10Y Model (%)</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>5Y Breakeven</span>
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>10Y Breakeven</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>5Y5Y Fwd</span>
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>Cleve Model 1Y</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Cleve Model 10Y</span>
        </div>
        <div class="chart-wrap" id="chart-exp-history"></div>
      </article>
    </section>
  </div>

  <!-- SECTION 5: HIGH-FREQUENCY & LEADING US INFLATION SIGNALS -->
  <div class="section-block" data-section="highfreq">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--cyan)"></span>High-Frequency &amp; Leading US Inflation Signals</div>
      <div class="section-sub">Daily &amp; weekly energy, commodity &amp; FX inputs, Zillow new-lease asking rents vs. CPI Shelter (9–12m lead), and mid-month Regional Fed pricing surveys</div>
    </div>

    <section class="kpi-grid" id="hfKpiGrid"></section>

    <div class="table-card">
      <div class="table-toolbar">
        <div>
          <div class="table-toolbar-title">Real-Time &amp; Leading US Price Pressure Monitor</div>
          <div class="table-toolbar-sub">Live EIA weekly fuel, daily commodities &amp; Broad USD, Zillow ZORI/ZHVI shelter pipeline, and NY/Philly Fed mid-month pricing surveys</div>
        </div>
        <div class="filter-bar" id="hfCatFilter">
          <button class="filter-chip active" data-cat="ALL">All Signals</button>
          <button class="filter-chip" data-cat="energy">Energy</button>
          <button class="filter-chip" data-cat="inputs">Inputs &amp; FX</button>
          <button class="filter-chip" data-cat="shelter">Shelter</button>
          <button class="filter-chip" data-cat="pipeline">Pricing Pipeline</button>
        </div>
      </div>
      <table class="scorecard" id="hfMonitorTable"></table>
    </div>

    <section class="charts-grid">
      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Weekly Retail Fuel &amp; Energy Momentum (YoY %)</div>
            <div class="chart-meta">EIA Retail Gasoline &amp; Diesel, WTI Crude &amp; RBOB Futures — maps directly into CPI Energy</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>Retail Gasoline (GASREGW)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Retail Diesel (GASDESW)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--blue)"></span>WTI Crude Spot</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--cyan)"></span>RBOB Futures (RB=F)</span>
        </div>
        <div class="chart-wrap" id="chart-hf-energy"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Food, Industrial &amp; FX Goods Pipeline (YoY %)</div>
            <div class="chart-meta">Copper, Agriculture ETF (DBA) &amp; Inverted Broad USD vs. US Headline PPI YoY %</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>Copper Futures (HG=F)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--emerald)"></span>Agriculture ETF (DBA)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Broad USD (Inverted YoY)</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--blue)"></span>US Headline PPI YoY</span>
        </div>
        <div class="chart-wrap" id="chart-hf-inputs"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Shelter Pipeline: Zillow Asking Rents vs. CPI Shelter (YoY %)</div>
            <div class="chart-meta">New-lease ZORI asking rents lead official CPI Shelter (~35% CPI weight) by 9–12 months</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--cyan)"></span>Zillow Asking Rents (ZORI)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--violet)"></span>Zillow Home Values (ZHVI)</span>
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>US CPI Shelter</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--amber)"></span>US CPI Rent</span>
        </div>
        <div class="chart-wrap" id="chart-hf-shelter"></div>
      </article>

      <article class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Mid-Month Corporate Pricing Pipeline: Regional Fed Surveys</div>
            <div class="chart-meta">Empire State &amp; Philly Fed Prices Paid / Received diffusion indices (3–4 wks ahead of PPI/CPI)</div>
          </div>
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--rose)"></span>2-District Avg Prices Paid</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--amber)"></span>Empire State Paid</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--blue)"></span>Philly Fed Paid</span>
          <span class="legend-item"><span class="swatch" style="background:var(--emerald)"></span>2-District Avg Prices Received</span>
        </div>
        <div class="chart-wrap" id="chart-hf-pipeline"></div>
      </article>
    </section>
  </div>

  <footer>
    <div class="verify-bar" id="verifyBar"></div>
    <div class="series-tags" id="seriesTags"></div>
  </footer>
</div>

<div class="tooltip" id="tooltip"></div>
<div class="toast" id="toast"></div>

<div class="modal-backdrop" id="refreshModal" role="dialog" aria-modal="true" aria-labelledby="refreshModalTitle">
  <div class="modal-panel">
    <div class="modal-head">
      <div class="modal-title" id="refreshModalTitle">&#8635; On-Demand Data Refresh</div>
      <button class="modal-close" id="refreshCloseBtn" aria-label="Close">&times;</button>
    </div>
    <div class="modal-body">
      <div class="refresh-box" id="localServerBox" style="display:none;border-color:var(--emerald);">
        <div class="refresh-box-head">
          <span>Local Live Pipeline Detected</span>
          <span class="pill pill-ok">Ready</span>
        </div>
        <div class="refresh-desc">Connected to local <code>update_dashboard.py --serve</code>. Click below to fetch all live official inflation, high-frequency &amp; calendar sources immediately and hot-reload charts in place.</div>
        <div class="field-row">
          <button class="action-btn" id="localRefreshBtn">&#8635; Run Local Live Refresh Now</button>
        </div>
      </div>

      <div class="refresh-box">
        <div class="refresh-box-head">
          <span>Trigger Cloud Refresh (GitHub Actions)</span>
          <span class="pill pill-neutral" id="ghRunBadge">Checking...</span>
        </div>
        <div class="refresh-desc">
          Runs all live official &amp; high-frequency feeds (FRED/EIA/Regional Fed, Cleveland Fed, Zillow ZORI, Yahoo Finance commodities, Eurostat, UK ONS, Japan e-Stat, Bank of Canada, RBA/OECD, plus live G6 calendar &amp; BEA release schedules), updates GitHub Pages, and hot-reloads the fresh dataset right into this view (~35–55s).
        </div>
        <div class="field-row">
          <input type="text" class="text-input" id="refreshReason" placeholder="Optional note (e.g. US Nov CPI release)">
        </div>
        <label class="check-row">
          <input type="checkbox" id="refreshSendEmail">
          <span>Also email the refreshed weekly digest after update</span>
        </label>
        <details class="pat-details" id="patDetails">
          <summary id="patSummary">Configure GitHub Access Token (one-time browser setup)</summary>
          <div class="refresh-desc" style="margin-bottom:8px;">
            Create a fine-grained token at <a href="https://github.com/settings/personal-access-tokens/new" target="_blank" rel="noopener" style="color:var(--accent)">github.com/settings/personal-access-tokens/new</a> scoped only to <code>us-global-inflation-dashboard</code> with <b>Actions: Read and write</b>. Stored locally in your browser's <code>localStorage</code> only.
          </div>
          <div class="field-row">
            <input type="password" class="text-input" id="ghPatInput" placeholder="github_pat_..." autocomplete="off">
            <button class="action-btn secondary" id="savePatBtn" type="button">Save Token</button>
            <button class="action-btn secondary" id="clearPatBtn" type="button">Clear</button>
          </div>
        </details>
        <div class="field-row">
          <button class="action-btn" id="triggerGhBtn">&#9889; Trigger Live Refresh Now</button>
          <a class="action-btn secondary" id="openGhActionsLink" href="#" target="_blank" rel="noopener">Open GitHub Actions &#8599;</a>
        </div>
        <div class="status-log" id="refreshStatusLog"></div>
      </div>

      <div class="refresh-box">
        <div class="refresh-box-head">
          <span>Pull Latest Published Data (No Token Required)</span>
          <span class="pill pill-cool" id="currentDataStamp">—</span>
        </div>
        <div class="refresh-desc">
          Already triggered a refresh on GitHub or opened an emailed/saved copy? Fetch the newest committed <code>inflation_data.json</code> straight from GitHub and update all KPIs &amp; charts immediately.
        </div>
        <div class="field-row">
          <button class="action-btn secondary" id="pullLatestBtn">&#8635; Pull Latest Published Data</button>
        </div>
      </div>
    </div>
  </div>
</div>

<script>
let DATA = __INFLATION_DATA_JSON__;

const state = {
  range: "5Y",
  clampSpike: false,
  theme: localStorage.getItem("global-inflation-theme") || "dark",
  view: "all",
  cpiSurpMode: "core",
  pceSurpMode: "core",
  momMetric: "core_cpi",
  gsMode: "yoy",
  shltMode: "yoy",
  calEco: "ALL",
  calUpcomingOnly: false,
  hfCat: "ALL",
};

const SPIKE_START = "2021-04-01";
const SPIKE_END = "2023-03-31";

function applyTheme() {
  document.documentElement.setAttribute("data-theme", state.theme);
  document.getElementById("themeToggle").textContent =
    state.theme === "dark" ? "Light Mode" : "Dark Mode";
  localStorage.setItem("global-inflation-theme", state.theme);
}

function fmtSigned(v, dec = 2, suffix = "") {
  if (v === null || v === undefined || Number.isNaN(v)) return "—";
  const sign = v > 0 ? "+" : "";
  return `${sign}${Number(v).toLocaleString("en-US", {
    minimumFractionDigits: dec,
    maximumFractionDigits: dec,
  })}${suffix}`;
}

function fmtNum(v, dec = 2, suffix = "") {
  if (v === null || v === undefined || Number.isNaN(v)) return "—";
  return `${Number(v).toLocaleString("en-US", {
    minimumFractionDigits: dec,
    maximumFractionDigits: dec,
  })}${suffix}`;
}

function fmtDateShort(iso) {
  if (!iso) return "—";
  const [y, m, d] = iso.split("-");
  const months = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
  return d === "01" ? `${months[Number(m)-1]} ${y}` : `${months[Number(m)-1]} ${Number(d)}, ${y}`;
}

function parseDateMs(iso) { return Date.parse(iso + "T00:00:00Z"); }

function getCutoffMs(rows) {
  if (!rows.length || state.range === "MAX") return -Infinity;
  const maxDate = rows[rows.length - 1].date;
  const d = new Date(maxDate + "T00:00:00Z");
  const years = { "1Y": 1, "3Y": 3, "5Y": 5, "10Y": 10 }[state.range] || 5;
  d.setUTCFullYear(d.getUTCFullYear() - years);
  return d.getTime();
}

function filterRows(rows) {
  const cutoff = getCutoffMs(rows);
  return rows.filter(r => parseDateMs(r.date) >= cutoff);
}

function isSpikeDate(iso) { return iso >= SPIKE_START && iso <= SPIKE_END; }
function cssVar(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }

function pillHtml(sig) {
  if (!sig) return `<span class="pill pill-neutral">N/A</span>`;
  return `<span class="pill ${sig.pill || 'pill-neutral'}">${sig.label || 'N/A'}</span>`;
}

function valColorClass(v, thresh = 0.03) {
  if (v === null || v === undefined) return "";
  if (v >= thresh) return "val-hot";
  if (v <= -thresh) return "val-cool";
  return "";
}

function renderHeaderAndKpis() {
  const m = DATA.meta;
  const s = DATA.summary;
  document.getElementById("metaSubtitle").textContent =
    `Updated ${m.generated_at_hkt} (${m.generated_at_utc.replace("T"," ").replace("Z"," UTC")}) · US CPI: ${fmtDateShort(s.us_cpi.date)} · Core PCE: ${fmtDateShort(s.us_core_pce.date)} · Eurozone HICP: ${fmtDateShort(DATA.g6.EA.latest.date)}`;

  const nextNc = (s.upcoming_nowcasts && s.upcoming_nowcasts.length) ? s.upcoming_nowcasts[0] : null;
  const g6Up = s.g6_pulse.upside, g6Dn = s.g6_pulse.downside, g6In = s.g6_pulse.inline;
  const g6PulsePill = g6Up > g6Dn
    ? `<span class="pill pill-alert">Upside Bias</span>`
    : g6Dn > g6Up
      ? `<span class="pill pill-ok">Downside Bias</span>`
      : `<span class="pill pill-neutral">Mixed / Balanced</span>`;

  const cards = [
    {
      label: "US Headline CPI (YoY)",
      date: fmtDateShort(s.us_cpi.date),
      value: `${fmtNum(s.us_cpi.yoy, 2)}%`,
      sub: `<span>MoM: <b>${fmtSigned(s.us_cpi.mom, 2)}%</b></span><span>3M SAAR: <b>${fmtNum(s.us_cpi.saar3, 2)}%</b></span>`,
      pill: `${pillHtml(s.us_cpi.signal)} <span style="font-size:0.71rem">(${fmtSigned(s.us_cpi.surp_val, 2)} pp)</span>`,
    },
    {
      label: "US Core CPI (YoY)",
      date: fmtDateShort(s.us_core_cpi.date),
      value: `${fmtNum(s.us_core_cpi.yoy, 2)}%`,
      sub: `<span>MoM: <b>${fmtSigned(s.us_core_cpi.mom, 2)}%</b></span><span>3M SAAR: <b>${fmtNum(s.us_core_cpi.saar3, 2)}%</b></span>`,
      pill: `${pillHtml(s.us_core_cpi.signal)} <span style="font-size:0.71rem">(${fmtSigned(s.us_core_cpi.surp_val, 2)} pp)</span>`,
    },
    {
      label: "US Core PCE (Fed Target)",
      date: fmtDateShort(s.us_core_pce.date),
      value: `${fmtNum(s.us_core_pce.yoy, 2)}%`,
      sub: `<span>MoM: <b>${fmtSigned(s.us_core_pce.mom, 2)}%</b></span><span>3M SAAR: <b>${fmtNum(s.us_core_pce.saar3, 2)}%</b></span>`,
      pill: `${pillHtml(s.us_core_pce.signal)} <span style="font-size:0.71rem">(${fmtSigned(s.us_core_pce.surp_val, 2)} pp)</span>`,
    },
    {
      label: "US Core PPI Final Demand",
      date: fmtDateShort(s.us_core_ppi.date),
      value: `${fmtNum(s.us_core_ppi.yoy, 2)}%`,
      sub: `<span>Headline PPI: <b>${fmtNum(s.us_ppi.yoy, 2)}%</b></span><span>MoM: <b>${fmtSigned(s.us_core_ppi.mom, 2)}%</b></span>`,
      pill: pillHtml(s.us_core_ppi.signal),
    },
    {
      label: "US Services ex-Shelter",
      date: fmtDateShort(s.us_supercore.date),
      value: `${fmtNum(s.us_supercore.yoy, 2)}%`,
      sub: `<span>3M SAAR: <b>${fmtNum(s.us_supercore.saar3, 2)}%</b></span><span>Shelter: <b>${fmtNum(s.us_shelter.yoy, 2)}%</b></span>`,
      pill: pillHtml(s.us_supercore.signal),
    },
    {
      label: "US Trimmed Mean Gauges",
      date: fmtDateShort(s.us_dallas_trim.date),
      value: `${fmtNum(s.us_dallas_trim.yoy, 2)}%`,
      sub: `<span>Dallas PCE · Cleve CPI: <b>${fmtNum(s.us_cleve_trim.yoy, 2)}%</b></span><span>Sticky: <b>${fmtNum(s.us_atlanta_sticky.yoy, 2)}%</b></span>`,
      pill: pillHtml(s.us_cleve_trim.signal),
    },
    {
      label: nextNc ? `Cleve Fed Nowcast (${fmtDateShort(nextNc.date)})` : "Cleveland Fed Nowcast",
      date: s.nowcast_as_of ? s.nowcast_as_of.slice(0, 10) : "Live",
      value: nextNc ? `${fmtNum(nextNc.core_cpi_yoy_nc, 2)}% Core` : "—",
      sub: nextNc
        ? `<span>CPI: <b>${fmtNum(nextNc.cpi_yoy_nc, 2)}%</b></span><span>Core PCE: <b>${fmtNum(nextNc.core_pce_yoy_nc, 2)}%</b></span>`
        : `<span>Awaiting next cycle</span>`,
      pill: nextNc ? `<span class="pill pill-cool">MoM ${fmtSigned(nextNc.core_cpi_mom_nc, 2)}%</span>` : "",
    },
    {
      label: "Global G6 Surprise Pulse",
      date: "US · EA · UK · JP · CA · AU",
      value: `${g6Up} Up / ${g6Dn} Down`,
      sub: `<span>${g6In} In-Line</span><span>5Y5Y BEI: <b>${fmtNum(s.expectations.t5yifr, 2)}%</b></span>`,
      pill: g6PulsePill,
    },
  ];

  document.getElementById("kpiGrid").innerHTML = cards.map(c => `
    <div class="kpi-card">
      <div class="kpi-top">
        <span class="kpi-label">${c.label}</span>
        <span class="kpi-date">${c.date}</span>
      </div>
      <div class="kpi-value">${c.value}</div>
      <div class="kpi-sub">${c.sub} ${c.pill}</div>
    </div>
  `).join("");
}

function renderScorecards() {
  // 1. US Surprise & Momentum Scorecard
  const usRows = DATA.us_scorecard.map(r => `
    <tr>
      <td><span class="sc-name">${r.label}</span><span class="sc-cat">${r.category}</span></td>
      <td class="center">${fmtDateShort(r.date)}</td>
      <td><b>${fmtNum(r.yoy, 2)}%</b></td>
      <td class="${valColorClass(r.mom, 0.30)}">${r.is_rate_only ? (r.mom_ma3 !== null ? fmtNum(r.mom_ma3, 2) + "% 1M" : "—") : fmtSigned(r.mom, 2) + "%"}</td>
      <td>${fmtNum(r.saar3, 2)}%</td>
      <td>${fmtNum(r.saar6, 2)}%</td>
      <td class="${valColorClass(r.momentum_gap, 0.25)}">${fmtSigned(r.momentum_gap, 2)} pp</td>
      <td class="${valColorClass(r.surp_val, 0.04)}">
        ${fmtSigned(r.surp_val, 2)} pp
        <span class="sc-cat">${r.surp_basis || ""}</span>
      </td>
      <td class="center">${pillHtml(r.signal)}</td>
    </tr>
  `).join("");

  document.getElementById("usScorecardTable").innerHTML = `
    <thead>
      <tr>
        <th>US Inflation Measure</th>
        <th class="center">Latest</th>
        <th>YoY %</th>
        <th>MoM % / 1M Ann</th>
        <th>3M SAAR</th>
        <th>6M SAAR</th>
        <th>3M vs 12M</th>
        <th>Recent Surprise</th>
        <th class="center">Signal</th>
      </tr>
    </thead>
    <tbody>${usRows}</tbody>
  `;

  // Upcoming Cleveland Fed Nowcast Strip
  const ncs = DATA.summary.upcoming_nowcasts || [];
  document.getElementById("nowcastStrip").innerHTML = ncs.slice(0, 2).map(nc => `
    <div class="nowcast-box">
      <div class="nowcast-title">
        <span>Cleveland Fed Live Nowcast — ${fmtDateShort(nc.date)}</span>
        <span>As of ${(DATA.summary.nowcast_as_of || "").slice(0, 10)}</span>
      </div>
      <div class="nowcast-grid">
        <div><div class="nc-cell-lbl">Headline CPI</div><div class="nc-cell-val">${fmtNum(nc.cpi_yoy_nc, 2)}% YoY</div><div class="nc-cell-lbl">${fmtSigned(nc.cpi_mom_nc, 2)}% MoM</div></div>
        <div><div class="nc-cell-lbl">Core CPI</div><div class="nc-cell-val">${fmtNum(nc.core_cpi_yoy_nc, 2)}% YoY</div><div class="nc-cell-lbl">${fmtSigned(nc.core_cpi_mom_nc, 2)}% MoM</div></div>
        <div><div class="nc-cell-lbl">Headline PCE</div><div class="nc-cell-val">${fmtNum(nc.pce_yoy_nc, 2)}% YoY</div><div class="nc-cell-lbl">${fmtSigned(nc.pce_mom_nc, 2)}% MoM</div></div>
        <div><div class="nc-cell-lbl">Core PCE</div><div class="nc-cell-val">${fmtNum(nc.core_pce_yoy_nc, 2)}% YoY</div><div class="nc-cell-lbl">${fmtSigned(nc.core_pce_mom_nc, 2)}% MoM</div></div>
      </div>
    </div>
  `).join("");

  // 2. Global G6 Scorecard
  const order = ["US", "EA", "UK", "JP", "CA", "AU"];
  const g6Rows = order.map(code => {
    const c = DATA.g6[code];
    const l = c.latest;
    let extraNote = "";
    if (code === "AU" && l.extra_monthly) {
      const em = l.extra_monthly;
      extraNote = `<span class="sc-cat" style="color:var(--accent)">ABS/OECD Monthly (${fmtDateShort(em.date)}): ${fmtNum(em.headline_yoy, 1)}% HL / ${fmtNum(em.core_yoy, 1)}% Core</span>`;
    } else if (code === "JP" && l.extra_monthly) {
      extraNote = `<span class="sc-cat">Core-Core: ${fmtNum(l.extra_monthly.value, 1)}%</span>`;
    } else if (code === "CA" && l.extra_monthly) {
      extraNote = `<span class="sc-cat">CPI-Median: ${fmtNum(l.extra_monthly.value, 1)}%</span>`;
    }
    const surpNum = (code === "US" && l.nowcast_yoy_surp !== null && l.nowcast_yoy_surp !== undefined)
      ? l.nowcast_yoy_surp : l.composite_surp;
    const surpSub = (code === "US" && l.nowcast_yoy_surp !== null && l.nowcast_yoy_surp !== undefined)
      ? "vs Cleve Nowcast (YoY)" : "HL & Core vs Prior 3P";
    const momSuffix = code === "AU" ? "% QoQ" : "% MoM";
    return `
      <tr>
        <td><span class="sc-name">${c.name}</span><span class="sc-cat">${c.target_label} · ${c.source}</span></td>
        <td class="center">${fmtDateShort(l.date)}</td>
        <td><b>${fmtNum(l.headline_yoy, 2)}%</b>${extraNote}</td>
        <td><b>${fmtNum(l.core_yoy, 2)}%</b><span class="sc-cat">${c.core_label}</span></td>
        <td>${l.headline_mom !== null ? fmtSigned(l.headline_mom, 2) + momSuffix : "—"}</td>
        <td>${fmtNum(l.headline_ma3, 2)}%</td>
        <td class="${valColorClass(l.vs_target, 0.3)}">${fmtSigned(l.vs_target, 2)} pp</td>
        <td class="${valColorClass(surpNum, 0.10)}">
          ${fmtSigned(surpNum, 2)} pp
          <span class="sc-cat">${surpSub}</span>
        </td>
        <td class="center">${pillHtml(l.signal)}</td>
      </tr>
    `;
  }).join("");

  document.getElementById("g6ScorecardTable").innerHTML = `
    <thead>
      <tr>
        <th>Economy</th>
        <th class="center">Latest</th>
        <th>Headline YoY</th>
        <th>Core / Trimmed</th>
        <th>Latest MoM / QoQ</th>
        <th>3P Avg HL</th>
        <th>vs CB Target</th>
        <th>Surprise Impulse</th>
        <th class="center">Signal</th>
      </tr>
    </thead>
    <tbody>${g6Rows}</tbody>
  `;
}

function niceTicks(minVal, maxVal, count = 5) {
  if (!Number.isFinite(minVal) || !Number.isFinite(maxVal)) return [0, 1];
  if (minVal === maxVal) { minVal -= 1; maxVal += 1; }
  const span = maxVal - minVal;
  const rawStep = span / Math.max(1, count - 1);
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / mag;
  const step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 2.5 ? 2.5 : norm <= 5 ? 5 : 10) * mag;
  const lo = Math.floor(minVal / step) * step;
  const hi = Math.ceil(maxVal / step) * step;
  const ticks = [];
  for (let v = lo; v <= hi + step * 0.25; v += step) {
    ticks.push(Math.abs(v) < 1e-10 ? 0 : Number(v.toFixed(6)));
  }
  return ticks;
}

function computeDomain(rows, keys, opts = {}) {
  const vals = [];
  for (const r of rows) {
    if (state.clampSpike && opts.clampSpike !== false && isSpikeDate(r.date)) continue;
    for (const k of keys) {
      const v = r[k];
      if (v !== null && v !== undefined && Number.isFinite(v)) vals.push(v);
    }
  }
  if (!vals.length) {
    for (const r of rows) {
      for (const k of keys) {
        const v = r[k];
        if (v !== null && v !== undefined && Number.isFinite(v)) vals.push(v);
      }
    }
  }
  if (!vals.length) return { min: 0, max: 5, ticks: [0, 1, 2, 3, 4, 5] };
  let lo = Math.min(...vals);
  let hi = Math.max(...vals);
  if (opts.includeZero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
  if (opts.minFloor !== undefined) lo = Math.min(lo, opts.minFloor);
  if (opts.maxCeil !== undefined) hi = Math.max(hi, opts.maxCeil);
  const pad = (hi - lo) * 0.09 || 0.5;
  if (!opts.exactFloor) lo -= pad;
  hi += pad;
  const ticks = niceTicks(lo, hi, opts.tickCount || 5);
  return { min: ticks[0], max: ticks[ticks.length - 1], ticks };
}

const tooltipEl = document.getElementById("tooltip");

function showTooltip(evt, title, items) {
  tooltipEl.innerHTML = `
    <div class="tooltip-date">${title}</div>
    ${items.map(it => `
      <div class="tooltip-row">
        <span class="tooltip-label"><span class="tooltip-dot" style="background:${it.color}"></span>${it.label}</span>
        <span class="tooltip-val">${it.text}</span>
      </div>
    `).join("")}
  `;
  tooltipEl.style.display = "block";
  const pad = 14;
  const tw = tooltipEl.offsetWidth;
  const th = tooltipEl.offsetHeight;
  let left = evt.clientX + pad;
  let top = evt.clientY - th / 2;
  if (left + tw > window.innerWidth - 10) left = evt.clientX - tw - pad;
  if (top < 10) top = 10;
  if (top + th > window.innerHeight - 10) top = window.innerHeight - th - 10;
  tooltipEl.style.left = `${left}px`;
  tooltipEl.style.top = `${top}px`;
}

function hideTooltip() { tooltipEl.style.display = "none"; }

function drawChart(containerId, config) {
  const el = document.getElementById(containerId);
  if (!el) return;
  const rows = filterRows(config.rows);
  if (rows.length < 2) {
    el.innerHTML = `<div style="padding:24px;color:var(--text-dim)">No data in range</div>`;
    return;
  }

  const width = Math.max(280, el.clientWidth || 560);
  const height = el.clientHeight || 275;
  const pad = { top: 14, right: 16, bottom: 26, left: 48 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;

  const times = rows.map(r => parseDateMs(r.date));
  const tMin = times[0];
  const tMax = times[times.length - 1];
  const xScale = t => pad.left + ((t - tMin) / Math.max(1, tMax - tMin)) * plotW;

  const leftDomain = computeDomain(rows, config.leftKeys, config.leftOpts || {});
  const yLeft = v => {
    const clamped = Math.max(leftDomain.min, Math.min(leftDomain.max, v));
    return pad.top + (1 - (clamped - leftDomain.min) / Math.max(1e-9, leftDomain.max - leftDomain.min)) * plotH;
  };

  const clipId = `clip-${containerId}`;
  const gridColor = cssVar("--grid");
  const axisColor = cssVar("--axis");
  const textDim = cssVar("--text-dim");
  const recFill = cssVar("--recession");

  const parts = [];
  parts.push(`<svg viewBox="0 0 ${width} ${height}" xmlns="http://www.w3.org/2000/svg">`);
  parts.push(`<defs><clipPath id="${clipId}"><rect x="${pad.left}" y="${pad.top}" width="${plotW}" height="${plotH}"/></clipPath></defs>`);

  // Recession shading
  if (config.recessions !== false) {
    parts.push(`<g clip-path="url(#${clipId})">`);
    for (const rec of DATA.recessions) {
      const rs = parseDateMs(rec.start), re = parseDateMs(rec.end);
      if (re < tMin || rs > tMax) continue;
      const x1 = Math.max(pad.left, xScale(rs));
      const x2 = Math.min(pad.left + plotW, xScale(re));
      if (x2 > x1) {
        parts.push(`<rect x="${x1.toFixed(1)}" y="${pad.top}" width="${(x2 - x1).toFixed(1)}" height="${plotH}" fill="${recFill}"/>`);
      }
    }
    parts.push(`</g>`);
  }

  // Gridlines & Left Y ticks
  for (const tv of leftDomain.ticks) {
    const y = yLeft(tv);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${gridColor}" stroke-width="1"/>`);
    const label = config.leftTickFmt ? config.leftTickFmt(tv) : `${fmtNum(tv, 1)}%`;
    parts.push(`<text x="${pad.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" font-size="10.5" fill="${textDim}">${label}</text>`);
  }

  // X-axis ticks
  const tickCount = Math.min(7, Math.max(3, Math.floor(plotW / 105)));
  for (let i = 0; i < tickCount; i++) {
    const idx = Math.round((i / Math.max(1, tickCount - 1)) * (rows.length - 1));
    const x = xScale(times[idx]);
    const iso = rows[idx].date;
    const lbl = state.range === "1Y" ? fmtDateShort(iso) : iso.slice(0, 7);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${pad.top + plotH}" x2="${x.toFixed(1)}" y2="${pad.top + plotH + 4}" stroke="${axisColor}" stroke-width="1"/>`);
    parts.push(`<text x="${x.toFixed(1)}" y="${height - 6}" text-anchor="middle" font-size="10.5" fill="${textDim}">${lbl}</text>`);
  }

  parts.push(`<g clip-path="url(#${clipId})">`);
  // Reference lines
  for (const ref of (config.refLines || [])) {
    const y = yLeft(ref.value);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${ref.color}" stroke-width="${ref.width || 1.2}" ${ref.dash ? `stroke-dasharray="${ref.dash}"` : ""}/>`);
  }

  // Signed surprise bars (rose for positive, emerald for negative)
  if (config.signedBarKey) {
    const bw = Math.max(2, Math.min(13, (plotW / rows.length) * 0.68));
    const y0 = yLeft(0);
    const cPos = cssVar("--rose");
    const cNeg = cssVar("--emerald");
    for (let i = 0; i < rows.length; i++) {
      const v = rows[i][config.signedBarKey];
      if (v === null || v === undefined || !Number.isFinite(v)) continue;
      const x = xScale(times[i]) - bw / 2;
      const yv = yLeft(v);
      const yTop = Math.min(y0, yv);
      const h = Math.max(1, Math.abs(yv - y0));
      parts.push(`<rect x="${x.toFixed(1)}" y="${yTop.toFixed(1)}" width="${bw.toFixed(1)}" height="${h.toFixed(1)}" rx="1.2" fill="${v >= 0 ? cPos : cNeg}" opacity="0.78"/>`);
    }
  }

  // Lines
  for (const line of (config.lines || [])) {
    let dPath = "";
    let segStarted = false;
    const pts = [];
    for (let i = 0; i < rows.length; i++) {
      const v = rows[i][line.key];
      if (v === null || v === undefined || !Number.isFinite(v)) {
        if (!line.connectNulls) segStarted = false;
        continue;
      }
      const x = xScale(times[i]);
      const y = yLeft(v);
      dPath += `${segStarted ? "L" : "M"}${x.toFixed(1)},${y.toFixed(1)}`;
      segStarted = true;
      pts.push([x, y]);
    }
    if (dPath) {
      parts.push(`<path d="${dPath}" fill="none" stroke="${line.color}" stroke-width="${line.width || 2.1}" ${line.dash ? `stroke-dasharray="${line.dash}"` : ""} stroke-linejoin="round" stroke-linecap="round"/>`);
    }
    if (line.dots && pts.length <= 40) {
      for (const [px, py] of pts) {
        parts.push(`<circle cx="${px.toFixed(1)}" cy="${py.toFixed(1)}" r="2.6" fill="${line.color}"/>`);
      }
    }
  }

  parts.push(`<line class="xhair" x1="0" y1="${pad.top}" x2="0" y2="${pad.top + plotH}" stroke="${axisColor}" stroke-width="1" stroke-dasharray="3,3" style="display:none"/>`);
  parts.push(`</g>`);
  parts.push(`<rect class="overlay" x="${pad.left}" y="${pad.top}" width="${plotW}" height="${plotH}" fill="transparent" style="cursor:crosshair"/>`);
  parts.push(`</svg>`);

  el.innerHTML = parts.join("");
  const svg = el.querySelector("svg");
  const overlay = svg.querySelector(".overlay");
  const xhair = svg.querySelector(".xhair");

  overlay.addEventListener("mousemove", evt => {
    const rect = svg.getBoundingClientRect();
    const mx = ((evt.clientX - rect.left) / rect.width) * width;
    const ratio = Math.max(0, Math.min(1, (mx - pad.left) / plotW));
    const targetTime = tMin + ratio * (tMax - tMin);
    let lo = 0, hi = times.length - 1;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (times[mid] < targetTime) lo = mid + 1;
      else hi = mid;
    }
    let idx = lo;
    if (idx > 0 && Math.abs(times[idx - 1] - targetTime) < Math.abs(times[idx] - targetTime)) idx--;
    const r = rows[idx];
    const cx = xScale(times[idx]);
    xhair.setAttribute("x1", cx.toFixed(1));
    xhair.setAttribute("x2", cx.toFixed(1));
    xhair.style.display = "block";
    showTooltip(evt, fmtDateShort(r.date), config.tooltip(r));
  });

  overlay.addEventListener("mouseleave", () => {
    xhair.style.display = "none";
    hideTooltip();
  });
}

function drawG6SurpriseBars(containerId) {
  const el = document.getElementById(containerId);
  if (!el) return;
  const order = ["US", "EA", "UK", "JP", "CA", "AU"];
  const items = order.map(code => {
    const c = DATA.g6[code];
    const l = c.latest;
    const hl = (code === "US" && l.nowcast_yoy_surp !== null && l.nowcast_yoy_surp !== undefined)
      ? l.nowcast_yoy_surp : (l.headline_surp ?? 0);
    const cr = (code === "US" && l.nowcast_core_yoy_surp !== null && l.nowcast_core_yoy_surp !== undefined)
      ? l.nowcast_core_yoy_surp : (l.core_surp ?? 0);
    return { code, name: c.name, date: l.date, hl, cr, sig: l.signal };
  });

  const width = Math.max(300, el.clientWidth || 560);
  const height = el.clientHeight || 275;
  const pad = { top: 18, right: 18, bottom: 34, left: 48 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;

  const vals = items.flatMap(d => [d.hl, d.cr]).filter(Number.isFinite);
  const absMax = Math.max(0.4, ...vals.map(Math.abs)) * 1.2;
  const ticks = niceTicks(-absMax, absMax, 5);
  const lo = ticks[0], hi = ticks[ticks.length - 1];
  const yScale = v => pad.top + (1 - (v - lo) / Math.max(1e-9, hi - lo)) * plotH;
  const y0 = yScale(0);

  const gridColor = cssVar("--grid");
  const axisColor = cssVar("--axis");
  const textDim = cssVar("--text-dim");
  const textColor = cssVar("--text");
  const cRose = cssVar("--rose");
  const cEmerald = cssVar("--emerald");
  const cAmber = cssVar("--amber");

  const parts = [`<svg viewBox="0 0 ${width} ${height}" xmlns="http://www.w3.org/2000/svg">`];
  for (const tv of ticks) {
    const y = yScale(tv);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${tv === 0 ? axisColor : gridColor}" stroke-width="${tv === 0 ? 1.3 : 1}"/>`);
    parts.push(`<text x="${pad.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" font-size="10.5" fill="${textDim}">${fmtSigned(tv, 2)}</text>`);
  }

  const slotW = plotW / items.length;
  const barW = Math.min(24, slotW * 0.28);
  items.forEach((it, idx) => {
    const cx = pad.left + slotW * (idx + 0.5);
    const hlY = yScale(it.hl);
    const crY = yScale(it.cr);
    const hlColor = it.hl >= 0 ? cRose : cEmerald;
    parts.push(`<rect class="g6-bar" data-idx="${idx}" x="${(cx - barW - 2).toFixed(1)}" y="${Math.min(y0, hlY).toFixed(1)}" width="${barW.toFixed(1)}" height="${Math.max(1.5, Math.abs(hlY - y0)).toFixed(1)}" rx="3" fill="${hlColor}" opacity="0.85"/>`);
    parts.push(`<rect class="g6-bar" data-idx="${idx}" x="${(cx + 2).toFixed(1)}" y="${Math.min(y0, crY).toFixed(1)}" width="${barW.toFixed(1)}" height="${Math.max(1.5, Math.abs(crY - y0)).toFixed(1)}" rx="3" fill="${cAmber}" opacity="0.82"/>`);
    parts.push(`<text x="${cx.toFixed(1)}" y="${height - 10}" text-anchor="middle" font-size="11" font-weight="600" fill="${textColor}">${it.code}</text>`);
  });
  parts.push(`</svg>`);
  el.innerHTML = parts.join("");

  el.querySelectorAll(".g6-bar").forEach(rect => {
    rect.style.cursor = "pointer";
    rect.addEventListener("mousemove", evt => {
      const it = items[Number(rect.dataset.idx)];
      showTooltip(evt, `${it.name} (${fmtDateShort(it.date)})`, [
        { label: "Headline Surprise", color: it.hl >= 0 ? cRose : cEmerald, text: `${fmtSigned(it.hl, 2)} pp` },
        { label: "Core Surprise", color: cAmber, text: `${fmtSigned(it.cr, 2)} pp` },
        { label: "Signal", color: it.hl >= 0 ? cRose : cEmerald, text: it.sig.label },
      ]);
    });
    rect.addEventListener("mouseleave", hideTooltip);
  });
}

function renderG6MiniCards() {
  const countries = ["EA", "UK", "JP", "CA", "AU"];
  const grid = document.getElementById("g6MiniGrid");
  grid.innerHTML = countries.map(code => {
    const c = DATA.g6[code];
    const l = c.latest;
    return `
      <article class="chart-card mini">
        <div class="chart-head">
          <div>
            <div class="chart-title">${c.name} — ${fmtNum(l.headline_yoy, 1)}% HL / ${fmtNum(l.core_yoy, 1)}% Core</div>
            <div class="chart-meta">${fmtDateShort(l.date)} · ${c.target_label}</div>
          </div>
          ${pillHtml(l.signal)}
        </div>
        <div class="legend">
          <span class="legend-item"><span class="swatch" style="background:var(--accent)"></span>Headline YoY</span>
          <span class="legend-item"><span class="swatch" style="background:var(--amber)"></span>${c.core_label}</span>
          <span class="legend-item"><span class="swatch dashed" style="border-color:var(--emerald)"></span>Target (${c.target}%)</span>
        </div>
        <div class="chart-wrap" id="mini-${code}"></div>
      </article>
    `;
  }).join("");

  const cAccent = cssVar("--accent");
  const cAmber = cssVar("--amber");
  const cEmerald = cssVar("--emerald");
  const cSlate = cssVar("--slate");

  countries.forEach(code => {
    const c = DATA.g6[code];
    drawChart(`mini-${code}`, {
      rows: c.rows,
      leftKeys: ["headline_yoy", "core_yoy"],
      leftOpts: { includeZero: false, minFloor: 0, maxCeil: 3.5, tickCount: 4 },
      refLines: [{ value: c.target, color: cEmerald, width: 1.2, dash: "4,3" }],
      recessions: false,
      lines: [
        { key: "headline_yoy", color: cAccent, width: 2.1, connectNulls: true },
        { key: "core_yoy", color: cAmber, width: 1.9, connectNulls: true },
      ],
      tooltip: r => [
        { label: "Headline YoY", color: cAccent, text: `${fmtNum(r.headline_yoy, 2)}%` },
        { label: c.core_label, color: cAmber, text: `${fmtNum(r.core_yoy, 2)}%` },
        { label: "3P Avg HL", color: cSlate, text: `${fmtNum(r.headline_ma3, 2)}%` },
        { label: "Trend Surprise", color: (r.headline_surp ?? 0) >= 0 ? cssVar("--rose") : cEmerald, text: `${fmtSigned(r.headline_surp, 2)} pp` },
      ],
    });
  });
}

function renderAllCharts() {
  const cBlue = cssVar("--blue");
  const cCyan = cssVar("--cyan");
  const cEmerald = cssVar("--emerald");
  const cAmber = cssVar("--amber");
  const cRose = cssVar("--rose");
  const cViolet = cssVar("--violet");
  const cOrange = cssVar("--orange");
  const cSlate = cssVar("--slate");
  const cAccent = cssVar("--accent");
  const cAxis = cssVar("--axis");

  // 1. US CPI Surprises
  const cpiKey = state.cpiSurpMode === "core" ? "core_cpi_mom_surp" : "cpi_mom_surp";
  const cpiMaKey = state.cpiSurpMode === "core" ? "core_cpi_mom_surp_ma3" : "cpi_mom_surp_ma3";
  const cpiNcKey = state.cpiSurpMode === "core" ? "core_cpi_mom_nc" : "cpi_mom_nc";
  drawChart("chart-cpi-surp", {
    rows: DATA.series.us_surprises.filter(r => r[cpiKey] !== null),
    leftKeys: [cpiKey, cpiMaKey],
    leftOpts: { includeZero: true, clampSpike: false, minFloor: -0.25, maxCeil: 0.25 },
    leftTickFmt: v => `${fmtSigned(v, 2)}`,
    refLines: [{ value: 0, color: cAxis, width: 1.2 }],
    signedBarKey: cpiKey,
    lines: [{ key: cpiMaKey, color: cAmber, width: 2.1 }],
    tooltip: r => [
      { label: `${state.cpiSurpMode === "core" ? "Core CPI" : "Headline CPI"} MoM Surprise`, color: (r[cpiKey] ?? 0) >= 0 ? cRose : cEmerald, text: `${fmtSigned(r[cpiKey], 2)} pp` },
      { label: "Pre-Release Nowcast", color: cSlate, text: `${fmtSigned(r[cpiNcKey], 2)}% MoM` },
      { label: "3M Avg Surprise", color: cAmber, text: `${fmtSigned(r[cpiMaKey], 2)} pp` },
    ],
  });

  // 2. US PCE Surprises
  const pceKey = state.pceSurpMode === "core" ? "core_pce_mom_surp" : "pce_mom_surp";
  const pceMaKey = state.pceSurpMode === "core" ? "core_pce_mom_surp_ma3" : "pce_mom_surp_ma3";
  const pceNcKey = state.pceSurpMode === "core" ? "core_pce_mom_nc" : "pce_mom_nc";
  drawChart("chart-pce-surp", {
    rows: DATA.series.us_surprises.filter(r => r[pceKey] !== null),
    leftKeys: [pceKey, pceMaKey],
    leftOpts: { includeZero: true, clampSpike: false, minFloor: -0.20, maxCeil: 0.20 },
    leftTickFmt: v => `${fmtSigned(v, 2)}`,
    refLines: [{ value: 0, color: cAxis, width: 1.2 }],
    signedBarKey: pceKey,
    lines: [{ key: pceMaKey, color: cCyan, width: 2.1 }],
    tooltip: r => [
      { label: `${state.pceSurpMode === "core" ? "Core PCE" : "Headline PCE"} MoM Surprise`, color: (r[pceKey] ?? 0) >= 0 ? cRose : cEmerald, text: `${fmtSigned(r[pceKey], 2)} pp` },
      { label: "Pre-Release Nowcast", color: cSlate, text: `${fmtSigned(r[pceNcKey], 2)}% MoM` },
      { label: "3M Avg Surprise", color: cCyan, text: `${fmtSigned(r[pceMaKey], 2)} pp` },
    ],
  });

  // 3. US Momentum (YoY vs 3M SAAR vs 6M SAAR)
  let momRows = DATA.series.us_headline_core;
  let kYoy = `${state.momMetric}_yoy`, kS3 = `${state.momMetric}_saar3`, kS6 = `${state.momMetric}_saar6`;
  if (state.momMetric === "supercore") {
    momRows = DATA.series.us_shelter;
    kYoy = "supercore_yoy"; kS3 = "supercore_saar3"; kS6 = "shelter_saar3";
  }
  const momLines = [
    { key: kYoy, color: cBlue, width: 2.3 },
    { key: kS3, color: cRose, width: 1.9 },
  ];
  if (state.momMetric !== "supercore") {
    momLines.push({ key: kS6, color: cAmber, width: 1.9 });
  }
  drawChart("chart-us-momentum", {
    rows: momRows.filter(r => r[kYoy] !== null),
    leftKeys: state.momMetric === "supercore" ? [kYoy, kS3] : [kYoy, kS3, kS6],
    leftOpts: { includeZero: false, minFloor: 0, maxCeil: 4.5 },
    refLines: [{ value: 2.0, color: cEmerald, width: 1.3, dash: "5,4" }],
    lines: momLines,
    tooltip: r => {
      const out = [
        { label: "12M YoY %", color: cBlue, text: `${fmtNum(r[kYoy], 2)}%` },
        { label: "3M Annualized", color: cRose, text: `${fmtNum(r[kS3], 2)}%` },
      ];
      if (state.momMetric !== "supercore") {
        out.push({ label: "6M Annualized", color: cAmber, text: `${fmtNum(r[kS6], 2)}%` });
      }
      return out;
    },
  });

  // 4. US Headline (CPI, PCE, PPI)
  drawChart("chart-us-headline", {
    rows: DATA.series.us_headline_core.filter(r => r.cpi_yoy !== null),
    leftKeys: ["cpi_yoy", "pce_yoy", "ppi_yoy"],
    leftOpts: { includeZero: true },
    refLines: [
      { value: 0, color: cAxis, width: 1.0 },
      { value: 2.0, color: cEmerald, width: 1.3, dash: "5,4" },
    ],
    lines: [
      { key: "cpi_yoy", color: cBlue, width: 2.2 },
      { key: "pce_yoy", color: cCyan, width: 2.0 },
      { key: "ppi_yoy", color: cAmber, width: 1.7 },
    ],
    tooltip: r => [
      { label: "Headline CPI YoY", color: cBlue, text: `${fmtNum(r.cpi_yoy, 2)}%` },
      { label: "Headline PCE YoY", color: cCyan, text: `${fmtNum(r.pce_yoy, 2)}%` },
      { label: "Headline PPI YoY", color: cAmber, text: `${fmtNum(r.ppi_yoy, 2)}%` },
    ],
  });

  // 5. US Core (Core CPI, Core PCE, Core PPI)
  drawChart("chart-us-core", {
    rows: DATA.series.us_headline_core.filter(r => r.core_cpi_yoy !== null),
    leftKeys: ["core_cpi_yoy", "core_pce_yoy", "core_ppi_yoy"],
    leftOpts: { minFloor: 0, maxCeil: 4.5 },
    refLines: [{ value: 2.0, color: cEmerald, width: 1.3, dash: "5,4" }],
    lines: [
      { key: "core_cpi_yoy", color: cRose, width: 2.2 },
      { key: "core_pce_yoy", color: cViolet, width: 2.1 },
      { key: "core_ppi_yoy", color: cOrange, width: 1.7 },
    ],
    tooltip: r => [
      { label: "Core CPI YoY", color: cRose, text: `${fmtNum(r.core_cpi_yoy, 2)}%` },
      { label: "Core PCE YoY", color: cViolet, text: `${fmtNum(r.core_pce_yoy, 2)}%` },
      { label: "Core PPI YoY", color: cOrange, text: `${fmtNum(r.core_ppi_yoy, 2)}%` },
    ],
  });

  // 6. US Goods vs Services
  const gsSuf = state.gsMode === "saar3" ? "saar3" : "yoy";
  drawChart("chart-us-goods-services", {
    rows: DATA.series.us_components.filter(r => r[`core_goods_${gsSuf}`] !== null),
    leftKeys: [`core_goods_${gsSuf}`, `core_services_${gsSuf}`, `goods_${gsSuf}`],
    leftOpts: { includeZero: true },
    refLines: [
      { value: 0, color: cAxis, width: 1.0 },
      { value: 2.0, color: cEmerald, width: 1.2, dash: "5,4" },
    ],
    lines: [
      { key: `core_goods_${gsSuf}`, color: cCyan, width: 2.2 },
      { key: `core_services_${gsSuf}`, color: cRose, width: 2.2 },
      { key: `goods_${gsSuf}`, color: cSlate, width: 1.4, dash: "4,3" },
    ],
    tooltip: r => [
      { label: `Core Goods (${state.gsMode.toUpperCase()})`, color: cCyan, text: `${fmtNum(r[`core_goods_${gsSuf}`], 2)}%` },
      { label: `Core Services (${state.gsMode.toUpperCase()})`, color: cRose, text: `${fmtNum(r[`core_services_${gsSuf}`], 2)}%` },
      { label: `Headline Goods (${state.gsMode.toUpperCase()})`, color: cSlate, text: `${fmtNum(r[`goods_${gsSuf}`], 2)}%` },
    ],
  });

  // 7. US Shelter vs Services ex-Shelter
  const shSuf = state.shltMode === "saar3" ? "saar3" : "yoy";
  drawChart("chart-us-shelter", {
    rows: DATA.series.us_shelter.filter(r => r[`shelter_${shSuf}`] !== null),
    leftKeys: [`shelter_${shSuf}`, `supercore_${shSuf}`, `oer_${shSuf}`, `rent_${shSuf}`],
    leftOpts: { minFloor: 0, maxCeil: 5 },
    refLines: [{ value: 2.0, color: cEmerald, width: 1.2, dash: "5,4" }],
    lines: [
      { key: `shelter_${shSuf}`, color: cAmber, width: 2.2 },
      { key: `supercore_${shSuf}`, color: cViolet, width: 2.2 },
      { key: `oer_${shSuf}`, color: cBlue, width: 1.5, dash: "4,3" },
      { key: `rent_${shSuf}`, color: cCyan, width: 1.5, dash: "3,3" },
    ],
    tooltip: r => [
      { label: `Shelter (${state.shltMode.toUpperCase()})`, color: cAmber, text: `${fmtNum(r[`shelter_${shSuf}`], 2)}%` },
      { label: `Services ex-Shelter`, color: cViolet, text: `${fmtNum(r[`supercore_${shSuf}`], 2)}%` },
      { label: `OER`, color: cBlue, text: `${fmtNum(r[`oer_${shSuf}`], 2)}%` },
      { label: `Rent`, color: cCyan, text: `${fmtNum(r[`rent_${shSuf}`], 2)}%` },
    ],
  });

  // 8. US Underlying (Trimmed Mean, Median, Sticky)
  drawChart("chart-us-underlying", {
    rows: DATA.series.us_underlying.filter(r => r.dallas_trim_pce_12m !== null || r.cleve_trim_cpi_yoy !== null),
    leftKeys: ["dallas_trim_pce_12m", "cleve_trim_cpi_yoy", "cleve_med_cpi_yoy", "atlanta_sticky_core"],
    leftOpts: { minFloor: 1.0, maxCeil: 4.5 },
    refLines: [{ value: 2.0, color: cEmerald, width: 1.2, dash: "5,4" }],
    lines: [
      { key: "dallas_trim_pce_12m", color: cEmerald, width: 2.2 },
      { key: "cleve_trim_cpi_yoy", color: cAccent, width: 2.0 },
      { key: "cleve_med_cpi_yoy", color: cViolet, width: 1.9 },
      { key: "atlanta_sticky_core", color: cAmber, width: 1.9 },
    ],
    tooltip: r => [
      { label: "Dallas Trimmed PCE (12M)", color: cEmerald, text: `${fmtNum(r.dallas_trim_pce_12m, 2)}%` },
      { label: "Cleve 16% Trimmed CPI", color: cAccent, text: `${fmtNum(r.cleve_trim_cpi_yoy, 2)}%` },
      { label: "Cleve Median CPI", color: cViolet, text: `${fmtNum(r.cleve_med_cpi_yoy, 2)}%` },
      { label: "Atlanta Core Sticky", color: cAmber, text: `${fmtNum(r.atlanta_sticky_core, 2)}%` },
    ],
  });

  // 9. US Expectations
  drawChart("chart-us-expectations", {
    rows: DATA.series.us_expectations.filter(r => r.t5yie !== null),
    leftKeys: ["t5yie", "t5yifr", "mich"],
    leftOpts: { minFloor: 1.0, maxCeil: 5.0 },
    refLines: [{ value: 2.0, color: cEmerald, width: 1.2, dash: "5,4" }],
    lines: [
      { key: "t5yie", color: cBlue, width: 2.1 },
      { key: "t5yifr", color: cCyan, width: 2.1 },
      { key: "mich", color: cRose, width: 1.8 },
    ],
    tooltip: r => [
      { label: "5Y Breakeven (T5YIE)", color: cBlue, text: `${fmtNum(r.t5yie, 2)}%` },
      { label: "5Y5Y Forward (T5YIFR)", color: cCyan, text: `${fmtNum(r.t5yifr, 2)}%` },
      { label: "UMich 1Y Expect.", color: cRose, text: `${fmtNum(r.mich, 1)}%` },
    ],
  });

  // 10. Global G6 Headline Comparison
  drawChart("chart-g6-headline", {
    rows: DATA.series.g6_headline,
    leftKeys: ["US", "EA", "UK", "JP", "CA", "AU"],
    leftOpts: { includeZero: true, maxCeil: 5.0 },
    refLines: [
      { value: 0, color: cAxis, width: 1.0 },
      { value: 2.0, color: cSlate, width: 1.3, dash: "5,4" },
    ],
    recessions: false,
    lines: [
      { key: "US", color: cBlue, width: 2.3, connectNulls: true },
      { key: "EA", color: cCyan, width: 2.0, connectNulls: true },
      { key: "UK", color: cRose, width: 2.0, connectNulls: true },
      { key: "JP", color: cAmber, width: 2.0, connectNulls: true },
      { key: "CA", color: cViolet, width: 1.9, connectNulls: true },
      { key: "AU", color: cEmerald, width: 1.9, connectNulls: true },
    ],
    tooltip: r => [
      { label: "US CPI", color: cBlue, text: `${fmtNum(r.US, 2)}%` },
      { label: "Eurozone HICP", color: cCyan, text: `${fmtNum(r.EA, 2)}%` },
      { label: "UK CPI", color: cRose, text: `${fmtNum(r.UK, 2)}%` },
      { label: "Japan CPI", color: cAmber, text: `${fmtNum(r.JP, 2)}%` },
      { label: "Canada CPI", color: cViolet, text: `${fmtNum(r.CA, 2)}%` },
      { label: "Australia CPI (Q)", color: cEmerald, text: `${fmtNum(r.AU, 2)}%` },
    ],
  });

  // 11. Global G6 Core Comparison
  drawChart("chart-g6-core", {
    rows: DATA.series.g6_core,
    leftKeys: ["US", "EA", "UK", "JP", "CA", "AU"],
    leftOpts: { minFloor: 0, maxCeil: 4.5 },
    refLines: [{ value: 2.0, color: cSlate, width: 1.3, dash: "5,4" }],
    recessions: false,
    lines: [
      { key: "US", color: cBlue, width: 2.2, connectNulls: true },
      { key: "EA", color: cCyan, width: 2.0, connectNulls: true },
      { key: "UK", color: cRose, width: 2.0, connectNulls: true },
      { key: "JP", color: cAmber, width: 2.0, connectNulls: true },
      { key: "CA", color: cViolet, width: 1.9, connectNulls: true },
      { key: "AU", color: cEmerald, width: 1.9, connectNulls: true },
    ],
    tooltip: r => [
      { label: "US Core CPI", color: cBlue, text: `${fmtNum(r.US, 2)}%` },
      { label: "Eurozone Core HICP", color: cCyan, text: `${fmtNum(r.EA, 2)}%` },
      { label: "UK Core CPI", color: cRose, text: `${fmtNum(r.UK, 2)}%` },
      { label: "Japan Core (ex-Fresh)", color: cAmber, text: `${fmtNum(r.JP, 2)}%` },
      { label: "Canada CPI-Trim", color: cViolet, text: `${fmtNum(r.CA, 2)}%` },
      { label: "Australia Trimmed (Q)", color: cEmerald, text: `${fmtNum(r.AU, 2)}%` },
    ],
  });

  // 12. Global G6 Surprise Bars & Mini Country Grid
  drawG6SurpriseBars("chart-g6-surprises");
  renderG6MiniCards();

  // 13. Calendar & Expectations Charts
  drawExpectationsCurve("chart-exp-curve");
  drawChart("chart-exp-history", {
    rows: DATA.series.us_expectations.filter(r => r.t5yie !== null || r.expinf_1y !== null),
    leftKeys: ["t5yie", "t10yie", "t5yifr", "expinf_1y", "expinf_10y"],
    leftOpts: { minFloor: 1.0, maxCeil: 4.5 },
    refLines: [{ value: 2.0, color: cEmerald, width: 1.2, dash: "5,4" }],
    lines: [
      { key: "t5yie", color: cBlue, width: 2.0, connectNulls: true },
      { key: "t10yie", color: cCyan, width: 2.0, connectNulls: true },
      { key: "t5yifr", color: cEmerald, width: 1.7, dash: "4,3", connectNulls: true },
      { key: "expinf_1y", color: cRose, width: 2.0, connectNulls: true },
      { key: "expinf_10y", color: cViolet, width: 1.9, connectNulls: true },
    ],
    tooltip: r => [
      { label: "5Y TIPS Breakeven", color: cBlue, text: `${fmtNum(r.t5yie, 2)}%` },
      { label: "10Y TIPS Breakeven", color: cCyan, text: `${fmtNum(r.t10yie, 2)}%` },
      { label: "5Y5Y Forward BEI", color: cEmerald, text: `${fmtNum(r.t5yifr, 2)}%` },
      { label: "Cleve Fed 1Y Model", color: cRose, text: `${fmtNum(r.expinf_1y, 2)}%` },
      { label: "Cleve Fed 10Y Model", color: cViolet, text: `${fmtNum(r.expinf_10y, 2)}%` },
    ],
  });

  // 14-17. High-Frequency & Leading US Inflation Signals
  const hfSeries = (DATA.high_freq && DATA.high_freq.series) || {};
  if ((hfSeries.energy_weekly || []).length) {
    drawChart("chart-hf-energy", {
      rows: hfSeries.energy_weekly.filter(r => r.gas_yoy !== null || r.wti_yoy !== null),
      leftKeys: ["gas_yoy", "diesel_yoy", "wti_yoy", "rbob_yoy"],
      leftOpts: { minFloor: -30, maxCeil: 30 },
      refLines: [{ value: 0, color: cSlate, width: 1.2, dash: "4,4" }],
      lines: [
        { key: "gas_yoy", color: cRose, width: 2.2, connectNulls: true },
        { key: "diesel_yoy", color: cAmber, width: 1.9, connectNulls: true },
        { key: "wti_yoy", color: cBlue, width: 1.8, connectNulls: true },
        { key: "rbob_yoy", color: cCyan, width: 1.6, dash: "4,3", connectNulls: true },
      ],
      tooltip: r => [
        { label: "Retail Gasoline", color: cRose, text: `${fmtSigned(r.gas_yoy, 1)}% (${r.gas != null ? "$" + fmtNum(r.gas, 3) : "—"})` },
        { label: "Retail Diesel", color: cAmber, text: `${fmtSigned(r.diesel_yoy, 1)}% (${r.diesel != null ? "$" + fmtNum(r.diesel, 3) : "—"})` },
        { label: "WTI Crude Spot", color: cBlue, text: `${fmtSigned(r.wti_yoy, 1)}% (${r.wti != null ? "$" + fmtNum(r.wti, 2) : "—"})` },
        { label: "RBOB Futures", color: cCyan, text: `${fmtSigned(r.rbob_yoy, 1)}% (${r.rbob != null ? "$" + fmtNum(r.rbob, 3) : "—"})` },
      ],
    });
  }

  if ((hfSeries.inputs_weekly || []).length) {
    drawChart("chart-hf-inputs", {
      rows: hfSeries.inputs_weekly.filter(r => r.copper_yoy !== null || r.agri_yoy !== null || r.usd_inv_yoy !== null),
      leftKeys: ["copper_yoy", "agri_yoy", "usd_inv_yoy", "ppi_yoy"],
      leftOpts: { minFloor: -15, maxCeil: 20 },
      refLines: [{ value: 0, color: cSlate, width: 1.2, dash: "4,4" }],
      lines: [
        { key: "copper_yoy", color: cAmber, width: 2.0, connectNulls: true },
        { key: "agri_yoy", color: cEmerald, width: 2.0, connectNulls: true },
        { key: "usd_inv_yoy", color: cViolet, width: 1.9, connectNulls: true },
        { key: "ppi_yoy", color: cBlue, width: 1.8, dash: "5,4", connectNulls: true },
      ],
      tooltip: r => [
        { label: "Copper (HG=F)", color: cAmber, text: `${fmtSigned(r.copper_yoy, 1)}% (${r.copper != null ? "$" + fmtNum(r.copper, 3) : "—"})` },
        { label: "Agri ETF (DBA)", color: cEmerald, text: `${fmtSigned(r.agri_yoy, 1)}% (${r.agri != null ? "$" + fmtNum(r.agri, 2) : "—"})` },
        { label: "Broad USD (Inv YoY)", color: cViolet, text: `${fmtSigned(r.usd_inv_yoy, 1)}% (USD ${fmtSigned(r.usd_yoy, 1)}%)` },
        { label: "US Headline PPI", color: cBlue, text: `${fmtNum(r.ppi_yoy, 2)}% YoY` },
      ],
    });
  }

  if ((hfSeries.shelter_monthly || []).length) {
    drawChart("chart-hf-shelter", {
      rows: hfSeries.shelter_monthly.filter(r => r.zori_yoy !== null || r.cpi_shelter_yoy !== null),
      leftKeys: ["zori_yoy", "zhvi_yoy", "cpi_shelter_yoy", "cpi_rent_yoy"],
      leftOpts: { minFloor: 0, maxCeil: 8 },
      refLines: [{ value: 2.0, color: cEmerald, width: 1.2, dash: "5,4" }],
      lines: [
        { key: "zori_yoy", color: cCyan, width: 2.4, connectNulls: true },
        { key: "zhvi_yoy", color: cViolet, width: 1.8, connectNulls: true },
        { key: "cpi_shelter_yoy", color: cRose, width: 2.3, connectNulls: true },
        { key: "cpi_rent_yoy", color: cAmber, width: 1.8, dash: "4,3", connectNulls: true },
      ],
      tooltip: r => [
        { label: "Zillow Asking Rents (ZORI)", color: cCyan, text: `${fmtSigned(r.zori_yoy, 2)}%${r.zori != null ? " ($" + fmtNum(r.zori, 0) + ")" : ""}` },
        { label: "Zillow Home Values (ZHVI)", color: cViolet, text: `${fmtSigned(r.zhvi_yoy, 2)}%` },
        { label: "US CPI Shelter", color: cRose, text: `${fmtNum(r.cpi_shelter_yoy, 2)}%` },
        { label: "US CPI Rent", color: cAmber, text: `${fmtNum(r.cpi_rent_yoy, 2)}%` },
      ],
    });
  }

  if ((hfSeries.pipeline_monthly || []).length) {
    drawChart("chart-hf-pipeline", {
      rows: hfSeries.pipeline_monthly.filter(r => r.avg_paid !== null),
      leftKeys: ["avg_paid", "ny_paid", "philly_paid", "avg_rec"],
      leftOpts: { minFloor: 0, maxCeil: 65 },
      leftTickFmt: v => fmtNum(v, 0),
      refLines: [
        { value: 0, color: cSlate, width: 1.1, dash: "4,4" },
        { value: 30, color: cEmerald, width: 1.1, dash: "5,4" },
      ],
      lines: [
        { key: "avg_paid", color: cRose, width: 2.4, connectNulls: true },
        { key: "ny_paid", color: cAmber, width: 1.5, dash: "4,3", connectNulls: true },
        { key: "philly_paid", color: cBlue, width: 1.5, dash: "4,3", connectNulls: true },
        { key: "avg_rec", color: cEmerald, width: 2.1, connectNulls: true },
      ],
      tooltip: r => [
        { label: "2-District Avg Prices Paid", color: cRose, text: fmtNum(r.avg_paid, 1) },
        { label: "Empire State Paid (NY)", color: cAmber, text: fmtNum(r.ny_paid, 1) },
        { label: "Philly Fed Paid", color: cBlue, text: fmtNum(r.philly_paid, 1) },
        { label: "2-District Avg Prices Rec.", color: cEmerald, text: fmtNum(r.avg_rec, 1) },
        ...(r.ppi_yoy != null ? [{ label: "US Headline PPI YoY", color: cSlate, text: `${fmtNum(r.ppi_yoy, 2)}%` }] : []),
      ],
    });
  }

  // 18. Fed Chair Warsh PCE Inflation Breadth History
  const pb = DATA.pce_breadth;
  if (pb && (pb.series || []).length) {
    const preNorm = (pb.latest && pb.latest.pre_covid_avg_gt3 != null) ? pb.latest.pre_covid_avg_gt3 : 32.5;
    drawChart("chart-warsh-breadth", {
      rows: pb.series,
      leftKeys: ["pct_gt3", "pct_6m_gt3", "pct_gt4", "pct_gt2"],
      leftOpts: { minFloor: 10, maxCeil: 80 },
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      refLines: [
        { value: preNorm, color: cEmerald, width: 1.4, dash: "5,4" },
        { value: 50, color: cSlate, width: 1.0, dash: "3,4" },
      ],
      lines: [
        { key: "pct_gt3", color: cRose, width: 2.5, connectNulls: true },
        { key: "pct_6m_gt3", color: cCyan, width: 2.0, connectNulls: true },
        { key: "pct_gt4", color: cAmber, width: 1.7, dash: "4,3", connectNulls: true },
        { key: "pct_gt2", color: cViolet, width: 1.5, connectNulls: true },
      ],
      tooltip: r => [
        { label: ">3% YoY (Warsh Gauge)", color: cRose, text: `${fmtNum(r.pct_gt3, 1)}% (${r.cnt_gt3}/${r.total})` },
        { label: ">3% (6M Annualized)", color: cCyan, text: `${fmtNum(r.pct_6m_gt3, 1)}%` },
        { label: ">4% YoY (Hot Tail)", color: cAmber, text: `${fmtNum(r.pct_gt4, 1)}% (${r.cnt_gt4}/${r.total})` },
        { label: ">2% YoY (Above Target)", color: cViolet, text: `${fmtNum(r.pct_gt2, 1)}%` },
        { label: "Goods / Services >3%", color: cSlate, text: `${fmtNum(r.goods_pct_gt3, 1)}% / ${fmtNum(r.services_pct_gt3, 1)}%` },
      ],
    });
  }
}

function escHtml(str) {
  return String(str == null ? "" : str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function drawExpectationsCurve(containerId) {
  const el = document.getElementById(containerId);
  if (!el) return;
  const exp = (DATA.summary && DATA.summary.expectations) || {};
  const curve = exp.curve || [];
  if (!curve.length) {
    el.innerHTML = `<div style="padding:24px;color:var(--text-dim)">No expectations term-structure data</div>`;
    return;
  }

  const width = Math.max(300, el.clientWidth || 560);
  const height = el.clientHeight || 275;
  const pad = { top: 20, right: 26, bottom: 32, left: 48 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;

  const allVals = [2.0];
  curve.forEach(pt => {
    if (pt.model !== null && pt.model !== undefined) allVals.push(pt.model);
    if (pt.market !== null && pt.market !== undefined) allVals.push(pt.market);
    if (pt.consumer !== null && pt.consumer !== undefined) allVals.push(pt.consumer);
  });
  if (exp.t5yifr !== null && exp.t5yifr !== undefined) allVals.push(exp.t5yifr);

  const loRaw = Math.min(...allVals) - 0.35;
  const hiRaw = Math.max(...allVals) + 0.35;
  const ticks = niceTicks(Math.max(0.5, loRaw), hiRaw, 5);
  const yMin = ticks[0], yMax = ticks[ticks.length - 1];
  const yScale = v => pad.top + (1 - (v - yMin) / Math.max(1e-9, yMax - yMin)) * plotH;
  const xPos = idx => pad.left + ((idx + 0.5) / curve.length) * plotW;

  const gridColor = cssVar("--grid");
  const axisColor = cssVar("--axis");
  const textDim = cssVar("--text-dim");
  const textColor = cssVar("--text");
  const cViolet = cssVar("--violet");
  const cCyan = cssVar("--cyan");
  const cBlue = cssVar("--blue");
  const cRose = cssVar("--rose");
  const cEmerald = cssVar("--emerald");

  const parts = [`<svg viewBox="0 0 ${width} ${height}" xmlns="http://www.w3.org/2000/svg">`];

  for (const tv of ticks) {
    const y = yScale(tv);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${gridColor}" stroke-width="1"/>`);
    parts.push(`<text x="${pad.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" font-size="10.5" fill="${textDim}">${fmtNum(tv, 1)}%</text>`);
  }

  // 2.0% Fed Target dashed line
  const yTarget = yScale(2.0);
  parts.push(`<line x1="${pad.left}" y1="${yTarget.toFixed(1)}" x2="${pad.left + plotW}" y2="${yTarget.toFixed(1)}" stroke="${cEmerald}" stroke-width="1.3" stroke-dasharray="5,4"/>`);
  parts.push(`<text x="${pad.left + plotW - 4}" y="${(yTarget - 5).toFixed(1)}" text-anchor="end" font-size="10" font-weight="600" fill="${cEmerald}">2.0% Target</text>`);

  // 5Y5Y Forward BEI dashed line
  if (exp.t5yifr !== null && exp.t5yifr !== undefined) {
    const y55 = yScale(exp.t5yifr);
    parts.push(`<line x1="${pad.left}" y1="${y55.toFixed(1)}" x2="${pad.left + plotW}" y2="${y55.toFixed(1)}" stroke="${cBlue}" stroke-width="1.4" stroke-dasharray="4,3" opacity="0.9"/>`);
    parts.push(`<text x="${pad.left + 6}" y="${(y55 - 5).toFixed(1)}" text-anchor="start" font-size="10" font-weight="600" fill="${cBlue}">5Y5Y Fwd: ${fmtNum(exp.t5yifr, 2)}%</text>`);
  }

  // Vertical horizon guides & X labels
  curve.forEach((pt, idx) => {
    const x = xPos(idx);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${pad.top}" x2="${x.toFixed(1)}" y2="${pad.top + plotH}" stroke="${gridColor}" stroke-width="1" stroke-dasharray="2,3"/>`);
    parts.push(`<text x="${x.toFixed(1)}" y="${height - 10}" text-anchor="middle" font-size="11.5" font-weight="700" fill="${textColor}">${pt.horizon}</text>`);
  });

  // Cleveland Fed Model curve (1Y -> 2Y -> 5Y -> 10Y)
  const modelPts = curve.map((pt, idx) => pt.model != null ? [xPos(idx), yScale(pt.model), pt] : null).filter(Boolean);
  if (modelPts.length >= 2) {
    const dPath = modelPts.map((p, i) => `${i === 0 ? "M" : "L"}${p[0].toFixed(1)},${p[1].toFixed(1)}`).join("");
    parts.push(`<path d="${dPath}" fill="none" stroke="${cViolet}" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round"/>`);
  }
  modelPts.forEach(([x, y, pt]) => {
    parts.push(`<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="5" fill="${cViolet}" stroke="${cssVar("--bg-card")}" stroke-width="1.8"/>`);
    parts.push(`<text x="${x.toFixed(1)}" y="${(y - 10).toFixed(1)}" text-anchor="middle" font-size="10.5" font-weight="700" fill="${cViolet}">${fmtNum(pt.model, 2)}%</text>`);
  });

  // TIPS Market Breakeven curve (5Y -> 10Y)
  const mktPts = curve.map((pt, idx) => pt.market != null ? [xPos(idx), yScale(pt.market), pt] : null).filter(Boolean);
  if (mktPts.length >= 2) {
    const dPath = mktPts.map((p, i) => `${i === 0 ? "M" : "L"}${p[0].toFixed(1)},${p[1].toFixed(1)}`).join("");
    parts.push(`<path d="${dPath}" fill="none" stroke="${cCyan}" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round"/>`);
  }
  mktPts.forEach(([x, y, pt]) => {
    parts.push(`<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="5" fill="${cCyan}" stroke="${cssVar("--bg-card")}" stroke-width="1.8"/>`);
    parts.push(`<text x="${x.toFixed(1)}" y="${(y + 17).toFixed(1)}" text-anchor="middle" font-size="10.5" font-weight="700" fill="${cCyan}">${fmtNum(pt.market, 2)}%</text>`);
  });

  // UMich 1Y Consumer point
  curve.forEach((pt, idx) => {
    if (pt.consumer != null) {
      const x = xPos(idx), y = yScale(pt.consumer);
      parts.push(`<rect x="${(x - 4.5).toFixed(1)}" y="${(y - 4.5).toFixed(1)}" width="9" height="9" rx="2" fill="${cRose}" stroke="${cssVar("--bg-card")}" stroke-width="1.5"/>`);
      parts.push(`<text x="${(x + 10).toFixed(1)}" y="${(y + 4).toFixed(1)}" text-anchor="start" font-size="10" font-weight="700" fill="${cRose}">UMich ${fmtNum(pt.consumer, 1)}%</text>`);
    }
  });

  // Interactive hover zones per horizon column
  const slotW = plotW / curve.length;
  curve.forEach((pt, idx) => {
    const rx = pad.left + idx * slotW;
    parts.push(`<rect class="curve-zone" data-idx="${idx}" x="${rx.toFixed(1)}" y="${pad.top}" width="${slotW.toFixed(1)}" height="${plotH}" fill="transparent" style="cursor:pointer"/>`);
  });

  parts.push(`</svg>`);
  el.innerHTML = parts.join("");

  el.querySelectorAll(".curve-zone").forEach(zone => {
    zone.addEventListener("mousemove", evt => {
      const pt = curve[Number(zone.dataset.idx)];
      const rows = [];
      if (pt.model != null) rows.push({ label: `Cleve Fed Model (${pt.horizon})`, color: cViolet, text: `${fmtNum(pt.model, 2)}%` });
      if (pt.market != null) rows.push({ label: `TIPS Breakeven (${pt.horizon})`, color: cCyan, text: `${fmtNum(pt.market, 2)}%` });
      if (pt.consumer != null) rows.push({ label: `UMich 1Y Consumer`, color: cRose, text: `${fmtNum(pt.consumer, 1)}%` });
      if (exp.t5yifr != null) rows.push({ label: "5Y5Y Forward BEI", color: cBlue, text: `${fmtNum(exp.t5yifr, 2)}%` });
      rows.push({ label: "Fed Target", color: cEmerald, text: "2.00%" });
      showTooltip(evt, `US Inflation Expectations — ${pt.horizon} Horizon`, rows);
    });
    zone.addEventListener("mouseleave", hideTooltip);
  });
}

function renderCalendarSection() {
  const cal = DATA.calendar || { this_week: [], upcoming_major: [] };
  const exp = (DATA.summary && DATA.summary.expectations) || {};
  const thisWeek = cal.this_week || [];
  const major = cal.upcoming_major || [];

  // 1. Calendar & Expectations KPI strip
  const nextUs = major.find(r => r.economy_code === "US") || null;
  const nextFf = thisWeek.find(r => r.status === "upcoming") || null;
  const nextAny = nextFf || major[0] || null;
  const bei55 = exp.t5yifr;
  const beiAnchorPill = bei55 == null
    ? `<span class="pill pill-neutral">N/A</span>`
    : bei55 <= 2.25
      ? `<span class="pill pill-ok">Anchored near 2%</span>`
      : bei55 <= 2.55
        ? `<span class="pill pill-warn">Mildly Elevated</span>`
        : `<span class="pill pill-alert">Above Target</span>`;

  const calCards = [
    {
      label: "Next Major US Release",
      date: nextUs ? `In ${nextUs.days_away}d · ${nextUs.ref_period}` : "Scheduled",
      value: nextUs ? nextUs.release.replace(" Price Index (Fed Target)", "").replace("US ", "") : "—",
      sub: nextUs
        ? `<span>${escHtml(nextUs.date_hkt)}</span>`
        : `<span>Awaiting schedule</span>`,
      pill: nextUs
        ? `<span class="pill pill-cool">${escHtml(nextUs.expectation_source)}</span>`
        : "",
    },
    {
      label: "Next G6 Consensus Print",
      date: nextFf ? nextFf.date_hkt : (nextAny ? nextAny.date_hkt : "—"),
      value: nextFf
        ? `${nextFf.economy_code}: ${nextFf.forecast}`
        : (nextAny ? `${nextAny.economy_code} (In ${nextAny.days_away}d)` : "—"),
      sub: nextFf
        ? `<span><b>${escHtml(nextFf.title)}</b> · Prior: ${escHtml(nextFf.previous)}</span>`
        : (nextAny ? `<span>${escHtml(nextAny.release)}</span>` : `<span>No prints left this week</span>`),
      pill: nextFf ? pillHtml(nextFf.implied_bias) : `<span class="pill pill-neutral">Next Cycle</span>`,
    },
    {
      label: "US TIPS Market Breakevens",
      date: exp.t5yifr_date || "Daily",
      value: `${fmtNum(exp.t5yifr, 2)}% <span style="font-size:0.85rem;font-weight:500;color:var(--text-muted)">5Y5Y</span>`,
      sub: `<span>5Y BEI: <b>${fmtNum(exp.t5yie, 2)}%</b></span><span>10Y BEI: <b>${fmtNum(exp.t10yie, 2)}%</b></span>`,
      pill: beiAnchorPill,
    },
    {
      label: "Fed Model & Consumer Expect.",
      date: exp.expinf_date ? fmtDateShort(exp.expinf_date) : "Monthly",
      value: `${fmtNum(exp.expinf_1y, 2)}% <span style="font-size:0.85rem;font-weight:500;color:var(--text-muted)">1Y Model</span>`,
      sub: `<span>2Y: <b>${fmtNum(exp.expinf_2y, 2)}%</b> · 5Y: <b>${fmtNum(exp.expinf_5y, 2)}%</b> · 10Y: <b>${fmtNum(exp.expinf_10y, 2)}%</b></span>`,
      pill: `<span class="pill pill-warn">UMich 1Y: ${fmtNum(exp.mich, 1)}%</span>`,
    },
  ];

  const kpiEl = document.getElementById("calKpiGrid");
  if (kpiEl) {
    kpiEl.innerHTML = calCards.map(c => `
      <div class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">${c.label}</span>
          <span class="kpi-date">${c.date}</span>
        </div>
        <div class="kpi-value">${c.value}</div>
        <div class="kpi-sub">${c.sub} ${c.pill}</div>
      </div>
    `).join("");
  }

  // 2. This Week's Live G6 Inflation Calendar Table
  const filteredFf = thisWeek.filter(ev => {
    if (state.calEco !== "ALL" && ev.economy_code !== state.calEco) return false;
    if (state.calUpcomingOnly && ev.status !== "upcoming") return false;
    return true;
  });

  const ffBody = filteredFf.length
    ? filteredFf.map(ev => {
        const impPill = ev.impact === "High"
          ? `<span class="pill pill-alert">High</span>`
          : ev.impact === "Medium"
            ? `<span class="pill pill-warn">Medium</span>`
            : `<span class="pill pill-neutral">Low</span>`;
        let stPill = `<span class="pill pill-neutral">Released</span>`;
        if (ev.status === "upcoming") {
          const hrs = ev.hours_away;
          const lbl = hrs != null && hrs > 0 && hrs <= 48 ? `In ${Math.max(1, Math.round(hrs))}h` : "Upcoming";
          stPill = `<span class="pill pill-cool">${lbl}</span>`;
        }
        return `
          <tr class="${ev.status === "released" ? "row-dimmed" : ""}">
            <td style="white-space:nowrap;font-weight:500;">${escHtml(ev.date_hkt)}</td>
            <td class="center"><span class="eco-tag">${escHtml(ev.economy_code)}</span></td>
            <td style="text-align:left;"><span class="sc-name">${escHtml(ev.title)}</span><span class="sc-cat">${escHtml(ev.economy_name)} (${escHtml(ev.currency)})</span></td>
            <td class="center">${impPill}</td>
            <td style="font-weight:700;color:var(--accent);">${escHtml(ev.forecast)}</td>
            <td>${escHtml(ev.previous)}</td>
            <td class="center">${pillHtml(ev.implied_bias)}</td>
            <td class="center">${stPill}</td>
          </tr>
        `;
      }).join("")
    : `<tr><td colspan="8" class="cal-empty">No inflation events match the selected filter for this week. Try selecting "All G6" or disabling "Upcoming Only".</td></tr>`;

  const ffTable = document.getElementById("ffCalendarTable");
  if (ffTable) {
    ffTable.innerHTML = `
      <thead>
        <tr>
          <th>Release Time (HKT)</th>
          <th class="center">Econ</th>
          <th style="text-align:left;">Inflation Indicator</th>
          <th class="center">Impact</th>
          <th>Market Consensus</th>
          <th>Prior</th>
          <th class="center">Consensus vs. Prior</th>
          <th class="center">Status</th>
        </tr>
      </thead>
      <tbody>${ffBody}</tbody>
    `;
  }

  // 3. 60-Day Upcoming Major G6 Schedule Table
  const filteredMajor = major.filter(ev => state.calEco === "ALL" || ev.economy_code === state.calEco);
  const majorBody = filteredMajor.length
    ? filteredMajor.map(ev => {
        const srcPill = ev.expectation_source === "Live Market Consensus"
          ? "pill-ok"
          : ev.expectation_source === "Cleveland Fed Nowcast"
            ? "pill-cool"
            : "pill-neutral";
        const cdText = ev.days_away <= 0 ? "Today" : (ev.days_away === 1 ? "Tomorrow" : `In ${ev.days_away}d`);
        return `
          <tr>
            <td style="white-space:nowrap;"><span class="pill ${ev.days_away <= 7 ? "pill-warn" : "pill-cool"}">${cdText}</span></td>
            <td style="text-align:left;white-space:nowrap;">${escHtml(ev.date_hkt)}<span class="sc-cat">${escHtml(ev.schedule_source)}</span></td>
            <td class="center"><span class="eco-tag">${escHtml(ev.economy_code)}</span></td>
            <td style="text-align:left;"><span class="sc-name">${escHtml(ev.release)}</span><span class="sc-cat">${escHtml(ev.economy_name)}</span></td>
            <td class="center">${escHtml(ev.ref_period)}</td>
            <td style="text-align:left;">
              <div style="font-weight:600;color:var(--text);">${escHtml(ev.expectation)}</div>
              <span class="pill ${srcPill}" style="margin-top:3px;">${escHtml(ev.expectation_source)}</span>
            </td>
            <td style="white-space:nowrap;"><b>${escHtml(ev.latest_actual)}</b></td>
          </tr>
        `;
      }).join("")
    : `<tr><td colspan="7" class="cal-empty">No upcoming major releases scheduled for ${escHtml(state.calEco)} in the next 60 days.</td></tr>`;

  const majorTable = document.getElementById("majorScheduleTable");
  if (majorTable) {
    majorTable.innerHTML = `
      <thead>
        <tr>
          <th>Countdown</th>
          <th style="text-align:left;">Scheduled Release (HKT)</th>
          <th class="center">Econ</th>
          <th style="text-align:left;">Major Release</th>
          <th class="center">Ref Period</th>
          <th style="text-align:left;">Market Consensus / Model Expectation</th>
          <th>Latest Actual</th>
        </tr>
      </thead>
      <tbody>${majorBody}</tbody>
    `;
  }
}

function renderFooter() {
  const m = DATA.meta;
  const srcList = Object.entries(m.sources).map(([k, v]) => `<b>${k}</b>: ${v.latest || "OK"}`).join(" · ");
  document.getElementById("verifyBar").innerHTML = `
    <div>
      <b>Official Data Verification:</b> ${srcList}<br>
      <span style="color:var(--text-dim)">Surprise methodology: US Headline/Core CPI &amp; PCE compare actual releases against final pre-release Cleveland Fed Inflation Nowcasts; US sub-components compare latest MoM against trailing 6M avg; G6 economies compare latest Headline &amp; Core YoY against prior 3-period averages.</span>
    </div>
    <div><span class="pill pill-ok">Zero-CDN · Self-Contained SVG</span></div>
  `;
  document.getElementById("seriesTags").innerHTML = Object.entries(m.fred_series).map(([id, info]) =>
    `<span class="series-tag" title="${info.name} (${info.first_date} to ${info.last_date}, ${info.count} obs)">${id}: ${info.last_date || "—"}</span>`
  ).join("");
}

function exportCsv() {
  const byDate = new Map();
  const merge = (rows, mapper) => {
    for (const r of filterRows(rows)) {
      if (!byDate.has(r.date)) byDate.set(r.date, { date: r.date });
      Object.assign(byDate.get(r.date), mapper(r));
    }
  };
  merge(DATA.series.us_headline_core, r => ({
    us_cpi_yoy: r.cpi_yoy, us_cpi_mom: r.cpi_mom, us_core_cpi_yoy: r.core_cpi_yoy, us_core_cpi_saar3: r.core_cpi_saar3,
    us_pce_yoy: r.pce_yoy, us_core_pce_yoy: r.core_pce_yoy, us_core_pce_saar3: r.core_pce_saar3,
    us_ppi_yoy: r.ppi_yoy, us_core_ppi_yoy: r.core_ppi_yoy,
  }));
  merge(DATA.series.us_components, r => ({
    us_core_goods_yoy: r.core_goods_yoy, us_core_services_yoy: r.core_services_yoy,
  }));
  merge(DATA.series.us_shelter, r => ({
    us_shelter_yoy: r.shelter_yoy, us_supercore_yoy: r.supercore_yoy,
  }));
  merge(DATA.series.us_underlying, r => ({
    us_dallas_trim_pce: r.dallas_trim_pce_12m, us_cleve_trim_cpi: r.cleve_trim_cpi_yoy,
    us_cleve_med_cpi: r.cleve_med_cpi_yoy, us_atlanta_sticky: r.atlanta_sticky_core,
  }));
  merge(DATA.series.g6_headline, r => ({
    ea_hicp_yoy: r.EA, uk_cpi_yoy: r.UK, jp_cpi_yoy: r.JP, ca_cpi_yoy: r.CA, au_cpi_yoy: r.AU,
  }));
  merge(DATA.series.g6_core, r => ({
    ea_core_yoy: r.EA, uk_core_yoy: r.UK, jp_core_yoy: r.JP, ca_trim_yoy: r.CA, au_trim_yoy: r.AU,
  }));

  const cols = [
    "date","us_cpi_yoy","us_cpi_mom","us_core_cpi_yoy","us_core_cpi_saar3",
    "us_pce_yoy","us_core_pce_yoy","us_core_pce_saar3","us_ppi_yoy","us_core_ppi_yoy",
    "us_core_goods_yoy","us_core_services_yoy","us_shelter_yoy","us_supercore_yoy",
    "us_dallas_trim_pce","us_cleve_trim_cpi","us_cleve_med_cpi","us_atlanta_sticky",
    "ea_hicp_yoy","ea_core_yoy","uk_cpi_yoy","uk_core_yoy","jp_cpi_yoy","jp_core_yoy",
    "ca_cpi_yoy","ca_trim_yoy","au_cpi_yoy","au_trim_yoy"
  ];
  const sorted = Array.from(byDate.values()).sort((a, b) => a.date.localeCompare(b.date));
  const lines = [cols.join(",")];
  for (const row of sorted) {
    lines.push(cols.map(c => (row[c] === undefined || row[c] === null) ? "" : row[c]).join(","));
  }
  const blob = new Blob([lines.join("\n") + "\n"], { type: "text/csv;charset=utf-8;" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `us_global_inflation_${state.range.toLowerCase()}.csv`;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}

// Wire controls
document.getElementById("rangeGroup").addEventListener("click", evt => {
  const btn = evt.target.closest("button[data-range]");
  if (!btn) return;
  state.range = btn.dataset.range;
  document.querySelectorAll("#rangeGroup button").forEach(b => b.classList.toggle("active", b === btn));
  renderAllCharts();
});

document.getElementById("clampToggle").addEventListener("click", evt => {
  state.clampSpike = !state.clampSpike;
  const btn = evt.currentTarget;
  btn.classList.toggle("active", state.clampSpike);
  btn.textContent = `Clamp 2021–22 Peak: ${state.clampSpike ? "ON" : "OFF"}`;
  renderAllCharts();
});

document.getElementById("themeToggle").addEventListener("click", () => {
  state.theme = state.theme === "dark" ? "light" : "dark";
  applyTheme();
  renderAllCharts();
});

document.getElementById("csvExport").addEventListener("click", exportCsv);

document.getElementById("navTabs").addEventListener("click", evt => {
  const btn = evt.target.closest("button[data-view]");
  if (!btn) return;
  state.view = btn.dataset.view;
  document.querySelectorAll("#navTabs .nav-tab").forEach(b => b.classList.toggle("active", b === btn));
  document.querySelectorAll(".section-block").forEach(sec => {
    sec.classList.toggle("hidden", state.view !== "all" && sec.dataset.section !== state.view);
  });
  setTimeout(renderAllCharts, 20);
});

document.getElementById("calEcoFilter").addEventListener("click", evt => {
  const btn = evt.target.closest("button[data-eco]");
  if (!btn) return;
  state.calEco = btn.dataset.eco;
  document.querySelectorAll("#calEcoFilter button").forEach(b => b.classList.toggle("active", b === btn));
  renderCalendarSection();
});

document.getElementById("calUpcomingToggle").addEventListener("click", evt => {
  state.calUpcomingOnly = !state.calUpcomingOnly;
  evt.currentTarget.classList.toggle("active", state.calUpcomingOnly);
  renderCalendarSection();
});

function renderHighFreqSection() {
  const hf = DATA.high_freq || { summary: {}, scorecard: [] };
  const sum = hf.summary || {};
  const sc = hf.scorecard || [];

  // 1. High-Frequency KPI cards (4)
  const gas = sum.gas || {};
  const wti = sum.wti || {};
  const dsl = sum.diesel || {};
  const cop = sum.copper || {};
  const agr = sum.agri || {};
  const usd = sum.usd || {};
  const sh = sum.shelter || {};
  const pl = sum.pipeline || {};

  const kpiCards = [
    {
      label: "Retail Gas & Energy Pulse",
      date: gas.date ? fmtDateShort(gas.date) : "Weekly EIA",
      value: gas.latest_fmt || "—",
      sub: `<span>1M: <b>${escHtml(gas.chg_1m_fmt || "—")}</b> · YoY: <b>${escHtml(gas.yoy_fmt || "—")}</b></span><span>WTI: <b>${escHtml(wti.latest_fmt || "—")}</b> · Diesel: <b>${escHtml(dsl.latest_fmt || "—")}</b></span>`,
      pill: pillHtml(gas.signal),
    },
    {
      label: "Commodities & FX Inputs",
      date: cop.date ? fmtDateShort(cop.date) : "Daily",
      value: cop.latest_fmt ? `Cu ${cop.latest_fmt}` : "—",
      sub: `<span>Cu YoY: <b>${escHtml(cop.yoy_fmt || "—")}</b> · Agri DBA: <b>${escHtml(agr.yoy_fmt || "—")}</b></span><span>Broad USD: <b>${escHtml(usd.latest_fmt || "—")}</b> (${escHtml(usd.yoy_fmt || "—")})</span>`,
      pill: pillHtml(cop.signal || agr.signal),
    },
    {
      label: "Shelter Pipeline (ZORI vs CPI)",
      date: sh.zori_date ? fmtDateShort(sh.zori_date) : "Zillow ZORI",
      value: sh.zori_yoy != null ? `${fmtSigned(sh.zori_yoy, 2)}% ZORI` : "—",
      sub: `<span>CPI Shelter: <b>${fmtNum(sh.cpi_shelter_yoy, 2)}%</b> · Gap: <b>${fmtSigned(sh.gap_pp, 2)} pp</b></span><span>ZHVI YoY: <b>${fmtSigned(sh.zhvi_yoy, 2)}%</b></span>`,
      pill: pillHtml(sh.signal),
    },
    {
      label: "Regional Fed Prices Paid",
      date: pl.date ? fmtDateShort(pl.date) : "Mid-Month",
      value: pl.avg_paid != null ? `${fmtNum(pl.avg_paid, 1)} Avg` : "—",
      sub: `<span>NY: <b>${fmtNum(pl.ny_paid, 1)}</b> · Philly: <b>${fmtNum(pl.philly_paid, 1)}</b></span><span>Prices Rec: <b>${fmtNum(pl.avg_rec, 1)}</b> · vs 6M: <b>${fmtSigned(pl.delta_vs_6m, 1)}</b></span>`,
      pill: pillHtml(pl.signal),
    },
  ];
  const hfKpiEl = document.getElementById("hfKpiGrid");
  if (hfKpiEl) {
    hfKpiEl.innerHTML = kpiCards.map(c => `
      <div class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">${c.label}</span>
          <span class="kpi-date">${c.date}</span>
        </div>
        <div class="kpi-value">${c.value}</div>
        <div class="kpi-sub">${c.sub} ${c.pill}</div>
      </div>
    `).join("");
  }

  // 2. High-Frequency Monitor Scorecard Table
  const hfTable = document.getElementById("hfMonitorTable");
  if (hfTable) {
    const filtered = sc.filter(r => state.hfCat === "ALL" || r.category === state.hfCat);
    const catColors = {
      energy: "var(--rose)",
      inputs: "var(--amber)",
      shelter: "var(--cyan)",
      pipeline: "var(--violet)",
    };
    const bodyHtml = filtered.length
      ? filtered.map(r => {
          const c1Val = r.invert_color && r.chg_1m != null ? -r.chg_1m : r.chg_1m;
          const cyVal = r.invert_color && r.yoy != null ? -r.yoy : r.yoy;
          const c1Cls = r.category === "pipeline" ? valColorClass(c1Val, 2.0) : valColorClass(c1Val, 1.0);
          const cyCls = r.category === "pipeline" ? valColorClass(cyVal, 2.0) : valColorClass(cyVal, 2.0);
          const dotColor = catColors[r.category] || "var(--blue)";
          return `
            <tr>
              <td>
                <div class="m-name">${escHtml(r.name)}</div>
                <div class="m-sub">${escHtml(r.ticker)}</div>
              </td>
              <td class="center"><span class="eco-tag" style="border-color:${dotColor};color:${dotColor};white-space:nowrap">${escHtml(r.category_label)}</span></td>
              <td class="center" style="color:var(--text-dim)">${escHtml(r.freq)}</td>
              <td class="num" style="font-weight:700;white-space:nowrap">${escHtml(r.latest_fmt)}</td>
              <td class="num" style="color:var(--text-dim);white-space:nowrap">${fmtDateShort(r.date)}</td>
              <td class="num ${c1Cls}" style="white-space:nowrap">${escHtml(r.chg_1m_fmt)}</td>
              <td class="num" style="white-space:nowrap">${escHtml(r.chg_3m_fmt)}</td>
              <td class="num ${cyCls}" style="font-weight:600;white-space:nowrap">${escHtml(r.yoy_fmt)}</td>
              <td style="text-align:left;font-size:0.75rem;color:var(--text-muted)">${escHtml(r.cpi_link)}</td>
              <td class="center">${pillHtml(r.signal)}</td>
            </tr>
          `;
        }).join("")
      : `<tr><td colspan="10" class="cal-empty">No high-frequency indicators match this category filter.</td></tr>`;

    hfTable.innerHTML = `
      <thead>
        <tr>
          <th>Indicator</th>
          <th class="center">Category</th>
          <th class="center">Freq</th>
          <th class="num">Latest</th>
          <th class="num">As Of</th>
          <th class="num">1M Chg</th>
          <th class="num">3M / SAAR</th>
          <th class="num">YoY / vs 6M</th>
          <th style="text-align:left">CPI / PCE Transmission</th>
          <th class="center">Signal</th>
        </tr>
      </thead>
      <tbody>${bodyHtml}</tbody>
    `;
  }
}

document.getElementById("hfCatFilter").addEventListener("click", evt => {
  const btn = evt.target.closest("button[data-cat]");
  if (!btn) return;
  state.hfCat = btn.dataset.cat;
  document.querySelectorAll("#hfCatFilter button").forEach(b => b.classList.toggle("active", b === btn));
  renderHighFreqSection();
});

function wireToggle(id, stateKey, attr) {
  document.getElementById(id).addEventListener("click", evt => {
    const btn = evt.target.closest(`button[data-${attr}]`);
    if (!btn) return;
    state[stateKey] = btn.dataset[attr];
    document.querySelectorAll(`#${id} button`).forEach(b => b.classList.toggle("active", b === btn));
    renderAllCharts();
  });
}
wireToggle("cpiSurpToggle", "cpiSurpMode", "mode");
wireToggle("pceSurpToggle", "pceSurpMode", "mode");
wireToggle("momMetricToggle", "momMetric", "metric");
wireToggle("gsModeToggle", "gsMode", "mode");
wireToggle("shltModeToggle", "shltMode", "mode");

let resizeTimer;
window.addEventListener("resize", () => {
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(renderAllCharts, 120);
});

function renderPceBreadthSection() {
  const pb = DATA.pce_breadth;
  const kpiEl = document.getElementById("breadthKpiGrid");
  const distBody = document.getElementById("breadthDistBody");
  const distMeta = document.getElementById("breadthDistMeta");
  if (!pb || !pb.latest) {
    if (kpiEl) kpiEl.innerHTML = "";
    if (distBody) distBody.innerHTML = `<div class="cal-empty">BEA Table 2.4.4U breadth data unavailable for this build.</div>`;
    return;
  }
  const lat = pb.latest;
  const preNorm = lat.pre_covid_avg_gt3 != null ? lat.pre_covid_avg_gt3 : 32.5;

  const cards = [
    {
      label: "PCE Components >3% (12M YoY)",
      date: fmtDateShort(lat.date),
      value: `${fmtNum(lat.pct_gt3, 1)}%`,
      sub: `<span><b>${lat.cnt_gt3} / ${lat.total}</b> items · MoM: <b>${fmtSigned(lat.mom_chg_pp, 1)} pp</b></span><span>vs 2000–19 norm (${fmtNum(preNorm, 1)}%): <b>${fmtSigned(lat.gap_vs_norm_pp, 1)} pp</b></span>`,
      pill: pillHtml(lat.signal),
    },
    {
      label: "PCE Components >3% (6M Ann.)",
      date: fmtDateShort(lat.date),
      value: `${fmtNum(lat.pct_6m_gt3, 1)}%`,
      sub: `<span><b>${lat.cnt_6m_gt3 != null ? lat.cnt_6m_gt3 : "—"} / ${lat.total}</b> items · 2000–19 avg: <b>${fmtNum(lat.pre_covid_avg_6m_gt3, 1)}%</b></span><span>2022 Peak (12M): <b>${fmtNum(lat.peak_2022_gt3, 1)}%</b></span>`,
      pill: lat.pct_6m_gt3 != null && lat.pct_gt3 != null
        ? (lat.pct_6m_gt3 < lat.pct_gt3 - 2 ? `<span class="pill pill-cool">6M Cooler than 12M</span>` : `<span class="pill pill-warn">6M Still Sticky</span>`)
        : "",
    },
    {
      label: "Tail Heat (>4% YoY) & >2%",
      date: fmtDateShort(lat.date),
      value: `${fmtNum(lat.pct_gt4, 1)}% >4%`,
      sub: `<span><b>${lat.cnt_gt4}</b> items &gt;4% · <b>${fmtNum(lat.pct_gt2, 1)}%</b> &gt;2%</span><span>Deflation (&lt;0%): <b>${fmtNum(lat.pct_lt0, 1)}%</b> (${lat.cnt_lt0})</span>`,
      pill: lat.pct_gt4 != null && lat.pct_gt4 >= 30 ? `<span class="pill pill-alert">Elevated Tail</span>` : `<span class="pill pill-neutral">Contained Tail</span>`,
    },
    {
      label: "Goods vs. Services (>3% YoY)",
      date: fmtDateShort(lat.date),
      value: `${fmtNum(lat.services_pct_gt3, 1)}% Svcs`,
      sub: `<span>Goods &gt;3% YoY: <b>${fmtNum(lat.goods_pct_gt3, 1)}%</b></span><span>Services lead inflation breadth</span>`,
      pill: lat.goods_pct_gt3 != null && lat.goods_pct_gt3 >= 40 ? `<span class="pill pill-warn">Goods Widening</span>` : `<span class="pill pill-ok">Goods Contained</span>`,
    },
  ];

  if (kpiEl) {
    kpiEl.innerHTML = cards.map(c => `
      <div class="kpi-card">
        <div class="kpi-top">
          <span class="kpi-label">${c.label}</span>
          <span class="kpi-date">${c.date}</span>
        </div>
        <div class="kpi-value">${c.value}</div>
        <div class="kpi-sub">${c.sub} ${c.pill}</div>
      </div>
    `).join("");
  }

  if (distMeta) {
    distMeta.textContent = `${fmtDateShort(lat.date)} · ${lat.total} disaggregated BEA PCE leaf items (Goods, Services & NPISHs)`;
  }

  if (distBody) {
    const segColors = {
      lt0: "#0284c7",
      b0_2: "#10b981",
      b2_3: "#64748b",
      b3_4: "#f59e0b",
      gt4: "#e11d48",
    };
    const buckets = pb.buckets || [];
    const barSegs = buckets.map(b => {
      const col = segColors[b.key] || "#64748b";
      const lbl = b.pct >= 11 ? `${fmtNum(b.pct, 0)}%` : "";
      return `<div class="breadth-seg" style="width:${b.pct}%;background:${col}" title="${escHtml(b.label)}: ${b.count} items (${fmtNum(b.pct, 1)}%)">${lbl}</div>`;
    }).join("");
    const legHtml = buckets.map(b => `
      <span class="breadth-legend-item">
        <span class="breadth-dot" style="background:${segColors[b.key] || '#64748b'}"></span>
        <span>${escHtml(b.label)}: <b>${b.count}</b> (${fmtNum(b.pct, 1)}%)</span>
      </span>
    `).join("");

    const topHot = pb.top_hottest || [];
    const hotRows = topHot.map(item => {
      const gColor = item.group === "Services" ? "var(--rose)" : item.group === "Goods" ? "var(--amber)" : "var(--violet)";
      return `
        <tr>
          <td style="font-weight:600;color:var(--text)">${escHtml(item.name)}</td>
          <td style="text-align:center"><span class="eco-tag" style="border-color:${gColor};color:${gColor};font-size:0.65rem;padding:1px 5px">${escHtml(item.group)}</span></td>
          <td class="num val-hot" style="font-weight:700">${fmtSigned(item.yoy, 1)}%</td>
          <td class="num ${valColorClass(item.ann6, 3.0)}">${item.ann6 != null ? fmtSigned(item.ann6, 1) + "%" : "—"}</td>
        </tr>
      `;
    }).join("");

    distBody.innerHTML = `
      <div class="breadth-bar">${barSegs}</div>
      <div class="breadth-legend">${legHtml}</div>
      <div style="font-size:0.7rem;font-weight:700;text-transform:uppercase;letter-spacing:0.05em;color:var(--text-dim);margin-bottom:5px;">Hottest Detailed PCE Categories (12M YoY %)</div>
      <table class="breadth-mini">
        <thead>
          <tr>
            <th>BEA PCE Component</th>
            <th style="text-align:center">Group</th>
            <th>12M YoY</th>
            <th>6M Ann.</th>
          </tr>
        </thead>
        <tbody>${hotRows}</tbody>
      </table>
    `;
  }
}

function renderEverything() {
  renderHeaderAndKpis();
  renderScorecards();
  renderPceBreadthSection();
  renderCalendarSection();
  renderHighFreqSection();
  renderAllCharts();
  renderFooter();
  const stampEl = document.getElementById("currentDataStamp");
  if (stampEl && DATA.meta) stampEl.textContent = DATA.meta.generated_at_hkt || DATA.meta.generated_at_utc;
}

// --- On-Demand Refresh Controller ---
const PAT_KEY = "global-inflation-gh-pat";
const refreshState = { localApi: false, busy: false, pollTimer: null };

function repoInfo() {
  return {
    owner: (DATA.meta && DATA.meta.repo_owner) || "msmwong",
    repo: (DATA.meta && DATA.meta.repo_name) || "us-global-inflation-dashboard",
    workflow: (DATA.meta && DATA.meta.workflow_file) || "weekly-update.yml",
  };
}

function showToast(msg, isError = false) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.toggle("error", isError);
  el.classList.add("show");
  clearTimeout(el._t);
  el._t = setTimeout(() => el.classList.remove("show"), 5000);
}

function setStatusLog(htmlMsg) {
  const log = document.getElementById("refreshStatusLog");
  log.innerHTML = htmlMsg;
  log.classList.add("visible");
}

function setBusy(isBusy) {
  refreshState.busy = isBusy;
  document.getElementById("refreshBtnIcon").classList.toggle("spin", isBusy);
  document.getElementById("triggerGhBtn").disabled = isBusy;
  document.getElementById("pullLatestBtn").disabled = isBusy;
  const localBtn = document.getElementById("localRefreshBtn");
  if (localBtn) localBtn.disabled = isBusy;
}

function updatePatUi() {
  const saved = localStorage.getItem(PAT_KEY) || "";
  const input = document.getElementById("ghPatInput");
  const summary = document.getElementById("patSummary");
  input.value = saved;
  summary.textContent = saved
    ? "GitHub Access Token configured (stored in this browser) — click to edit"
    : "Configure GitHub Access Token (one-time browser setup)";
}

async function detectLocalServer() {
  if (window.location.protocol !== "http:" && window.location.protocol !== "https:") return;
  try {
    const ctrl = new AbortController();
    const tid = setTimeout(() => ctrl.abort(), 1400);
    const resp = await fetch("/api/status", { cache: "no-store", signal: ctrl.signal });
    clearTimeout(tid);
    if (resp.ok) {
      const info = await resp.json();
      if (info && info.local_refresh_server) {
        refreshState.localApi = true;
        document.getElementById("localServerBox").style.display = "flex";
      }
    }
  } catch (_) {}
}

async function fetchLatestRunStatus() {
  const { owner, repo, workflow } = repoInfo();
  const badge = document.getElementById("ghRunBadge");
  const pat = localStorage.getItem(PAT_KEY) || "";
  const headers = { Accept: "application/vnd.github+json" };
  if (pat) headers.Authorization = `Bearer ${pat}`;
  try {
    const resp = await fetch(
      `https://api.github.com/repos/${owner}/${repo}/actions/workflows/${workflow}/runs?per_page=1`,
      { headers, cache: "no-store" }
    );
    if (!resp.ok) { badge.textContent = "Status unavailable"; return null; }
    const j = await resp.json();
    const run = (j.workflow_runs || [])[0];
    if (!run) { badge.textContent = "No runs yet"; return null; }
    if (run.status === "completed") {
      badge.className = `pill ${run.conclusion === "success" ? "pill-ok" : "pill-warn"}`;
      badge.textContent = `Last: ${run.conclusion} (${run.updated_at.slice(0, 10)})`;
    } else {
      badge.className = "pill pill-cool";
      badge.textContent = `Running: ${run.status}`;
    }
    return run;
  } catch (_) {
    badge.textContent = "Offline";
    return null;
  }
}

async function pullLatestPublishedData(preferGitHubSha = true) {
  const { owner, repo } = repoInfo();
  const pat = localStorage.getItem(PAT_KEY) || "";
  const prevStamp = DATA.meta && DATA.meta.generated_at_utc;
  const candidates = [];

  if (preferGitHubSha) {
    try {
      const headers = { Accept: "application/vnd.github+json" };
      if (pat) headers.Authorization = `Bearer ${pat}`;
      const cResp = await fetch(
        `https://api.github.com/repos/${owner}/${repo}/commits/main`,
        { headers, cache: "no-store" }
      );
      if (cResp.ok) {
        const cj = await cResp.json();
        if (cj && cj.sha) {
          candidates.push(`https://raw.githubusercontent.com/${owner}/${repo}/${cj.sha}/data/inflation_data.json`);
        }
      }
    } catch (_) {}
  }
  candidates.push(`https://raw.githubusercontent.com/${owner}/${repo}/main/data/inflation_data.json?t=${Date.now()}`);
  if (window.location.protocol.startsWith("http")) {
    candidates.push(`./data/inflation_data.json?t=${Date.now()}`);
  }

  let fresh = null;
  for (const url of candidates) {
    try {
      const resp = await fetch(url, { cache: "no-store" });
      if (resp.ok) {
        const parsed = await resp.json();
        if (parsed && parsed.meta && parsed.series && parsed.g6) {
          fresh = parsed;
          break;
        }
      }
    } catch (_) {}
  }
  if (!fresh) throw new Error("Could not fetch latest inflation_data.json from GitHub or local host.");

  DATA = fresh;
  renderEverything();
  const newStamp = DATA.meta.generated_at_hkt || DATA.meta.generated_at_utc;
  const changed = fresh.meta.generated_at_utc !== prevStamp;
  const latestCpi = fmtDateShort(DATA.summary.us_cpi && DATA.summary.us_cpi.date);
  showToast(
    changed
      ? `Dashboard updated (${newStamp}) · Latest US CPI: ${latestCpi}`
      : `Already on latest published data (${newStamp}) · US CPI: ${latestCpi}`
  );
  return changed;
}

async function triggerGithubRefresh() {
  const pat = (localStorage.getItem(PAT_KEY) || "").trim();
  if (!pat) {
    document.getElementById("patDetails").open = true;
    setStatusLog("Please save a fine-grained GitHub token first (Actions: Read &amp; write on this repo), or click <b>Open GitHub Actions</b> to trigger manually.");
    return;
  }
  const { owner, repo, workflow } = repoInfo();
  const reason = (document.getElementById("refreshReason").value || "").trim() || "on-demand dashboard refresh";
  const sendEmail = document.getElementById("refreshSendEmail").checked ? "true" : "false";

  setBusy(true);
  const triggeredAt = Date.now();
  setStatusLog("Dispatching GitHub Actions workflow <code>" + workflow + "</code>...");

  try {
    const resp = await fetch(
      `https://api.github.com/repos/${owner}/${repo}/actions/workflows/${workflow}/dispatches`,
      {
        method: "POST",
        headers: {
          Accept: "application/vnd.github+json",
          Authorization: `Bearer ${pat}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          ref: "main",
          inputs: { send_email: sendEmail, reason },
        }),
      }
    );
    if (!resp.ok) {
      const txt = await resp.text();
      throw new Error(`GitHub API HTTP ${resp.status}: ${txt.slice(0, 180)}`);
    }
    setStatusLog("Workflow dispatched! Waiting for GitHub Actions runner to start...");

    // Poll until the newly triggered run completes (up to 4 minutes)
    const deadline = Date.now() + 240000;
    let runUrl = `https://github.com/${owner}/${repo}/actions/workflows/${workflow}`;
    let matchedRun = null;

    while (Date.now() < deadline) {
      await new Promise(r => setTimeout(r, 4000));
      const run = await fetchLatestRunStatus();
      const elapsed = Math.round((Date.now() - triggeredAt) / 1000);
      if (run) {
        const createdMs = Date.parse(run.created_at);
        if (createdMs >= triggeredAt - 15000) {
          matchedRun = run;
          runUrl = run.html_url;
        }
      }
      if (matchedRun) {
        if (matchedRun.status === "completed") {
          if (matchedRun.conclusion === "success") {
            setStatusLog(`Workflow succeeded in ${elapsed}s (<a href="${runUrl}" target="_blank" rel="noopener">view run</a>). Hot-reloading fresh dataset...`);
            await pullLatestPublishedData(true);
            setStatusLog(`Done! Dashboard hot-reloaded with live data (${DATA.meta.generated_at_hkt}). <a href="${runUrl}" target="_blank" rel="noopener">View run &#8599;</a>`);
          } else {
            setStatusLog(`Workflow finished with status: <b>${matchedRun.conclusion}</b>. <a href="${runUrl}" target="_blank" rel="noopener">Inspect logs &#8599;</a>`);
            showToast(`GitHub Actions ended with ${matchedRun.conclusion}`, true);
          }
          setBusy(false);
          return;
        }
        setStatusLog(`GitHub Actions: <b>${matchedRun.status}</b> (${elapsed}s elapsed) · <a href="${runUrl}" target="_blank" rel="noopener">watch live &#8599;</a>`);
      } else {
        setStatusLog(`Queued on GitHub Actions (${elapsed}s elapsed) · <a href="${runUrl}" target="_blank" rel="noopener">open runs &#8599;</a>`);
      }
    }
    setStatusLog(`Still running after 4m — <a href="${runUrl}" target="_blank" rel="noopener">check GitHub Actions &#8599;</a> and click Pull Latest Published Data when done.`);
  } catch (err) {
    setStatusLog(`Error: ${err.message}`);
    showToast("Refresh failed — see modal log", true);
  } finally {
    setBusy(false);
  }
}

async function runLocalRefresh() {
  setBusy(true);
  setStatusLog("Running local <code>update_dashboard.py</code> pipeline across all 7 official feeds (~20–35s)...");
  try {
    const resp = await fetch("/api/refresh", { method: "POST", cache: "no-store" });
    const payload = await resp.json();
    if (!resp.ok || !payload.ok) {
      throw new Error(payload.error || `HTTP ${resp.status}`);
    }
    DATA = payload.dataset;
    renderEverything();
    setStatusLog(`Local refresh complete (${DATA.meta.generated_at_hkt})! All charts &amp; scorecards updated.`);
    showToast(`Refreshed locally! Latest US CPI: ${fmtDateShort(DATA.summary.us_cpi && DATA.summary.us_cpi.date)}`);
  } catch (err) {
    setStatusLog(`Local refresh error: ${err.message}`);
    showToast("Local refresh failed", true);
  } finally {
    setBusy(false);
  }
}

function openRefreshModal() {
  const { owner, repo, workflow } = repoInfo();
  document.getElementById("openGhActionsLink").href =
    `https://github.com/${owner}/${repo}/actions/workflows/${workflow}`;
  document.getElementById("currentDataStamp").textContent =
    (DATA.meta && (DATA.meta.generated_at_hkt || DATA.meta.generated_at_utc)) || "—";
  updatePatUi();
  document.getElementById("refreshModal").classList.add("open");
  detectLocalServer();
  fetchLatestRunStatus();
}

function closeRefreshModal() {
  document.getElementById("refreshModal").classList.remove("open");
}

document.getElementById("refreshOpenBtn").addEventListener("click", openRefreshModal);
document.getElementById("refreshCloseBtn").addEventListener("click", closeRefreshModal);
document.getElementById("refreshModal").addEventListener("click", evt => {
  if (evt.target.id === "refreshModal") closeRefreshModal();
});
document.addEventListener("keydown", evt => {
  if (evt.key === "Escape") closeRefreshModal();
});
document.getElementById("savePatBtn").addEventListener("click", () => {
  const val = document.getElementById("ghPatInput").value.trim();
  if (!val) { showToast("Enter a token first", true); return; }
  localStorage.setItem(PAT_KEY, val);
  updatePatUi();
  document.getElementById("patDetails").open = false;
  showToast("GitHub token saved in this browser");
  fetchLatestRunStatus();
});
document.getElementById("clearPatBtn").addEventListener("click", () => {
  localStorage.removeItem(PAT_KEY);
  updatePatUi();
  showToast("GitHub token cleared");
});
document.getElementById("triggerGhBtn").addEventListener("click", triggerGithubRefresh);
document.getElementById("localRefreshBtn").addEventListener("click", runLocalRefresh);
document.getElementById("pullLatestBtn").addEventListener("click", async () => {
  setBusy(true);
  setStatusLog("Fetching latest committed <code>inflation_data.json</code> from GitHub...");
  try {
    const changed = await pullLatestPublishedData(true);
    setStatusLog(changed
      ? `Updated to newest published data (${DATA.meta.generated_at_hkt}).`
      : `Checked GitHub — already viewing the latest data (${DATA.meta.generated_at_hkt}).`);
  } catch (err) {
    setStatusLog(`Pull failed: ${err.message}`);
    showToast("Could not pull latest data", true);
  } finally {
    setBusy(false);
  }
});

applyTheme();
renderEverything();
</script>
</body>
</html>
"""


def render_html(dataset: Dict[str, Any]) -> str:
    payload = json.dumps(dataset, separators=(",", ":"), ensure_ascii=False)
    payload = payload.replace("</", "<\\/")
    return HTML_TEMPLATE.replace("__INFLATION_DATA_JSON__", payload)


def run_refresh(start_date: str, out_dir: Path, timeout: int = 35) -> Dict[str, Any]:
    """Fetch all 9 official inflation, high-frequency & calendar feeds, build dataset, and write JSON/HTML/email outputs."""
    data_dir = out_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    fred_raw: Dict[str, List[Tuple[str, float]]] = {}
    fred_transports: Dict[str, str] = {}
    source_status: Dict[str, Dict[str, Any]] = {}

    print(f"[1/9] Fetching {len(FRED_SERIES)} US FRED series from {start_date}...", flush=True)
    for sid in FRED_SERIES:
        url = FRED_CSV_URL.format(series_id=sid, start_date=start_date)
        csv_text, transport = fetch_text(url, timeout=timeout, label=f"FRED:{sid}")
        rows = parse_fred_csv(csv_text)
        if not rows:
            raise RuntimeError(f"FRED series {sid} returned zero valid observations.")
        fred_raw[sid] = rows
        fred_transports[sid] = transport
        print(f"  [OK] {sid:<24} {len(rows):>4} obs ({rows[0][0]} .. {rows[-1][0]}) via {transport}", flush=True)
        time.sleep(0.25)
    source_status["FRED (US)"] = {"latest": fred_raw["CPIAUCSL"][-1][0], "series_count": len(FRED_SERIES)}

    print("\n[2/9] Fetching Cleveland Fed Inflation Nowcasting (YoY & MoM)...", flush=True)
    nc_yoy_text, t_ny = fetch_text(CLEVELAND_NOWCAST_YEAR_URL, timeout=max(timeout, 45), label="ClevelandFed:YoY")
    nc_mom_text, t_nm = fetch_text(CLEVELAND_NOWCAST_MONTH_URL, timeout=max(timeout, 45), label="ClevelandFed:MoM")
    nowcast_yoy, nc_as_of = parse_cleveland_nowcast(nc_yoy_text)
    nowcast_mom, _ = parse_cleveland_nowcast(nc_mom_text)
    print(f"  [OK] Cleveland Fed Nowcasts: {len(nowcast_yoy)} months (as of {nc_as_of}) via {t_ny}/{t_nm}", flush=True)
    source_status["Cleveland Fed Nowcast"] = {"latest": nc_as_of[:10] if nc_as_of else "Live", "months": len(nowcast_yoy)}

    print("\n[3/9] Fetching Eurozone HICP from Eurostat (prc_hicp_minr)...", flush=True)
    ea_url = EUROSTAT_HICP_URL.format(start_ym=start_date[:7])
    ea_text, t_ea = fetch_text(ea_url, timeout=timeout, label="Eurostat:HICP")
    eurostat_data = parse_eurostat_hicp(ea_text)
    ea_hl_dates = sorted(eurostat_data.get("TOTAL", {}).get("RCH_A", {}).keys())
    print(f"  [OK] Eurozone HICP: {len(ea_hl_dates)} months ({ea_hl_dates[0]} .. {ea_hl_dates[-1]}) via {t_ea}", flush=True)
    source_status["Eurostat (EA)"] = {"latest": ea_hl_dates[-1] if ea_hl_dates else None}

    print("\n[4/9] Fetching UK CPI & Core CPI from ONS (mm23)...", flush=True)
    ons_data: Dict[str, Dict[str, float]] = {}
    for code in ("d7g7", "dko8", "d7oe"):
        txt, t_ons = fetch_text(ONS_CSV_URL.format(code=code), timeout=timeout, label=f"ONS:{code}")
        ons_data[code] = parse_ons_mm23_csv(txt, start_date=start_date)
        ds = sorted(ons_data[code].keys())
        print(f"  [OK] ONS {code}: {len(ds)} months ({ds[0]} .. {ds[-1]}) via {t_ons}", flush=True)
    uk_latest = max(ons_data["d7g7"].keys()) if ons_data["d7g7"] else None
    source_status["UK ONS"] = {"latest": uk_latest}

    print("\n[5/9] Fetching Japan 2025-Base CPI from SBJ / e-Stat...", flush=True)
    jp_yoy_bytes, t_jpy = fetch_bytes(ESTAT_JP_YOY_URL, timeout=timeout, label="e-Stat:JP_YoY")
    jp_mom_bytes, t_jpm = fetch_bytes(ESTAT_JP_SAMOM_URL, timeout=timeout, label="e-Stat:JP_SAMoM")
    jp_yoy_data = parse_estat_jp_csv(
        jp_yoy_bytes,
        {"headline": "0001", "core_ex_fresh": "0161", "core_core": "0178"},
        start_date=start_date,
    )
    jp_mom_data = parse_estat_jp_csv(
        jp_mom_bytes,
        {"headline_sa": "0901", "core_ex_fresh_sa": "0902", "core_core_sa": "0906"},
        start_date=start_date,
    )
    jp_ds = sorted(jp_yoy_data["headline"].keys())
    print(f"  [OK] Japan CPI: {len(jp_ds)} months ({jp_ds[0]} .. {jp_ds[-1]}) via {t_jpy}/{t_jpm}", flush=True)
    source_status["Japan SBJ/e-Stat"] = {"latest": jp_ds[-1] if jp_ds else None}

    print("\n[6/9] Fetching Canada CPI & Core measures from Bank of Canada Valet...", flush=True)
    boc_text, t_boc = fetch_text(BOC_VALET_URL.format(start_date=start_date), timeout=timeout, label="BoC:Valet")
    boc_data = parse_boc_valet(boc_text)
    ca_ds = sorted(boc_data["STATIC_TOTALCPICHANGE"].keys())
    print(f"  [OK] Canada CPI: {len(ca_ds)} months ({ca_ds[0]} .. {ca_ds[-1]}) via {t_boc}", flush=True)
    source_status["Bank of Canada"] = {"latest": ca_ds[-1] if ca_ds else None}

    print("\n[7/9] Fetching Australia CPI from RBA Table G1 + OECD Monthly...", flush=True)
    rba_text, t_rba = fetch_text(RBA_G1_URL, timeout=timeout, label="RBA:G1")
    rba_data = parse_rba_g1(rba_text, start_date=start_date)
    au_q_ds = sorted(rba_data["GCPIAGYP"].keys())
    print(f"  [OK] RBA Table G1 (Quarterly): {len(au_q_ds)} quarters ({au_q_ds[0]} .. {au_q_ds[-1]}) via {t_rba}", flush=True)

    oecd_aus_monthly: Dict[str, Dict[str, float]] = {"headline": {}, "core": {}}
    try:
        oecd_text, t_oecd = fetch_text(OECD_AUS_MONTHLY_URL, timeout=20, label="OECD:AUS_Monthly")
        oecd_aus_monthly = parse_oecd_aus_monthly(oecd_text)
        au_m_ds = sorted(oecd_aus_monthly["headline"].keys())
        if au_m_ds:
            print(f"  [OK] OECD/ABS Australia Monthly CPI: {len(au_m_ds)} months ({au_m_ds[0]} .. {au_m_ds[-1]}) via {t_oecd}", flush=True)
    except Exception as exc:
        print(f"  [WARN] Optional OECD Monthly Australia CPI fetch failed ({exc}); continuing with RBA Table G1.", flush=True)
    au_m_latest = max(oecd_aus_monthly["headline"].keys()) if oecd_aus_monthly["headline"] else None
    source_status["RBA / ABS (AU)"] = {"latest": au_m_latest or (au_q_ds[-1] if au_q_ds else None)}

    print("\n[8/9] Fetching Live Economic Calendar & Official Release Schedules...", flush=True)
    now_utc = dt.datetime.now(dt.timezone.utc)
    ff_events: List[Dict[str, Any]] = []
    try:
        ff_text, t_ff = fetch_text(FF_CALENDAR_URL, timeout=20, label="FairEconomy:Calendar")
        ff_events = parse_ff_inflation_calendar(ff_text, now_utc=now_utc)
        up_cnt = sum(1 for e in ff_events if e["status"] == "upcoming")
        print(f"  [OK] FairEconomy G6 Inflation Calendar: {len(ff_events)} events ({up_cnt} upcoming) via {t_ff}", flush=True)
        source_status["G6 Calendar (Consensus)"] = {"latest": f"{len(ff_events)} prints ({up_cnt} upcoming)"}
    except Exception as exc:
        print(f"  [WARN] Optional FairEconomy calendar fetch failed ({exc}); continuing with official schedules.", flush=True)
        source_status["G6 Calendar (Consensus)"] = {"latest": "Unavailable (fallback)"}

    bea_pce_dates: List[str] = []
    try:
        bea_text, t_bea = fetch_text(BEA_RELEASE_DATES_URL, timeout=20, label="BEA:ReleaseDates")
        bea_pce_dates = parse_bea_pce_dates(bea_text)
        print(f"  [OK] BEA Official PCE Release Dates: {len(bea_pce_dates)} scheduled dates via {t_bea}", flush=True)
        source_status["BEA PCE Schedule"] = {"latest": f"{len(bea_pce_dates)} dates"}
    except Exception as exc:
        print(f"  [WARN] Optional BEA release schedule fetch failed ({exc}); continuing without BEA dates.", flush=True)

    print("\n[9/9] Fetching High-Frequency & Leading Feeds (Zillow ZORI + Daily Commodities)...", flush=True)
    zori_rows: List[Tuple[str, float]] = []
    try:
        zori_text, t_zori = fetch_text(ZILLOW_ZORI_URL, timeout=25, label="Zillow:ZORI")
        zori_rows = parse_zillow_zori_csv(zori_text)
        if zori_rows:
            print(f"  [OK] Zillow ZORI (US Asking Rents): {len(zori_rows)} months ({zori_rows[0][0]} .. {zori_rows[-1][0]}) via {t_zori}", flush=True)
            source_status["Zillow ZORI (Rents)"] = {"latest": zori_rows[-1][0]}
    except Exception as exc:
        print(f"  [WARN] Optional Zillow ZORI fetch failed ({exc}); continuing without ZORI.", flush=True)

    yahoo_data: Dict[str, List[Tuple[str, float]]] = {}
    yf_latest_dates: List[str] = []
    for sym in ("RB=F", "HG=F", "DBA"):
        try:
            y_rows, t_yf = fetch_yahoo_series(sym, timeout=20)
            if y_rows:
                yahoo_data[sym] = y_rows
                yf_latest_dates.append(y_rows[-1][0])
                print(f"  [OK] Yahoo {sym:<8} {len(y_rows):>4} obs ({y_rows[0][0]} .. {y_rows[-1][0]}) via {t_yf}", flush=True)
        except Exception as exc:
            print(f"  [WARN] Optional Yahoo Finance {sym} fetch failed ({exc}); continuing.", flush=True)
        time.sleep(0.2)
    if yf_latest_dates:
        source_status["Commodities (Yahoo)"] = {"latest": max(yf_latest_dates)}

    pce_breadth: Optional[Dict[str, Any]] = None
    try:
        bea_u_bytes, t_bu = fetch_bytes(BEA_UNDERLYING_PCE_URL, timeout=max(timeout, 45), label="BEA:Table2.4.4U")
        pce_breadth = parse_bea_pce_breadth_xlsx(bea_u_bytes, start_date=start_date)
        pb_lat = pce_breadth["latest"]
        print(
            f"  [OK] BEA PCE Breadth (Table 2.4.4U): {pb_lat['pct_gt3']:.1f}% >3% YoY "
            f"({pb_lat['cnt_gt3']}/{pb_lat['total']} items as of {pb_lat['date']}) via {t_bu}",
            flush=True,
        )
        source_status["BEA PCE Breadth (2.4.4U)"] = {
            "latest": f"{pb_lat['date']} ({pb_lat['pct_gt3']:.1f}% >3%)",
            "components": pb_lat["total"],
        }
    except Exception as exc:
        print(f"  [WARN] Optional BEA Table 2.4.4U breadth fetch failed ({exc}); continuing without PCE breadth.", flush=True)

    dataset = build_dataset(
        fred_raw=fred_raw,
        fred_transports=fred_transports,
        nowcast_yoy=nowcast_yoy,
        nowcast_mom=nowcast_mom,
        nowcast_as_of=nc_as_of,
        eurostat_data=eurostat_data,
        ons_data=ons_data,
        jp_yoy_data=jp_yoy_data,
        jp_mom_data=jp_mom_data,
        boc_data=boc_data,
        rba_data=rba_data,
        oecd_aus_monthly=oecd_aus_monthly,
        source_status=source_status,
        ff_events=ff_events,
        bea_pce_dates=bea_pce_dates,
        zori_rows=zori_rows,
        yahoo_data=yahoo_data,
        pce_breadth=pce_breadth,
    )

    json_path = data_dir / "inflation_data.json"
    json_path.write_text(json.dumps(dataset, indent=2) + "\n", encoding="utf-8")

    html_out = render_html(dataset)
    index_path = out_dir / "index.html"
    dash_path = out_dir / "us_global_inflation_dashboard.html"
    index_path.write_text(html_out, encoding="utf-8")
    dash_path.write_text(html_out, encoding="utf-8")

    email_html = render_weekly_email_html(dataset)
    email_path = data_dir / "weekly_email.html"
    email_path.write_text(email_html, encoding="utf-8")

    print("\nBuild complete:", flush=True)
    print(f"  - {json_path} ({json_path.stat().st_size:,} bytes)", flush=True)
    print(f"  - {index_path} ({index_path.stat().st_size:,} bytes)", flush=True)
    print(f"  - {dash_path} ({dash_path.stat().st_size:,} bytes)", flush=True)
    print(f"  - {email_path} ({email_path.stat().st_size:,} bytes)", flush=True)
    return dataset


def serve_dashboard(out_dir: Path, start_date: str, timeout: int, host: str = "127.0.0.1", port: int = 8765) -> int:
    """Serve the dashboard locally with an interactive POST /api/refresh endpoint."""
    refresh_lock = threading.Lock()

    class DashboardHandler(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *h_args: Any, **h_kwargs: Any) -> None:
            super().__init__(*h_args, directory=str(out_dir), **h_kwargs)

        def _send_json(self, code: int, obj: Dict[str, Any]) -> None:
            body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path.split("?", 1)[0] == "/api/status":
                self._send_json(200, {
                    "ok": True,
                    "local_refresh_server": True,
                    "refreshing": refresh_lock.locked(),
                })
                return
            super().do_GET()

        def do_POST(self) -> None:
            if self.path.split("?", 1)[0] != "/api/refresh":
                self._send_json(404, {"ok": False, "error": "Not found"})
                return
            if not refresh_lock.acquire(blocking=False):
                self._send_json(409, {"ok": False, "error": "A refresh is already in progress."})
                return
            try:
                dataset = run_refresh(start_date=start_date, out_dir=out_dir, timeout=timeout)
                self._send_json(200, {"ok": True, "dataset": dataset})
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            finally:
                refresh_lock.release()

    server = http.server.ThreadingHTTPServer((host, port), DashboardHandler)
    print(f"Serving US & Global Inflation Monitor at http://{host}:{port}/", flush=True)
    print("Click 'Refresh Data' in the header to trigger live on-demand updates (Ctrl+C to stop).", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server.")
    finally:
        server.server_close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch live US & G6 inflation data and build dashboard.")
    parser.add_argument("--start-date", default=START_DATE, help="Observation start date (YYYY-MM-DD)")
    parser.add_argument("--out-dir", default=".", help="Output directory (default: current directory)")
    parser.add_argument("--timeout", type=int, default=35, help="Per-request HTTP timeout in seconds")
    parser.add_argument("--serve", action="store_true", help="Serve dashboard locally with live /api/refresh endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host for --serve (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765, help="Bind port for --serve (default: 8765)")
    parser.add_argument("--skip-initial-fetch", action="store_true", help="With --serve, skip fetching before starting server")
    args = parser.parse_args()

    out_dir = Path(args.out_dir).resolve()
    if args.serve:
        if not args.skip_initial_fetch and not (out_dir / "index.html").exists():
            run_refresh(start_date=args.start_date, out_dir=out_dir, timeout=args.timeout)
        return serve_dashboard(out_dir=out_dir, start_date=args.start_date, timeout=args.timeout, host=args.host, port=args.port)

    run_refresh(start_date=args.start_date, out_dir=out_dir, timeout=args.timeout)
    return 0


if __name__ == "__main__":
    sys.exit(main())

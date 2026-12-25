# US & Global Inflation Monitor

A **zero-dependency Python + self-contained HTML** macroeconomic dashboard monitoring US inflation in depth alongside high-level G6 international inflation (Eurozone, UK, Japan, Canada, Australia) and upside/downside inflation surprises, modeled after [`us-labour-market-dashboard`](https://github.com/msmwong/us-labour-market-dashboard).

## Features

- **Zero external dependencies**:
  - Data pipeline (`update_dashboard.py`) uses Python 3 standard library + `curl` (HTTP/2 with HTTP/1.1 & `urllib` fallback) — zero API keys required.
  - Self-contained zero-CDN HTML dashboards (`index.html` and `us_global_inflation_dashboard.html`) with inline SVG charts, embedded JSON data (`data/inflation_data.json`), hover crosshairs, Dark/Light mode toggle, timeframe filters (`1Y`, `3Y`, `5Y`, `10Y`, `MAX`), `Clamp 2021–22 Peak` Y-axis zoom toggle, on-demand refresh modal, and one-click CSV export.
- **US Inflation Deep Dive (FRED + Cleveland Fed Nowcasting)**:
  - **Headline & Core**: Headline CPI (`CPIAUCSL`), Core CPI (`CPILFESL`), Headline PCE (`PCEPI`), Core PCE (`PCEPILFE`), Headline PPI Final Demand (`PPIFIS`), Core PPI Final Demand (`PPIFES`)
  - **Decomposition**: Headline Goods (`CUSR0000SAC`), Core Goods (`CUSR0000SACL1E`), Headline Services (`CUSR0000SAS`), Core Services (`CUSR0000SASLE`), Shelter (`CUSR0000SAH1`), OER (`CUSR0000SEHC`), Rent (`CUSR0000SEHA`), Services ex-Shelter / "Supercore" (`CUSR0000SASL2RS`)
  - **Underlying & Expectations**: Dallas Fed Trimmed Mean PCE (`PCETRIM12M159SFRBDAL`, `PCETRIM1M158SFRBDAL`), Cleveland Fed 16% Trimmed-Mean CPI (`TRMMEANCPIM159SFRBCLE`, `TRMMEANCPIM158SFRBCLE`), Cleveland Fed Median CPI (`MEDCPIM159SFRBCLE`, `MEDCPIM158SFRBCLE`), Atlanta Fed Core Sticky CPI (`CORESTICKM159SFRBATL`), 5Y/10Y Breakeven (`T5YIE`, `T10YIE`), 5Y5Y Forward (`T5YIFR`), and UMich 1Y Expectations (`MICH`)
  - **Fed Chair Warsh PCE Inflation Breadth**: Parses BEA Underlying Detail Table `2.4.4U` (`Section2All_xls.xlsx`, ~243 disaggregated leaf PCE categories) directly to track the share rising >3% (12M YoY & 6M annualized), >4%, and >2% against the 2000–2019 pre-pandemic norm (~32.5%), with Goods/Services split, 5-bucket distribution bar, and hottest categories table.
  - **Momentum & Moving Averages**: YoY %, MoM %, 3M Annualized (SAAR), 6M Annualized (SAAR), and 3M rolling average of MoM % / surprises
- **Upside vs. Downside Surprise Engine**:
  - **US Official Benchmark Surprises**: Compares actual US CPI, Core CPI, PCE, and Core PCE releases against final pre-release **Federal Reserve Bank of Cleveland Inflation Nowcasts** (historical surprise bars + 3M moving average, plus live upcoming-month nowcasts).
  - **US Sub-Component & Global G6 Trend Surprises**: Compares latest MoM against trailing 6M averages (US sub-components) and latest Headline & Core YoY against prior 3-period averages (G6 economies) with clear `Upside`, `Mild Upside`, `In-Line`, `Mild Downside`, and `Downside` badges.
- **Global G6 High-Level Monitor**:
  - **Eurozone**: Eurostat `prc_hicp_minr` (Headline HICP & Core HICP)
  - **United Kingdom**: UK ONS `mm23` (`d7g7` Headline CPI, `dko8` Core CPI, `d7oe` MoM)
  - **Japan**: Statistics Bureau of Japan / e-Stat 2025-Base CPI (Headline, Core ex-Fresh Food, Core-Core ex-Fresh Food & Energy, SA MoM)
  - **Canada**: Bank of Canada Valet API (Headline CPI, CPI-Trim, CPI-Median, CPI Index)
  - **Australia**: Reserve Bank of Australia Table G1 (Quarterly Headline & RBA Trimmed Mean) + ABS/OECD Monthly CPI latest indicator
- **Calendar & Expectations Tab** (also summarized as "Week Ahead" in the weekly email):
  - **This Week's G6 Inflation Calendar**: live market consensus vs. prior for every inflation-related release (FairEconomy/ForexFactory weekly feed), times in HKT, with `Hotter`/`Cooler`/`In-Line` bias, economy filter chips and an "Upcoming Only" toggle.
  - **Upcoming Major Release Schedule (next ~60 days)**: BEA release-dates API (PCE), official BLS CPI/PPI schedules, and Eurostat/ONS/SBJ/StatCan/ABS cadence, paired with Cleveland Fed nowcasts (US CPI/PCE) or live consensus where available.
  - **Market Expectations**: TIPS breakevens (`T5YIE`, `T10YIE`, `T5YIFR`), Cleveland Fed expected inflation model (`EXPINF1YR`, `EXPINF2YR`, `EXPINF5YR`, `EXPINF10YR`) and UMich 1Y, shown as a term-structure curve plus history chart.
- **High-Frequency & Leading US Signals Tab** (also summarized in the weekly email):
  - **Energy & Fuel (Daily/Weekly)**: EIA Weekly Retail Gasoline (`GASREGW`) & Diesel (`GASDESW`), Daily WTI Crude (`DCOILWTICO`), Henry Hub Natural Gas (`DHHNGSP`), and NYMEX RBOB Gasoline Futures (`RB=F`).
  - **Food, Industrial & FX Inputs (Daily)**: COMEX Copper Futures (`HG=F`), Invesco DB Agriculture ETF (`DBA`), and Federal Reserve Broad Trade-Weighted US Dollar Index (`DTWEXBGS`, inverted to show import-price pass-through) vs. US Headline PPI.
  - **Shelter Pipeline**: Zillow Observed Rent Index (`ZORI`, public CSV) and Zillow Home Value Index (`USAUCSFRCONDOSMSAMID`) overlaid against US CPI Shelter and CPI Rent to track the 9–12 month shelter inflation pipeline.
  - **Mid-Month Corporate Pricing Pipeline**: Empire State (`PPCDISA066MSFRBNY` / `PRCDISA066MSFRBNY`) and Philly Fed (`PPCDFSA066MSFRBPHI` / `PRCDFSA066MSFRBPHI`) Prices Paid & Prices Received diffusion indices released 3–4 weeks ahead of official PPI/CPI.

## On-Demand Refresh (Capture Newly Released Data Anytime)

You can refresh the dashboard immediately after any CPI, PCE, PPI, or G6 inflation release in **four ways**:

1. **Directly inside the Live Dashboard (`↻ Refresh Data` button in header)**:
   - **One-Click Cloud Refresh**: Save a fine-grained GitHub token once in your browser (`Actions: Read and write` scoped only to this repo) and click **Trigger Live Refresh Now**. The dashboard dispatches GitHub Actions, polls live run status (~25–40s), and **hot-reloads the newly committed `inflation_data.json` straight into the page** with zero cache lag.
   - **Zero-Token Pull Latest**: Click **Pull Latest Published Data** anytime (even from a saved or emailed standalone HTML copy) to fetch the latest dataset from GitHub and update all charts in place, or click **Open GitHub Actions ↗** to trigger manually in GitHub's web UI.
2. **Local Interactive Server (`python3 update_dashboard.py --serve`)**:
   - Starts a zero-dependency local server on `http://127.0.0.1:8765/` with a live `POST /api/refresh` endpoint. The `↻ Refresh Data` modal auto-detects it and refreshes all 7 official feeds directly from your machine.
3. **One-Command CLI**:
   ```bash
   # Trigger & watch GitHub Actions remotely
   ./scripts/refresh_now.sh --remote --reason "US Nov CPI release"

   # Or run locally and push to GitHub
   ./scripts/refresh_now.sh --push --reason "US Nov CPI release"
   ```
4. **GitHub Actions UI**: Go to **Actions → Weekly US & Global Inflation Update → Run workflow** (with optional `send_email` toggle and `reason` note).

## Weekly Automation (Monday 08:00 AM HKT)

[`.github/workflows/weekly-update.yml`](.github/workflows/weekly-update.yml) runs automatically every **Monday at 00:00 UTC (08:00 AM Hong Kong Time)** (`0 0 * * 1`). It refreshes all live feeds, rebuilds the dashboards and email digest, publishes a summary table, commits/pushes to `main` (auto-updating GitHub Pages), and sends the weekly HTML summary email + attached dashboard via `scripts/send_email.py`.

To enable automated email delivery from GitHub Actions, add these **Repository Secrets** (`Settings → Secrets and variables → Actions`):
- `GMAIL_USER`: Sender Gmail address (e.g., `msmwongai@gmail.com`)
- `GMAIL_APP_PASSWORD`: 16-character Google App Password
- `EMAIL_TO` *(optional)*: Comma-separated recipient email addresses (defaults to `GMAIL_USER`)

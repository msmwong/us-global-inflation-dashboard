# US & Global Inflation Monitor

A **zero-dependency Python + self-contained HTML** macroeconomic dashboard monitoring US inflation in depth alongside high-level G6 international inflation (Eurozone, UK, Japan, Canada, Australia) and upside/downside inflation surprises, modeled after [`us-labour-market-dashboard`](https://github.com/msmwong/us-labour-market-dashboard).

## Features

- **Zero external dependencies**:
  - Data pipeline (`update_dashboard.py`) uses Python 3 standard library + `curl` (HTTP/2 with HTTP/1.1 & `urllib` fallback) — zero API keys required.
  - Self-contained zero-CDN HTML dashboards (`index.html` and `us_global_inflation_dashboard.html`) with inline SVG charts, embedded JSON data (`data/inflation_data.json`), hover crosshairs, Dark/Light mode toggle, timeframe filters (`1Y`, `3Y`, `5Y`, `10Y`, `MAX`), `Clamp 2021–22 Peak` Y-axis zoom toggle, and one-click CSV export.
- **US Inflation Deep Dive (FRED + Cleveland Fed Nowcasting)**:
  - **Headline & Core**: Headline CPI (`CPIAUCSL`), Core CPI (`CPILFESL`), Headline PCE (`PCEPI`), Core PCE (`PCEPILFE`), Headline PPI Final Demand (`PPIFIS`), Core PPI Final Demand (`PPIFES`)
  - **Decomposition**: Headline Goods (`CUSR0000SAC`), Core Goods (`CUSR0000SACL1E`), Headline Services (`CUSR0000SAS`), Core Services (`CUSR0000SASLE`), Shelter (`CUSR0000SAH1`), OER (`CUSR0000SEHC`), Rent (`CUSR0000SEHA`), Services ex-Shelter / "Supercore" (`CUSR0000SASL2RS`)
  - **Underlying & Expectations**: Dallas Fed Trimmed Mean PCE (`PCETRIM12M159SFRBDAL`, `PCETRIM1M158SFRBDAL`), Cleveland Fed 16% Trimmed-Mean CPI (`TRMMEANCPIM159SFRBCLE`, `TRMMEANCPIM158SFRBCLE`), Cleveland Fed Median CPI (`MEDCPIM159SFRBCLE`, `MEDCPIM158SFRBCLE`), Atlanta Fed Core Sticky CPI (`CORESTICKM159SFRBATL`), 5Y Breakeven (`T5YIE`), 5Y5Y Forward (`T5YIFR`), and UMich 1Y Expectations (`MICH`)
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

## Quick Start

```bash
python3 update_dashboard.py
```

Generates:
- `data/inflation_data.json`
- `data/weekly_email.html`
- `index.html`
- `us_global_inflation_dashboard.html`

## Weekly Automation (Monday 08:00 AM HKT)

### GitHub Actions (Included)
[`.github/workflows/weekly-update.yml`](.github/workflows/weekly-update.yml) runs automatically every **Monday at 00:00 UTC (08:00 AM Hong Kong Time)** (`0 0 * * 1`) and supports manual `workflow_dispatch`. It refreshes all live feeds, rebuilds the dashboards and email digest, commits/pushes to `main` (auto-updating GitHub Pages), and sends the weekly HTML summary email + attached dashboard via `scripts/send_email.py`.

To enable automated email delivery from GitHub Actions, add these **Repository Secrets** (`Settings → Secrets and variables → Actions`):
- `GMAIL_USER`: Sender Gmail address (e.g., `msmwongai@gmail.com`)
- `GMAIL_APP_PASSWORD`: 16-character Google App Password
- `EMAIL_TO` *(optional)*: Comma-separated recipient email addresses (defaults to `GMAIL_USER`)

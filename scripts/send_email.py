#!/usr/bin/env python3
"""
Zero-dependency SMTP email sender for Weekly US & Global Inflation Monitor.

Environment variables (configure as GitHub Actions Repository Secrets):
  - GMAIL_USER          Sender Gmail address (e.g. msmwongai@gmail.com)
  - GMAIL_APP_PASSWORD  16-char Gmail App Password
  - EMAIL_TO            Comma-separated recipients (defaults to GMAIL_USER or msmwongai@gmail.com)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import smtplib
import sys
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description="Send weekly inflation dashboard email via Gmail SMTP.")
    parser.add_argument("--data-json", default="data/inflation_data.json", help="Path to inflation_data.json")
    parser.add_argument("--email-html", default="data/weekly_email.html", help="Path to inline HTML email body")
    parser.add_argument("--attach", default="us_global_inflation_dashboard.html", help="Optional HTML dashboard attachment")
    parser.add_argument("--to", default="", help="Override recipient email(s), comma-separated")
    parser.add_argument("--require-creds", action="store_true", help="Exit non-zero if SMTP credentials are missing")
    args = parser.parse_args()

    gmail_user = os.environ.get("GMAIL_USER", "").strip()
    gmail_pass = os.environ.get("GMAIL_APP_PASSWORD", "").strip()
    recipients_raw = (args.to or os.environ.get("EMAIL_TO", "") or gmail_user or "msmwongai@gmail.com").strip()
    recipients = [r.strip() for r in recipients_raw.split(",") if r.strip()]

    if not gmail_user or not gmail_pass:
        msg = (
            "[SKIP] Email not sent: GMAIL_USER and/or GMAIL_APP_PASSWORD secrets are not configured.\n"
            "       To enable automated Monday 08:00 HKT emails from GitHub Actions, add repository secrets:\n"
            "         - GMAIL_USER (e.g. msmwongai@gmail.com)\n"
            "         - GMAIL_APP_PASSWORD (Google Account -> Security -> App passwords)\n"
            "         - EMAIL_TO (optional; defaults to GMAIL_USER)"
        )
        print(msg)
        return 1 if args.require_creds else 0

    email_html_path = Path(args.email_html)
    if not email_html_path.exists():
        print(f"[ERR] Missing email HTML file: {email_html_path}", file=sys.stderr)
        return 1

    html_body = email_html_path.read_text(encoding="utf-8")

    # Build informative subject line with US & G6 surprise pulse
    hkt_date = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).strftime("%Y-%m-%d")
    subject = f"Weekly US & Global Inflation Monitor — {hkt_date}"
    data_path = Path(args.data_json)
    if data_path.exists():
        try:
            d = json.loads(data_path.read_text(encoding="utf-8"))
            s = d.get("summary", {})
            us_cpi = s.get("us_cpi", {}).get("yoy")
            us_ccpi = s.get("us_core_cpi", {}).get("yoy")
            us_cpce = s.get("us_core_pce", {}).get("yoy")
            us_sig = s.get("us_cpi", {}).get("signal", {}).get("label", "")
            if us_cpi is not None and us_ccpi is not None:
                subject = (
                    f"Weekly US & Global Inflation Monitor ({hkt_date}) — "
                    f"US CPI {us_cpi:.1f}% / Core {us_ccpi:.1f}% / Core PCE {us_cpce:.1f}% ({us_sig})"
                )
        except Exception:
            pass

    msg = MIMEMultipart("mixed")
    msg["Subject"] = subject
    msg["From"] = f"Inflation Monitor <{gmail_user}>"
    msg["To"] = ", ".join(recipients)

    alt = MIMEMultipart("alternative")
    plain_fallback = (
        f"{subject}\n\n"
        "Open the HTML version of this email or the attached interactive dashboard "
        "(us_global_inflation_dashboard.html), or view live at:\n"
        "https://msmwong.github.io/us-global-inflation-dashboard/\n"
    )
    alt.attach(MIMEText(plain_fallback, "plain", "utf-8"))
    alt.attach(MIMEText(html_body, "html", "utf-8"))
    msg.attach(alt)

    attach_path = Path(args.attach)
    if args.attach and attach_path.exists():
        part = MIMEApplication(attach_path.read_bytes(), Name=attach_path.name)
        part["Content-Disposition"] = f'attachment; filename="{attach_path.name}"'
        msg.attach(part)

    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30) as server:
        server.login(gmail_user, gmail_pass)
        server.sendmail(gmail_user, recipients, msg.as_string())

    print(f"[OK] Sent weekly inflation monitor email to {', '.join(recipients)}")
    print(f"     Subject: {subject}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

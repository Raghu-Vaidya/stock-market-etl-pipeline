"""
Stock Market Intelligence ETL Pipeline
Extracts real-time stock data and financial news, transforms it with
Pandas KPIs, and delivers automated daily summaries via SMTP email.
"""

import os
import smtplib
import schedule
import time
import requests
import pandas as pd
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime

# ── Configuration ──────────────────────────────────────────────────────────────
ALPHAVANTAGE_API_KEY = os.getenv("ALPHAVANTAGE_API_KEY", "your_api_key_here")
NEWS_API_KEY         = os.getenv("NEWS_API_KEY", "your_news_api_key_here")
SMTP_HOST            = os.getenv("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT            = int(os.getenv("SMTP_PORT", 587))
SMTP_USER            = os.getenv("SMTP_USER", "your_email@gmail.com")
SMTP_PASS            = os.getenv("SMTP_PASS", "your_app_password")
ALERT_RECIPIENTS     = os.getenv("ALERT_RECIPIENTS", "recipient@example.com").split(",")

TICKERS = ["AAPL", "GOOGL", "MSFT", "TSLA", "AMZN"]


# ── EXTRACT ────────────────────────────────────────────────────────────────────

def extract_stock_data(tickers: list[str]) -> pd.DataFrame:
    """
    Hits the AlphaVantage TIME_SERIES_DAILY endpoint for each ticker.
    Returns a combined DataFrame with columns:
        [ticker, date, open, high, low, close, volume]
    """
    rows = []
    for ticker in tickers:
        url = (
            f"https://www.alphavantage.co/query"
            f"?function=TIME_SERIES_DAILY&symbol={ticker}"
            f"&apikey={ALPHAVANTAGE_API_KEY}"
        )
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json().get("Time Series (Daily)", {})

        for date_str, ohlcv in list(data.items())[:5]:  # last 5 trading days
            rows.append({
                "ticker": ticker,
                "date":   date_str,
                "open":   float(ohlcv["1. open"]),
                "high":   float(ohlcv["2. high"]),
                "low":    float(ohlcv["3. low"]),
                "close":  float(ohlcv["4. close"]),
                "volume": int(ohlcv["5. volume"]),
            })

    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"])
    return df.sort_values(["ticker", "date"])


def extract_news(query: str = "stock market", page_size: int = 10) -> pd.DataFrame:
    """
    Fetches top financial headlines from NewsAPI.
    Returns a DataFrame with columns: [title, source, published_at, url]
    """
    url = (
        f"https://newsapi.org/v2/everything"
        f"?q={query}&sortBy=publishedAt&pageSize={page_size}"
        f"&apiKey={NEWS_API_KEY}"
    )
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    articles = response.json().get("articles", [])

    rows = [
        {
            "title":        a["title"],
            "source":       a["source"]["name"],
            "published_at": a["publishedAt"],
            "url":          a["url"],
        }
        for a in articles
    ]
    return pd.DataFrame(rows)


# ── TRANSFORM ──────────────────────────────────────────────────────────────────

def transform_data(df: pd.DataFrame) -> dict:
    """
    Applies Pandas transformations to generate daily KPIs:
      - Daily % change in closing price per ticker
      - Flags anomalies where % change > ±3% (sharp movers)
      - Computes average volume per ticker
    Returns a dict: { ticker: { kpis... } }
    """
    summary = {}

    for ticker, group in df.groupby("ticker"):
        group = group.sort_values("date")
        group["pct_change"] = group["close"].pct_change() * 100
        latest = group.iloc[-1]

        anomaly = abs(latest["pct_change"]) > 3.0

        summary[ticker] = {
            "latest_close":   round(latest["close"], 2),
            "pct_change":     round(latest["pct_change"], 2),
            "avg_volume":     int(group["volume"].mean()),
            "anomaly_flag":   "🚨 SHARP MOVE" if anomaly else "✅ Normal",
        }

    return summary


# ── LOAD / DELIVER ─────────────────────────────────────────────────────────────

def send_alert(summary: dict) -> None:
    """
    Formats the KPI summary as an HTML email and sends it via SMTP
    to all configured recipients. Uses TLS for secure delivery.
    """
    today = datetime.now().strftime("%Y-%m-%d")
    subject = f"📈 Daily Stock KPI Report — {today}"

    # Build HTML table
    rows_html = ""
    for ticker, kpis in summary.items():
        rows_html += (
            f"<tr>"
            f"<td><b>{ticker}</b></td>"
            f"<td>${kpis['latest_close']}</td>"
            f"<td>{kpis['pct_change']:+.2f}%</td>"
            f"<td>{kpis['avg_volume']:,}</td>"
            f"<td>{kpis['anomaly_flag']}</td>"
            f"</tr>"
        )

    html = f"""
    <html><body>
    <h2>📊 Stock Market Daily KPI Summary</h2>
    <table border="1" cellpadding="6" cellspacing="0">
        <tr>
            <th>Ticker</th><th>Close</th>
            <th>Daily Change</th><th>Avg Volume</th><th>Status</th>
        </tr>
        {rows_html}
    </table>
    <p style="color:grey;font-size:12px;">
        Auto-generated by Stock Market ETL Pipeline — {today}
    </p>
    </body></html>
    """

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"]    = SMTP_USER
    msg["To"]      = ", ".join(ALERT_RECIPIENTS)
    msg.attach(MIMEText(html, "html"))

    with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
        server.starttls()
        server.login(SMTP_USER, SMTP_PASS)
        server.sendmail(SMTP_USER, ALERT_RECIPIENTS, msg.as_string())

    print(f"[{datetime.now()}] Alert sent to: {ALERT_RECIPIENTS}")


# ── ORCHESTRATE ────────────────────────────────────────────────────────────────

def run_pipeline() -> None:
    """
    Orchestrates the full ETL pipeline:
      1. Extract stock OHLCV data from AlphaVantage
      2. Extract financial headlines from NewsAPI
      3. Transform data → compute KPIs and anomaly flags
      4. Deliver summary via SMTP email alert
    """
    print(f"[{datetime.now()}] Pipeline started.")

    # Extract
    stock_df = extract_stock_data(TICKERS)
    news_df  = extract_news(query="stock market finance")
    print(f"  Extracted {len(stock_df)} stock rows | {len(news_df)} news articles")

    # Transform
    kpi_summary = transform_data(stock_df)
    print(f"  Transformed KPIs for: {list(kpi_summary.keys())}")

    # Load / Deliver
    send_alert(kpi_summary)
    print(f"[{datetime.now()}] Pipeline complete.\n")


# ── ENTRY POINT ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # Run immediately on start, then schedule daily at 08:00
    run_pipeline()
    schedule.every().day.at("08:00").do(run_pipeline)

    print("Scheduler running. Press Ctrl+C to stop.")
    while True:
        schedule.run_pending()
        time.sleep(60)

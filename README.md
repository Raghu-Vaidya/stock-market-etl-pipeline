# Stock Market Intelligence ETL Pipeline

End-to-end ETL pipeline that extracts real-time stock data and
financial news, transforms it using Pandas, and delivers automated
daily KPI summaries via SMTP email alerts.

## Tech Stack

Python, Pandas, AlphaVantage API, NewsAPI, SMTP, schedule

## Pipeline Architecture

```
Raw Extraction (APIs) → Transformation Layer (KPIs, anomaly flagging)
→ Stakeholder Delivery (automated email alerts)
```

## Features

- Daily stock price extraction from AlphaVantage API
- Financial news aggregation from NewsAPI
- Pandas transformation: % change, daily KPIs, anomaly flags
- SMTP-based automated email alerting
- Mirrors enterprise data warehouse ETL workflow

import asyncio
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, WebSocket
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field


DB_PATH = Path(__file__).resolve().parents[2] / "portfolio.db"
ENV_PATH = Path(__file__).resolve().parents[2] / ".env"
load_dotenv(dotenv_path=ENV_PATH, override=False)


def _conn() -> sqlite3.Connection:
    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    return connection


def init_db() -> None:
    with closing(_conn()) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS positions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL UNIQUE,
                shares REAL NOT NULL,
                average_price REAL NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        connection.commit()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class PositionCreate(BaseModel):
    symbol: str = Field(min_length=1, max_length=12)
    shares: float = Field(gt=0)
    average_price: float = Field(gt=0)


class PositionUpdate(BaseModel):
    shares: float | None = Field(default=None, gt=0)
    average_price: float | None = Field(default=None, gt=0)


class Position(BaseModel):
    id: int
    symbol: str
    shares: float
    average_price: float
    updated_at: str


async def fetch_quotes(symbols: list[str]) -> dict[str, dict]:
    clean_symbols = [symbol.strip().upper() for symbol in symbols if symbol.strip()]
    if not clean_symbols:
        return {}

    quotes = await fetch_quotes_yahoo(clean_symbols)

    missing = [symbol for symbol in clean_symbols if symbol not in quotes]
    if missing:
        fallback_quotes = await fetch_quotes_stooq(missing)
        quotes.update(fallback_quotes)

    finnhub_api_key = os.getenv("FINNHUB_API_KEY")
    missing_daily_change = [
        symbol
        for symbol in clean_symbols
        if symbol in quotes and quotes[symbol].get("change_percent") is None
    ]
    if finnhub_api_key and missing_daily_change:
        daily_changes = await fetch_daily_changes_finnhub(missing_daily_change, finnhub_api_key)
        for symbol, daily_data in daily_changes.items():
            if symbol not in quotes:
                continue
            if quotes[symbol].get("price") is None:
                quotes[symbol]["price"] = daily_data.get("price")
            quotes[symbol]["change"] = daily_data.get("change")
            quotes[symbol]["change_percent"] = daily_data.get("change_percent")
            quotes[symbol]["market_time"] = daily_data.get("market_time")

    missing_yield = [
        symbol
        for symbol in clean_symbols
        if symbol in quotes and quotes[symbol].get("dividend_yield") is None
    ]
    if missing_yield:
        yields: dict[str, float] = {}
        if finnhub_api_key:
            yields.update(await fetch_dividend_yields_finnhub(missing_yield, finnhub_api_key))

        still_missing = [symbol for symbol in missing_yield if symbol not in yields]
        if still_missing:
            yields.update(await fetch_dividend_yields_yahoo_summary(still_missing))

        for symbol, dy in yields.items():
            if symbol in quotes and quotes[symbol].get("dividend_yield") is None:
                quotes[symbol]["dividend_yield"] = dy

    return quotes


def _to_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _extract_summary_detail_float(value: Any) -> float | None:
    if isinstance(value, dict):
        raw = value.get("raw")
        return _to_float(raw)
    return _to_float(value)


def _normalize_dividend_yield(value: float | None) -> float | None:
    if value is None:
        return None
    return value * 100 if value <= 1 else value


async def fetch_quotes_yahoo(symbols: list[str]) -> dict[str, dict]:
    url = "https://query1.finance.yahoo.com/v7/finance/quote"
    params = {"symbols": ",".join(symbols)}

    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            response = await client.get(url, params=params)
            response.raise_for_status()
            payload = response.json()
    except httpx.HTTPError:
        return {}

    results = payload.get("quoteResponse", {}).get("result", [])
    mapped: dict[str, dict] = {}
    for item in results:
        symbol = item.get("symbol")
        if not symbol:
            continue
        mapped[symbol.upper()] = {
            "symbol": symbol.upper(),
            "price": item.get("regularMarketPrice"),
            "change": item.get("regularMarketChange"),
            "change_percent": item.get("regularMarketChangePercent"),
            "dividend_yield": _normalize_dividend_yield(
                _to_float(item.get("trailingAnnualDividendYield"))
                or _to_float(item.get("dividendYield"))
            ),
            "currency": item.get("currency"),
            "market_time": item.get("regularMarketTime"),
        }

        if mapped[symbol.upper()]["dividend_yield"] is None:
            dividend_rate = _to_float(item.get("trailingAnnualDividendRate"))
            price = _to_float(item.get("regularMarketPrice"))
            if dividend_rate is not None and price and price > 0:
                mapped[symbol.upper()]["dividend_yield"] = (dividend_rate / price) * 100

    return mapped


async def fetch_dividend_yields_yahoo_summary(symbols: list[str]) -> dict[str, float]:
    async def fetch_one(client: httpx.AsyncClient, symbol: str) -> tuple[str, float | None]:
        url = f"https://query2.finance.yahoo.com/v10/finance/quoteSummary/{symbol}"
        try:
            response = await client.get(url, params={"modules": "summaryDetail"})
            response.raise_for_status()
            payload = response.json()
        except httpx.HTTPError:
            return symbol, None

        result = payload.get("quoteSummary", {}).get("result")
        if not result:
            return symbol, None

        summary = result[0].get("summaryDetail", {})
        dy = _extract_summary_detail_float(summary.get("dividendYield"))
        if dy is None:
            dy = _extract_summary_detail_float(summary.get("trailingAnnualDividendYield"))

        return symbol, _normalize_dividend_yield(dy)

    async with httpx.AsyncClient(timeout=8.0) as client:
        tasks = [fetch_one(client, symbol) for symbol in symbols]
        results = await asyncio.gather(*tasks)

    return {symbol: dy for symbol, dy in results if dy is not None}


async def fetch_dividend_yields_finnhub(symbols: list[str], api_key: str) -> dict[str, float]:
    async def fetch_one(client: httpx.AsyncClient, symbol: str) -> tuple[str, float | None]:
        url = "https://finnhub.io/api/v1/stock/metric"
        try:
            response = await client.get(
                url,
                params={"symbol": symbol, "metric": "all", "token": api_key},
            )
            response.raise_for_status()
            payload = response.json()
        except httpx.HTTPError:
            return symbol, None

        metric = payload.get("metric", {})
        dy = _to_float(metric.get("currentDividendYieldTTM"))
        if dy is None:
            dy = _to_float(metric.get("dividendYieldIndicatedAnnual"))
        if dy is None:
            dy = _to_float(metric.get("dividendYield5Y"))

        if dy is not None and (dy < 0 or dy > 100):
            dy = None

        return symbol, dy

    async with httpx.AsyncClient(timeout=8.0) as client:
        tasks = [fetch_one(client, symbol) for symbol in symbols]
        results = await asyncio.gather(*tasks)

    return {symbol: dy for symbol, dy in results if dy is not None}


async def fetch_daily_changes_finnhub(symbols: list[str], api_key: str) -> dict[str, dict]:
    async def fetch_one(client: httpx.AsyncClient, symbol: str) -> tuple[str, dict | None]:
        url = "https://finnhub.io/api/v1/quote"
        try:
            response = await client.get(url, params={"symbol": symbol, "token": api_key})
            response.raise_for_status()
            payload = response.json()
        except httpx.HTTPError:
            return symbol, None

        price = _to_float(payload.get("c"))
        change = _to_float(payload.get("d"))
        change_percent = _to_float(payload.get("dp"))
        timestamp = payload.get("t")

        market_time = None
        if timestamp:
            try:
                market_time = datetime.fromtimestamp(int(timestamp), tz=timezone.utc).isoformat()
            except (TypeError, ValueError, OSError):
                market_time = None

        if price is None and change is None and change_percent is None:
            return symbol, None

        return symbol, {
            "price": price,
            "change": change,
            "change_percent": change_percent,
            "market_time": market_time,
        }

    async with httpx.AsyncClient(timeout=8.0) as client:
        tasks = [fetch_one(client, symbol) for symbol in symbols]
        results = await asyncio.gather(*tasks)

    return {symbol: data for symbol, data in results if data is not None}


async def fetch_quotes_stooq(symbols: list[str]) -> dict[str, dict]:
    mapped: dict[str, dict] = {}
    async with httpx.AsyncClient(timeout=8.0) as client:
        for symbol in symbols:
            stooq_symbol = f"{symbol.lower()}.us"
            url = "https://stooq.com/q/l/"
            try:
                response = await client.get(url, params={"s": stooq_symbol, "i": "d"})
                response.raise_for_status()
            except httpx.HTTPError:
                continue

            line = response.text.strip()
            if not line:
                continue

            parts = line.split(",")
            if len(parts) < 7:
                continue

            close_value = parts[6]
            if close_value in {"", "N/D"}:
                continue

            try:
                price = float(close_value)
            except ValueError:
                continue

            market_time = None
            if len(parts) >= 3 and parts[1] and parts[2]:
                market_time = f"{parts[1]}T{parts[2]}"

            mapped[symbol.upper()] = {
                "symbol": symbol.upper(),
                "price": price,
                "change": None,
                "change_percent": None,
                "dividend_yield": None,
                "currency": "USD",
                "market_time": market_time,
            }

    return mapped


def rows_to_positions(rows: list[sqlite3.Row]) -> list[Position]:
    return [Position(**dict(row)) for row in rows]


def get_all_positions() -> list[Position]:
    with closing(_conn()) as connection:
        rows = connection.execute(
            "SELECT id, symbol, shares, average_price, updated_at FROM positions ORDER BY symbol"
        ).fetchall()
    return rows_to_positions(rows)


def get_portfolio_symbols() -> list[str]:
    return [position.symbol for position in get_all_positions()]


app = FastAPI(title="Pulse API", version="0.1.0")


@app.on_event("startup")
def startup() -> None:
    init_db()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "pulse-api"}


@app.get("/", response_class=HTMLResponse)
def monitor_page() -> str:
        return """
<!doctype html>
<html lang="pt-BR">
<head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Pulse | Monitor de Ações</title>
    <style>
        :root {
            color-scheme: dark;
        }

        * {
            box-sizing: border-box;
        }

        body {
            margin: 0;
            min-height: 100vh;
            background: radial-gradient(circle at top, #18233a 0%, #0b1220 45%, #090f1a 100%);
            color: #e5e7eb;
            font-family: Inter, Arial, sans-serif;
            padding: 28px;
        }

        .container {
            max-width: 980px;
            margin: 0 auto;
            background: rgba(17, 24, 39, 0.7);
            border: 1px solid #243045;
            border-radius: 16px;
            backdrop-filter: blur(4px);
            padding: 22px;
        }

        h1 {
            margin: 0;
            font-size: 1.45rem;
            color: #dbeafe;
        }

        .subtitle {
            margin: 8px 0 0;
            color: #9ca3af;
            font-size: 0.95rem;
        }

        .controls {
            margin: 18px 0 12px;
            display: flex;
            gap: 10px;
            flex-wrap: wrap;
        }

        input {
            flex: 1;
            min-width: 240px;
            padding: 11px 12px;
            border-radius: 10px;
            border: 1px solid #334155;
            background: #0f172a;
            color: #e5e7eb;
            outline: none;
        }

        input:focus {
            border-color: #3b82f6;
            box-shadow: 0 0 0 2px rgba(59, 130, 246, 0.2);
        }

        button {
            border: none;
            border-radius: 10px;
            background: linear-gradient(135deg, #2563eb, #1d4ed8);
            color: #fff;
            font-weight: 600;
            padding: 11px 16px;
            cursor: pointer;
        }

        .updated {
            color: #93c5fd;
            font-size: 0.88rem;
            margin-bottom: 10px;
        }

        .table-wrap {
            overflow: auto;
            border: 1px solid #263244;
            border-radius: 12px;
        }

        table {
            width: 100%;
            border-collapse: collapse;
            background: #0f172a;
        }

        th,
        td {
            padding: 12px;
            border-bottom: 1px solid #1f2937;
            text-align: left;
            white-space: nowrap;
        }

        th {
            color: #93c5fd;
            font-size: 0.82rem;
            text-transform: uppercase;
            letter-spacing: 0.04em;
            background: #111c31;
        }

        tbody tr:hover {
            background: #172338;
        }

        .ticker {
            font-weight: 700;
            color: #bfdbfe;
        }

        .variation-up {
            color: #22c55e;
            font-weight: 600;
        }

        .variation-down {
            color: #ef4444;
            font-weight: 600;
        }

        .muted {
            color: #9ca3af;
        }
    </style>
</head>
<body>
    <main class="container">
        <h1>Monitor de Ações</h1>
        <p class="subtitle">Ticker, preço atual, variação e DY com atualização automática a cada 5 segundos.</p>

        <div class="controls">
            <input id="symbols" value="NVDA,GE,CVX" />
            <button id="load">Atualizar</button>
        </div>

        <div class="updated" id="updated">Carregando...</div>

        <div class="table-wrap">
            <table>
                <thead>
                    <tr>
                        <th>Ticker</th>
                        <th>Preço Atual (USD)</th>
                        <th>Variação (%)</th>
                        <th>DY (%)</th>
                    </tr>
                </thead>
                <tbody id="rows"></tbody>
            </table>
        </div>
    </main>

    <script>
        const rows = document.getElementById('rows');
        const updated = document.getElementById('updated');
        const symbolsInput = document.getElementById('symbols');
        const loadButton = document.getElementById('load');

        function formatNumber(value, digits = 2) {
            if (value === null || value === undefined || Number.isNaN(Number(value))) return '-';
            return Number(value).toLocaleString('pt-BR', {
                minimumFractionDigits: digits,
                maximumFractionDigits: digits,
            });
        }

        function variationClass(value) {
            if (value === null || value === undefined) return 'muted';
            if (Number(value) > 0) return 'variation-up';
            if (Number(value) < 0) return 'variation-down';
            return 'muted';
        }

        function variationLabel(value) {
            if (value === null || value === undefined) return '-';
            const signal = Number(value) > 0 ? '+' : '';
            return `${signal}${formatNumber(value)}%`;
        }

        function percentLabel(value) {
            if (value === null || value === undefined) return '-';
            return `${formatNumber(value)}%`;
        }

        async function loadQuotes() {
            const symbols = symbolsInput.value.trim();
            const response = await fetch(`/stocks/monitor?symbols=${encodeURIComponent(symbols)}`);
            const data = await response.json();

            updated.textContent = `Atualizado em: ${new Date(data.updated_at).toLocaleString('pt-BR')}`;
            rows.innerHTML = '';

            for (const item of data.items) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="ticker">${item.ticker}</td>
                    <td>${formatNumber(item.preco_atual)}</td>
                    <td class="${variationClass(item.variacao)}">${variationLabel(item.variacao)}</td>
                    <td>${percentLabel(item.dy)}</td>
                `;
                rows.appendChild(tr);
            }
        }

        loadButton.addEventListener('click', loadQuotes);
        loadQuotes();
        setInterval(loadQuotes, 5000);
    </script>
</body>
</html>
        """


@app.get("/portfolio/positions", response_model=list[Position])
def list_positions() -> list[Position]:
    return get_all_positions()


@app.post("/portfolio/positions", response_model=Position, status_code=201)
def create_position(payload: PositionCreate) -> Position:
    symbol = payload.symbol.strip().upper()
    with closing(_conn()) as connection:
        existing = connection.execute(
            "SELECT id, symbol, shares, average_price, updated_at FROM positions WHERE symbol = ?",
            (symbol,),
        ).fetchone()

        if existing:
            total_cost = (existing["shares"] * existing["average_price"]) + (
                payload.shares * payload.average_price
            )
            total_shares = existing["shares"] + payload.shares
            new_avg_price = total_cost / total_shares
            updated_at = utc_now_iso()
            connection.execute(
                "UPDATE positions SET shares = ?, average_price = ?, updated_at = ? WHERE id = ?",
                (total_shares, new_avg_price, updated_at, existing["id"]),
            )
            connection.commit()
            row = connection.execute(
                "SELECT id, symbol, shares, average_price, updated_at FROM positions WHERE id = ?",
                (existing["id"],),
            ).fetchone()
            return Position(**dict(row))

        updated_at = utc_now_iso()
        cursor = connection.execute(
            "INSERT INTO positions(symbol, shares, average_price, updated_at) VALUES (?, ?, ?, ?)",
            (symbol, payload.shares, payload.average_price, updated_at),
        )
        connection.commit()
        row = connection.execute(
            "SELECT id, symbol, shares, average_price, updated_at FROM positions WHERE id = ?",
            (cursor.lastrowid,),
        ).fetchone()
    return Position(**dict(row))


@app.put("/portfolio/positions/{position_id}", response_model=Position)
def update_position(position_id: int, payload: PositionUpdate) -> Position:
    with closing(_conn()) as connection:
        row = connection.execute(
            "SELECT id, symbol, shares, average_price, updated_at FROM positions WHERE id = ?",
            (position_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Posição não encontrada")

        shares = payload.shares if payload.shares is not None else row["shares"]
        average_price = (
            payload.average_price if payload.average_price is not None else row["average_price"]
        )

        connection.execute(
            "UPDATE positions SET shares = ?, average_price = ?, updated_at = ? WHERE id = ?",
            (shares, average_price, utc_now_iso(), position_id),
        )
        connection.commit()
        updated = connection.execute(
            "SELECT id, symbol, shares, average_price, updated_at FROM positions WHERE id = ?",
            (position_id,),
        ).fetchone()
    return Position(**dict(updated))


@app.delete("/portfolio/positions/{position_id}", status_code=204)
def delete_position(position_id: int) -> None:
    with closing(_conn()) as connection:
        deleted = connection.execute(
            "DELETE FROM positions WHERE id = ?",
            (position_id,),
        )
        connection.commit()
    if deleted.rowcount == 0:
        raise HTTPException(status_code=404, detail="Posição não encontrada")


@app.get("/quotes")
async def get_quotes(symbols: str = Query(default="")) -> dict:
    source_symbols = [item for item in symbols.split(",") if item.strip()]
    if not source_symbols:
        source_symbols = get_portfolio_symbols()

    try:
        quotes = await fetch_quotes(source_symbols)
    except httpx.HTTPError as error:
        raise HTTPException(status_code=503, detail=f"Falha ao buscar cotações: {error}") from error

    return {"updated_at": utc_now_iso(), "quotes": quotes}


@app.get("/stocks/monitor")
async def stocks_monitor(symbols: str = Query(default="")) -> dict:
    source_symbols = [item for item in symbols.split(",") if item.strip()]
    if not source_symbols:
        source_symbols = get_portfolio_symbols()

    if not source_symbols:
        return {"updated_at": utc_now_iso(), "items": []}

    quotes = await fetch_quotes(source_symbols)
    ordered_symbols = [symbol.strip().upper() for symbol in source_symbols if symbol.strip()]

    items = []
    for symbol in ordered_symbols:
        quote = quotes.get(symbol, {})
        items.append(
            {
                "ticker": symbol,
                "preco_atual": quote.get("price"),
                "variacao": quote.get("change_percent"),
                "dy": quote.get("dividend_yield"),
            }
        )

    return {"updated_at": utc_now_iso(), "items": items}


@app.get("/portfolio/summary")
async def portfolio_summary() -> dict:
    positions = get_all_positions()
    symbols = [position.symbol for position in positions]

    quotes = {}
    if symbols:
        try:
            quotes = await fetch_quotes(symbols)
        except httpx.HTTPError:
            quotes = {}

    total_cost = 0.0
    total_market_value = 0.0
    has_market_values = False
    items = []

    for position in positions:
        cost = position.shares * position.average_price
        quote = quotes.get(position.symbol)
        market_price = quote.get("price") if quote else None
        market_value = position.shares * market_price if market_price is not None else None
        pnl = market_value - cost if market_value is not None else None

        total_cost += cost
        if market_value is not None:
            total_market_value += market_value
            has_market_values = True

        items.append(
            {
                "id": position.id,
                "symbol": position.symbol,
                "shares": position.shares,
                "average_price": position.average_price,
                "cost": round(cost, 2),
                "market_price": market_price,
                "market_value": round(market_value, 2) if market_value is not None else None,
                "pnl": round(pnl, 2) if pnl is not None else None,
            }
        )

    total_pnl = total_market_value - total_cost if has_market_values else None
    return {
        "updated_at": utc_now_iso(),
        "items": items,
        "total_cost": round(total_cost, 2),
        "total_market_value": round(total_market_value, 2) if has_market_values else None,
        "total_pnl": round(total_pnl, 2) if total_pnl is not None else None,
    }


@app.websocket("/ws/quotes")
async def quotes_stream(websocket: WebSocket) -> None:
    await websocket.accept()
    try:
        while True:
            symbols = get_portfolio_symbols()
            if symbols:
                try:
                    quotes = await fetch_quotes(symbols)
                except httpx.HTTPError:
                    quotes = {}
            else:
                quotes = {}

            await websocket.send_json(
                {
                    "updated_at": utc_now_iso(),
                    "symbols": symbols,
                    "quotes": quotes,
                }
            )
            await asyncio.sleep(5)
    except Exception:
        await websocket.close()
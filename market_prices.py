"""Shared USD spot quotes and Polymarket round reference prices."""
import asyncio
import json
import logging
import math
import time
from datetime import datetime
from functools import lru_cache

import requests
import websockets

_quotes = {}
_PRODUCTS = {"BTC-USD": "BTC", "ETH-USD": "ETH"}
_MAX_AGE = 15


def spot_price(symbol):
    price, timestamp = _quotes.get(symbol, (0.0, 0.0))
    return price if -5 <= time.time() - timestamp <= _MAX_AGE else 0.0


def _record_quote(symbol, tick):
    price = float(tick["price"])
    timestamp = datetime.fromisoformat(tick["time"].replace("Z", "+00:00")).timestamp()
    if (math.isfinite(price) and price > 0 and timestamp <= time.time() + 5
            and timestamp > _quotes.get(symbol, (0, 0))[1]):
        _quotes[symbol] = (price, timestamp)


async def _stream():
    while True:
        try:
            async with websockets.connect(
                "wss://ws-feed.exchange.coinbase.com", open_timeout=8, close_timeout=2,
                ping_interval=20, ping_timeout=10,
            ) as ws:
                await ws.send(json.dumps({"type": "subscribe", "channels": ["ticker"],
                                          "product_ids": list(_PRODUCTS)}))
                while True:
                    tick = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
                    if tick.get("type") == "error":
                        raise ValueError("ticker subscription rejected")
                    symbol = _PRODUCTS.get(tick.get("product_id"))
                    if symbol and tick.get("type") == "ticker":
                        _record_quote(symbol, tick)
        except Exception as exc:
            logging.warning("Coinbase 行情重连 (%s)", type(exc).__name__)
            await asyncio.sleep(3)


async def _refresh_stale():
    while True:
        await asyncio.sleep(5)
        for product, symbol in _PRODUCTS.items():
            if spot_price(symbol):
                continue
            try:
                response = await asyncio.to_thread(
                    requests.get, f"https://api.exchange.coinbase.com/products/{product}/ticker",
                    timeout=4,
                )
                response.raise_for_status()
                _record_quote(symbol, response.json())
            except (requests.RequestException, KeyError, TypeError, ValueError):
                continue


async def stream_prices():
    await asyncio.gather(_stream(), _refresh_stale())


@lru_cache(maxsize=24)
def _round_reference(slug):
    # Gamma endpoints cache independently and can still show the pre-open event.
    for resource in ("markets", "events"):
        try:
            response = requests.get(f"https://gamma-api.polymarket.com/{resource}/slug/{slug}",
                                    timeout=5)
            response.raise_for_status()
            payload = response.json()
            events = payload.get("events", []) if resource == "markets" else [payload]
            for event in events:
                if event.get("slug") == slug:
                    price = float((event.get("eventMetadata") or {})["priceToBeat"])
                    if math.isfinite(price) and price > 0:
                        return price
        except (requests.RequestException, KeyError, AttributeError, TypeError, ValueError):
            continue
    raise ValueError("Missing round reference")


def price_to_beat(symbol, duration, round_ts):
    """Only cache published prices for the exact market. Retry pending values later."""
    timeframe = {300: "5m", 900: "15m", 3600: "1h"}[duration]
    try:
        return _round_reference(f"{symbol.lower()}-updown-{timeframe}-{round_ts}")
    except ValueError:
        return 0.0

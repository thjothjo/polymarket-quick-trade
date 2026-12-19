#!/usr/bin/env python3
"""
onchain_leaderboard.py — 链上持仓排行榜 (实时 Top 20)

通过扫描 CTF 和 PositionManager 的单笔、批量转账事件重建每个地址的净持仓，
包括 maker + taker + 直接转账，解决 DATA-API 只显示 taker 的问题。

用法:
    python3 onchain_leaderboard.py              # 实时监控当前回合
    python3 onchain_leaderboard.py --once        # 只查一次
    python3 onchain_leaderboard.py --ts 1775757000  # 指定回合时间戳
"""

import json
import os
import sys
import time
import threading
from collections import defaultdict
from datetime import datetime, timezone
from typing import Optional

import requests
from dotenv import load_dotenv
from web3 import Web3

import market_prices

load_dotenv()

# ── 配置 ──────────────────────────────────────────────────────────────────────
CTF_ADDR = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
POSITION_MANAGER_ADDR = "0x006F54F7f9A22e0000CC2AB60031000000ae9fEF"
TRANSFER_SINGLE_TOPIC = Web3.keccak(
    text="TransferSingle(address,address,address,uint256,uint256)"
)
TRANSFER_BATCH_TOPIC = Web3.keccak(
    text="TransferBatch(address,address,address,uint256[],uint256[])"
)
_TRANSFER_SINGLE_HEX = TRANSFER_SINGLE_TOPIC.hex().lower().removeprefix("0x")
_TRANSFER_BATCH_HEX = TRANSFER_BATCH_TOPIC.hex().lower().removeprefix("0x")
ZERO_ADDR = "0x" + "0" * 40
ROUND_DURATION = 300  # 5 分钟

ALCHEMY_KEY = os.getenv("ALCHEMY_KEY", "")
RPC_URL = f"https://polygon-mainnet.g.alchemy.com/v2/{ALCHEMY_KEY}"

# 已跟踪的鲸鱼 (从外部文件加载, 修改文件后下个回合自动生效)
WHALES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tracked_whales_list.txt")
TRACKED_WHALES = set()
# Checksum 处理
TRACKED_WHALES_CS = set()


def reload_tracked_whales():
    """从 tracked_whales_list.txt 重载鲸鱼地址列表 (无需重启)"""
    global TRACKED_WHALES, TRACKED_WHALES_CS
    addrs = set()
    try:
        with open(WHALES_FILE, "r") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if line.startswith("0x") and len(line) >= 42:
                    addrs.add(line[:42])
    except FileNotFoundError:
        print(f"⚠️ 鲸鱼列表文件不存在: {WHALES_FILE}")
        return
    old_count = len(TRACKED_WHALES)
    TRACKED_WHALES = addrs
    try:
        from web3 import Web3
        TRACKED_WHALES_CS = {Web3.to_checksum_address(a) for a in TRACKED_WHALES}
    except Exception:
        TRACKED_WHALES_CS = TRACKED_WHALES.copy()
    new_count = len(TRACKED_WHALES)
    if new_count != old_count:
        print(f"🐋 鲸鱼列表已重载: {old_count} → {new_count} 个地址")

# 用户数据缓存: {addr_lower: {"name": str, "pnl": float|None, "ts": float}}
_user_cache = {}
_PNL_REFRESH_INTERVAL = 86400  # 鲸鱼 PnL 每天刷新一次
CACHE_FILE = os.path.join(os.path.dirname(__file__), "username_cache.json")


def load_username_cache():
    global _user_cache
    try:
        if os.path.exists(CACHE_FILE):
            with open(CACHE_FILE, "r") as f:
                raw = json.load(f)
            for k, v in raw.items():
                if isinstance(v, dict):
                    # 只保留有实际数据的条目
                    if v.get("name") or v.get("pnl") is not None:
                        _user_cache[k] = v
                elif isinstance(v, str) and v:
                    _user_cache[k] = {"name": v, "pnl": None}
    except Exception:
        pass


def save_username_cache():
    try:
        with open(CACHE_FILE, "w") as f:
            json.dump(_user_cache, f, ensure_ascii=False)
    except Exception:
        pass


def _fetch_user_info(addr_lower: str) -> dict:
    """从 Polymarket 获取用户名 + PnL"""
    import re
    info = {"name": "", "pnl": None}

    # 1. userData API → 用户名
    try:
        r = requests.get(
            f"https://polymarket.com/api/profile/userData?address={addr_lower}",
            timeout=5, verify=False,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        if r.status_code == 200:
            data = r.json()
            info["name"] = data.get("name") or data.get("pseudonym") or ""
    except Exception:
        pass

    # 2. profile HTML → PnL
    try:
        r = requests.get(
            f"https://polymarket.com/profile/{addr_lower}",
            timeout=10, verify=False,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        m = re.search(r'"pnl"\s*:\s*(\-?\d+(?:\.\d+)?)', r.text)
        if m:
            info["pnl"] = float(m.group(1))
    except Exception:
        pass

    return info


def get_user_info(addr: str) -> dict:
    """非阻塞: 从缓存读取用户数据, 无缓存则提交队列"""
    addr_lower = addr.lower()
    if addr_lower in _user_cache:
        return _user_cache[addr_lower]
    _user_resolve_queue.add(addr_lower)
    return {"name": "", "pnl": None}


_user_resolve_queue = set()

def _user_resolver_worker():
    """后台线程: 批量解析用户信息 (name + pnl)"""
    while True:
        # 处理新地址
        if _user_resolve_queue:
            addr = _user_resolve_queue.pop()
            if addr not in _user_cache:
                info = _fetch_user_info(addr)
                info["ts"] = time.time()
                _user_cache[addr] = info
            time.sleep(0.3)
            continue

        # 空闲时刷新过期的鲸鱼 PnL
        now = time.time()
        stale = None
        for addr in TRACKED_WHALES_CS:
            a = addr.lower()
            entry = _user_cache.get(a)
            if entry and now - entry.get("ts", 0) > _PNL_REFRESH_INTERVAL:
                stale = a
                break
        if stale:
            info = _fetch_user_info(stale)
            info["ts"] = time.time()
            _user_cache[stale] = info
            time.sleep(0.3)
        else:
            time.sleep(2)


# ── Web3 连接 ──────────────────────────────────────────────────────────────────
def get_w3():
    try:
        from web3.middleware import ExtraDataToPOAMiddleware as POA
    except ImportError:
        try:
            from web3.middleware import geth_poa_middleware as POA
        except ImportError:
            POA = None

    w3 = Web3(Web3.HTTPProvider(RPC_URL, request_kwargs={"timeout": 30}))
    if POA:
        try:
            w3.middleware_onion.inject(POA, layer=0)
        except Exception:
            pass

    # web3.py v7: is_connected() 调用 web3_clientVersion, Alchemy 不支持
    # 改用 eth_blockNumber 实际测试
    try:
        blk = w3.eth.block_number
        print(f"   ✅ RPC 连接正常, 当前区块 {blk}")
    except Exception as e:
        print(f"❌ 无法连接 RPC: {e}")
        sys.exit(1)
    return w3


# ── 获取回合信息 ──────────────────────────────────────────────────────────────
def get_current_round_ts() -> int:
    now = int(time.time())
    return now - (now % ROUND_DURATION)


def get_round_token_ids(round_ts: int, prefix: str = "5m") -> Optional[dict]:
    """获取回合的 UP/DOWN token_id (含重试)
    prefix: "5m", "15m", "1h"
    """
    slug = f"btc-updown-{prefix}-{round_ts}"
    for attempt in range(3):
        try:
            r = requests.get(
                "https://gamma-api.polymarket.com/events",
                params={"slug": slug},
                timeout=20,
            )
            events = r.json()
            if not events or not isinstance(events, list):
                return None

            markets = events[0].get("markets", [])
            if not markets:
                return None

            mkt = markets[0]
            tokens = mkt.get("clobTokenIds", "[]")
            if isinstance(tokens, str):
                tokens = json.loads(tokens)

            outcomes = mkt.get("outcomes", "[]")
            if isinstance(outcomes, str):
                outcomes = json.loads(outcomes)

            result = {}
            for i, outcome in enumerate(outcomes):
                if i < len(tokens):
                    key = outcome.lower()
                    result[key] = tokens[i]

            return result if result else None
        except Exception as e:
            if attempt < 2:
                print(f"   ⚠️ Gamma API 第{attempt+1}次失败: {e}, 重试...")
                time.sleep(3)
            else:
                print(f"❌ 获取回合信息失败 (3次重试): {e}")
                return None


def ts_to_block(w3, ts: int) -> int:
    """粗略估算时间戳对应的区块号 (Polygon ~2s/块)"""
    current_block = w3.eth.block_number
    current_ts = int(time.time())
    blocks_ago = (current_ts - ts) // 2
    estimated = current_block - blocks_ago
    return max(estimated - 10, 0)  # 多往前 10 块确保不漏


# ── 链上事件扫描 ──────────────────────────────────────────────────────────────
def scan_transfers(w3, from_block: int, to_block: int, quiet: bool = False) -> list:
    """扫描 CTF 与 PositionManager 合约的 TransferSingle/TransferBatch 事件 (并发 RPC)"""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    total_blocks = to_block - from_block + 1
    if total_blocks <= 0:
        return []

    BATCH = 5
    WORKERS = 3
    scan_addrs = [
        w3.to_checksum_address(CTF_ADDR),
        w3.to_checksum_address(POSITION_MANAGER_ADDR),
    ]
    scan_topics = [[TRANSFER_SINGLE_TOPIC, TRANSFER_BATCH_TOPIC]]

    # 构建批次列表
    batches = []
    for start in range(from_block, to_block + 1, BATCH):
        end = min(start + BATCH - 1, to_block)
        batches.append((start, end))

    all_logs = [None] * len(batches)  # 保持顺序
    done_count = [0]

    def _fetch_batch(idx, start, end):
        try:
            logs = w3.eth.get_logs({
                "address": scan_addrs,
                "topics": scan_topics,
                "fromBlock": start,
                "toBlock": end,
            })
            return idx, logs
        except Exception as e:
            # 逐块重试
            result = []
            err_count = 0
            for b in range(start, end + 1):
                try:
                    logs = w3.eth.get_logs({
                        "address": scan_addrs,
                        "topics": scan_topics,
                        "fromBlock": b,
                        "toBlock": b,
                    })
                    result.extend(logs)
                except Exception:
                    err_count += 1
            if err_count > 0 and not quiet:
                print(f"\n   ⚠️ 批次 {start}-{end} 重试, {err_count}/{end-start+1} 块失败", flush=True)
            return idx, result

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = {pool.submit(_fetch_batch, i, s, e): i for i, (s, e) in enumerate(batches)}
        for future in as_completed(futures):
            idx, logs = future.result()
            all_logs[idx] = logs
            done_count[0] += 1
            if not quiet and total_blocks > 30:
                done_blocks = min(done_count[0] * BATCH, total_blocks)
                total_logs = sum(len(l) for l in all_logs if l)
                print(f"\r   扫描进度: {done_blocks}/{total_blocks} 块, {total_logs} 条事件", end="", flush=True)

    if not quiet and total_blocks > 30:
        print()  # 换行

    # 展平 (保持区块顺序)
    result = []
    for batch_logs in all_logs:
        if batch_logs:
            result.extend(batch_logs)
    return result


def build_balances(logs: list, target_token_ids: set, w3):
    """
    从 TransferSingle/TransferBatch 事件构建余额表
    返回: (balances, block_map)
        balances:  {token_id: {address: shares}}
        block_map: {token_id: {address: [block_numbers...]}}
    """
    from eth_abi import decode as abi_decode
    balances = defaultdict(lambda: defaultdict(float))
    block_map = defaultdict(lambda: defaultdict(list))
    _cs_cache = {}  # checksum 缓存

    def _checksum(hex40: str) -> str:
        if hex40 not in _cs_cache:
            _cs_cache[hex40] = w3.to_checksum_address("0x" + hex40)
        return _cs_cache[hex40]

    for log_entry in logs:
        topics = log_entry["topics"]
        if len(topics) < 4:
            continue
        topic0 = (topics[0].hex() if hasattr(topics[0], "hex") else str(topics[0])).lower().removeprefix("0x")

        data = log_entry["data"]
        if isinstance(data, str):
            data = bytes.fromhex(data.removeprefix("0x"))
        elif hasattr(data, "hex"):
            data = bytes(data)

        if topic0 == _TRANSFER_SINGLE_HEX:
            if len(data) < 64:
                continue
            pairs = ((str(int.from_bytes(data[:32], "big")), int.from_bytes(data[32:64], "big") / 1e6),)
        elif topic0 == _TRANSFER_BATCH_HEX:
            try:
                ids, values = abi_decode(["uint256[]", "uint256[]"], data)
            except Exception:
                continue
            pairs = tuple((str(tid), val / 1e6) for tid, val in zip(ids, values))
        else:
            continue

        block_num = log_entry["blockNumber"]
        from_hex = (topics[2].hex() if hasattr(topics[2], "hex") else str(topics[2]))[-40:]
        to_hex = (topics[3].hex() if hasattr(topics[3], "hex") else str(topics[3]))[-40:]
        from_addr = _checksum(from_hex)
        to_addr = _checksum(to_hex)

        for token_id, shares in pairs:
            if token_id not in target_token_ids:
                continue
            if from_addr != ZERO_ADDR:
                balances[token_id][from_addr] -= shares
            if to_addr != ZERO_ADDR:
                balances[token_id][to_addr] += shares
                block_map[token_id][to_addr].append(block_num)

    return balances, block_map


# ── 显示排行 ──────────────────────────────────────────────────────────────────
import unicodedata

# 4连胜名单
_STREAK_LIST_FILE = os.path.join(os.path.dirname(__file__), "持仓", "4轮连胜down.txt")
_streak_list = set()
if os.path.exists(_STREAK_LIST_FILE):
    with open(_STREAK_LIST_FILE) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line.startswith("0x") and len(_line) == 42:
                _streak_list.add(Web3.to_checksum_address(_line))

def _display_width(s: str) -> int:
    """计算字符串在终端中的实际显示宽度 (emoji/中文占2格)"""
    w = 0
    for ch in s:
        if unicodedata.east_asian_width(ch) in ('W', 'F'):
            w += 2
        elif ord(ch) >= 0x1F000:
            w += 2
        else:
            w += 1
    return w


def _pad(s: str, width: int) -> str:
    """按终端显示宽度填充空格对齐"""
    return s + " " * max(0, width - _display_width(s))


# ANSI 颜色
_GREEN = "\033[32m"
_RED = "\033[31m"
_RESET = "\033[0m"

def format_entry(rank: int, addr: str, shares: float, pct: float, hedged: bool = False, hot_streak: bool = False) -> str:
    """格式化单条排名 (含用户名 + PnL 颜色, 仅鲸鱼)"""
    is_whale = addr in TRACKED_WHALES_CS
    whale_tag = "🐋" if is_whale else "  "
    hedge_tag = "⚖️" if hedged else "  "
    streak_tag = "🔥" if hot_streak else ""

    extra = ""
    if is_whale:
        info = get_user_info(addr)
        name = info.get("name", "")
        pnl = info.get("pnl")

        # 用户名
        name_str = f"({name})" if name else ""
        if len(name_str) > 28:
            name_str = f"({name[:25]}..)"

        # PnL 带颜色
        pnl_str = ""
        if pnl is not None:
            pnl_val = f"${pnl:+,.0f}"
            if pnl > 1000:
                pnl_str = f"{_GREEN}{pnl_val}{_RESET}"
            elif pnl < 0:
                pnl_str = f"{_RED}{pnl_val}{_RESET}"
            else:
                pnl_str = pnl_val

        extra_parts = " ".join(filter(None, [name_str, pnl_str]))
        if extra_parts:
            extra = " " + extra_parts

    tag = f"{whale_tag}{hedge_tag}"
    line = f"{rank:>2}. {addr} {shares:>8,.0f}股 ({pct:>5.1f}%) {tag}{extra}{streak_tag}"
    if hot_streak:
        line = f"{_RED}{line}{_RESET}"
    return line


def net_positions(balances: dict, token_ids: dict):
    """
    对两边都持仓的地址进行净额计算:
    - 8000 UP + 6000 DOWN → 显示 2000 UP, 标记为 ⚖️
    返回: (up_list, down_list, hedged_addrs)
        up_list/down_list: [(addr, net_shares), ...]
        hedged_addrs: set of addresses that had positions on both sides
    """
    up_tid = token_ids.get("up")
    dn_tid = token_ids.get("down")

    up_raw = {a: s for a, s in balances.get(up_tid, {}).items() if s > 0.5} if up_tid else {}
    dn_raw = {a: s for a, s in balances.get(dn_tid, {}).items() if s > 0.5} if dn_tid else {}

    # 找出两边都有仓位的地址
    both = set(up_raw.keys()) & set(dn_raw.keys())
    hedged_addrs = set()

    up_net = {}
    dn_net = {}

    # 处理只有一边的
    for addr, shares in up_raw.items():
        if addr not in both:
            up_net[addr] = shares
    for addr, shares in dn_raw.items():
        if addr not in both:
            dn_net[addr] = shares

    # 处理两边都有的 → 净额
    for addr in both:
        u = up_raw[addr]
        d = dn_raw[addr]
        net = u - d
        hedged_addrs.add(addr)
        if net > 0.5:
            up_net[addr] = net
        elif net < -0.5:
            dn_net[addr] = abs(net)
        # net ≈ 0 → 完全对冲, 两边都不显示

    up_list = sorted(up_net.items(), key=lambda x: -x[1])
    dn_list = sorted(dn_net.items(), key=lambda x: -x[1])

    return up_list, dn_list, hedged_addrs


# ── BTC 价格获取 ─────────────────────────────────────────────────────────────
def _robust_get_json(session, url, timeout=5, headers=None) -> dict:
    """
    发送 GET 请求并解析为 JSON。
    首先尝试使用 session.get，若失败或遭遇非 200 状态码，
    则自动 fallback 使用系统 curl 命令抓取以绕过 Cloudflare WAF 拦截。
    """
    try:
        r = session.get(url, timeout=timeout, verify=False, headers=headers)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass

    # Fallback: 使用系统 curl
    import subprocess, json
    try:
        headers_list = []
        if headers:
            for k, v in headers.items():
                headers_list.extend(["-H", f"{k}: {v}"])
        cmd = ["curl", "-s"] + headers_list + [url]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if res.returncode == 0:
            return json.loads(res.stdout.strip())
    except Exception:
        pass
    return None


_btc_prices = {"strike": 0.0, "round_ts": 0,
               "up_price": 0.0, "down_price": 0.0, "token_ids": {},
               "strike_15m": 0.0, "strike_1h": 0.0}
_btc_price_lock = threading.Lock()


def _btc_price_ws_worker():
    """Run spot quotes, round references and order books independently."""
    import asyncio, json as _json
    ws_kwargs = dict(ping_interval=20, ping_timeout=10, close_timeout=5)

    async def _poll_strikes():
        while True:
            with _btc_price_lock:
                round_ts = _btc_prices["round_ts"]
            if round_ts:
                for key, duration in (("strike", 300), ("strike_15m", 900), ("strike_1h", 3600)):
                    start = round_ts // duration * duration
                    with _btc_price_lock:
                        if _btc_prices[key] > 0:
                            continue
                    price = await asyncio.to_thread(market_prices.price_to_beat, "BTC", duration, start)
                    with _btc_price_lock:
                        if _btc_prices["round_ts"] // duration * duration == start:
                            _btc_prices[key] = price
            await asyncio.sleep(3)

    async def _run_clob():
        """CLOB Market WS: 订阅 UP/DOWN 价格变动"""
        import websockets
        while True:
            try:
                with _btc_price_lock:
                    tids = _btc_prices["token_ids"]
                asset_ids = [v for v in tids.values() if v]
                if not asset_ids:
                    await asyncio.sleep(2)
                    continue

                subscribed_tids = set(asset_ids)

                async with websockets.connect(
                    "wss://ws-subscriptions-clob.polymarket.com/ws/market",
                    **ws_kwargs,
                ) as ws:
                    sub = {"assets_ids": asset_ids, "type": "market"}
                    await ws.send(_json.dumps(sub))

                    async for raw in ws:
                        if not raw or not raw.strip():
                            continue
                        try:
                            data = _json.loads(raw)
                        except ValueError:
                            continue

                        # 统一处理: list(初始快照) 或 dict(后续事件)
                        events = data if isinstance(data, list) else [data]
                        with _btc_price_lock:
                            cur_tids = _btc_prices["token_ids"]

                        for item in events:
                            if not isinstance(item, dict):
                                continue
                            evt = item.get("event_type", "")
                            aid = item.get("asset_id", "")

                            if evt == "book":
                                # 初始快照: 取 best bid 作为初始价
                                bids = item.get("bids", [])
                                if bids:
                                    best = max(bids, key=lambda b: float(b.get("price", 0)))
                                    price = float(best.get("price", 0))
                                    if price > 0:
                                        if aid == cur_tids.get("up"):
                                            with _btc_price_lock:
                                                _btc_prices["up_price"] = price
                                        elif aid == cur_tids.get("down"):
                                            with _btc_price_lock:
                                                _btc_prices["down_price"] = price

                            elif evt == "price_change":
                                for pc in item.get("price_changes", []):
                                    pc_aid = pc.get("asset_id", "")
                                    # 用 best_bid (盘口最优买价) 而非 price (挂单价)
                                    best_bid = float(pc.get("best_bid", 0))
                                    if best_bid > 0:
                                        if pc_aid == cur_tids.get("up"):
                                            with _btc_price_lock:
                                                _btc_prices["up_price"] = best_bid
                                        elif pc_aid == cur_tids.get("down"):
                                            with _btc_price_lock:
                                                _btc_prices["down_price"] = best_bid

                        # 检查 token 是否变了 (新回合) → 断开重连新 token
                        with _btc_price_lock:
                            new_tids = set(_btc_prices["token_ids"].values())
                        if new_tids != subscribed_tids:
                            break  # 退出重连

            except Exception:
                pass
            await asyncio.sleep(2)

    async def _poll_clob_prices():
        """REST 轮询 UP/DOWN 最优价 (兜底, 防 WS 不推送)"""
        import aiohttp
        while True:
            try:
                with _btc_price_lock:
                    tids = dict(_btc_prices["token_ids"])
                if not tids:
                    await asyncio.sleep(3)
                    continue

                async with aiohttp.ClientSession() as session:
                    for side, tid in tids.items():
                        if not tid:
                            continue
                        try:
                            url = f"https://clob.polymarket.com/book?token_id={tid}"
                            async with session.get(url, timeout=aiohttp.ClientTimeout(total=5), ssl=False) as resp:
                                if resp.status == 200:
                                    book = await resp.json(content_type=None)
                                    bids = book.get("bids", [])
                                    if bids:
                                        best = max(bids, key=lambda b: float(b.get("price", 0)))
                                        price = float(best.get("price", 0))
                                        if price > 0:
                                            key = f"{side}_price"
                                            with _btc_price_lock:
                                                _btc_prices[key] = price
                        except Exception:
                            pass
            except Exception:
                pass
            await asyncio.sleep(3)

    async def _run_all():
        await asyncio.gather(market_prices.stream_prices(), _poll_strikes(), _run_clob(), _poll_clob_prices())

    asyncio.run(_run_all())

def start_btc_price_feed():
    """启动 BTC 实时价格 WebSocket 后台线程"""
    t = threading.Thread(target=_btc_price_ws_worker, daemon=True)
    t.start()

def set_price_round(round_ts: int, token_ids: dict = None):
    """设置当前回合时间和 token_ids (供价格线程使用)"""
    with _btc_price_lock:
        if _btc_prices["round_ts"] != round_ts:
            for key, duration in (("strike", 300), ("strike_15m", 900), ("strike_1h", 3600)):
                if _btc_prices["round_ts"] // duration != round_ts // duration:
                    _btc_prices[key] = 0.0
            _btc_prices["round_ts"] = round_ts
            _btc_prices["up_price"] = 0.0
            _btc_prices["down_price"] = 0.0
        if token_ids:
            _btc_prices["token_ids"] = dict(token_ids)

def get_btc_prices() -> tuple:
    """返回 (锚定价, 当前价)"""
    with _btc_price_lock:
        return _btc_prices["strike"], market_prices.spot_price("BTC")

_PRICE_LINE_NUM = 3  # 价格行在终端中的行号 (清屏后)
_PRICE_LINE_W = 163  # 行宽度

def _format_price_line() -> str:
    """生成价格行文本"""
    strike, btc_price = get_btc_prices()
    with _btc_price_lock:
        up_p = _btc_prices["up_price"]
        dn_p = _btc_prices["down_price"]
        s15 = _btc_prices["strike_15m"]
        s1h = _btc_prices["strike_1h"]
    if strike <= 0 and btc_price <= 0:
        return ""
    parts = []
    # 现价
    if btc_price > 0:
        parts.append(f"💰 Coinbase 现价: ${btc_price:,.2f}")
    # 三个锚定价 + 各自差值
    def _strike_part(label, s):
        if s <= 0:
            return None
        if btc_price > 0:
            d = btc_price - s
            arrow = "🟢" if d > 0 else "🔴" if d < 0 else "⚪"
            return f"📌{label}: ${s:,.2f} ({arrow}{d:+,.2f})"
        return f"📌{label}: ${s:,.2f}"
    for label, sv in [("5m", strike), ("15m", s15), ("1h", s1h)]:
        p = _strike_part(label, sv)
        if p:
            parts.append(p)
    # UP/DN 价格
    if up_p > 0 or dn_p > 0:
        up_c = int(up_p * 100) if up_p > 0 else "--"
        dn_c = int(dn_p * 100) if dn_p > 0 else "--"
        parts.append(f"UP {up_c}¢ / DN {dn_c}¢")
    return f"  {'  |  '.join(parts)}"

def _update_price_line():
    """用 ANSI 转义原地刷新价格行 (不重绘整个屏幕)"""
    line = _format_price_line()
    if not line:
        return
    # \033[s = 保存光标  \033[{row};1H = 移动到第 row 行第 1 列  \033[2K = 清除整行  \033[u = 恢复光标
    import sys
    sys.stdout.write(f"\033[s\033[{_PRICE_LINE_NUM};1H\033[2K{line}\033[u")
    sys.stdout.flush()


def display_leaderboard(
    balances: dict, token_ids: dict, round_ts: int, round_end: int, scan_block: int,
):
    """终端显示排行榜 — UP/DOWN 左右并排, 净额显示"""
    now = int(time.time())
    remaining = max(0, round_end - now)
    round_time = datetime.fromtimestamp(round_ts).strftime("%H:%M:%S")

    # 净额计算
    up_ranked, dn_ranked, hedged_addrs = net_positions(balances, token_ids)
    up_total = sum(s for _, s in up_ranked)
    dn_total = sum(s for _, s in dn_ranked)

    # 列宽 — 分割线固定在第 COL+1 列
    COL = 80
    DIV_COL = COL + 1  # │ 的绝对列位置
    DIV = " │ "
    W = COL * 2 + len(DIV)

    # ANSI 光标定位: 移动到第 N 列
    def goto(col):
        return f"\033[{col}G"

    def print_row(left, right):
        """打印一行: left 内容 + 光标跳到固定列 + │ + right 内容"""
        print(f"{left}{goto(DIV_COL)}{DIV}{right}")

    # 清屏 + 清滚动缓冲区 (ANSI, 无需 fork 子进程)
    sys.stdout.write("\033[2J\033[3J\033[H")
    sys.stdout.flush()

    print("═" * W)
    header = f"  🏆 BTC 5m 链上持仓排行榜  |  回合 {round_time}  |  剩余 {remaining}s  |  区块 {scan_block}  |  📡 链上 maker+taker"
    print(header)
    # BTC 价格行 (Coinbase USD 现货)
    price_line = _format_price_line()
    if price_line:
        print(price_line)
    else:
        print("  ⏳ 等待价格数据...")
    if hedged_addrs:
        print(f"  ⚖️ = 两边持仓已净额合并 ({len(hedged_addrs)} 个做市商)")
    # 上轮赢家在本轮的方向统计
    if _last_round_winners:
        up_addrs_set = {a for a, _ in up_ranked}
        dn_addrs_set = {a for a, _ in dn_ranked}
        up_dict = dict(up_ranked)
        dn_dict = dict(dn_ranked)
        w_up_n, w_dn_n = 0, 0
        w_up_s, w_dn_s = 0.0, 0.0
        for addr in _last_round_winners:
            if addr in up_addrs_set:
                w_up_n += 1
                w_up_s += up_dict[addr]
            if addr in dn_addrs_set:
                w_dn_n += 1
                w_dn_s += dn_dict[addr]
        net_s = abs(w_up_s - w_dn_s)
        net_dir = "UP" if w_up_s > w_dn_s else "DN" if w_dn_s > w_up_s else "--"
        arrow = "🟢" if net_dir == "UP" else "🔴" if net_dir == "DN" else "⚪"
        side_label = _last_round_winner_side.upper() if _last_round_winner_side else "?"
        total_w = len(_last_round_winners)
        present = w_up_n + w_dn_n
        print(f"  🏅 上轮{side_label}赢家 {total_w}人 | 本轮: {w_up_n}人UP({w_up_s:,.0f}股) vs {w_dn_n}人DN({w_dn_s:,.0f}股) | {arrow} 净{net_dir} {net_s:,.0f}股")
    # 4连胜名单方向统计
    if _streak_list:
        up_addrs_sl = {a for a, _ in up_ranked}
        dn_addrs_sl = {a for a, _ in dn_ranked}
        sl_up = len(_streak_list & up_addrs_sl)
        sl_dn = len(_streak_list & dn_addrs_sl)
        sl_arrow = "🟢" if sl_up > sl_dn else "🔴" if sl_dn > sl_up else "⚪"
        print(f"  📊 4连胜名单 {len(_streak_list)}人 | 本轮: {sl_up}人UP vs {sl_dn}人DN | {sl_arrow}")
    print("═" * W)

    # 列标题 (含三连胜人数)
    up_addrs = {a for a, _ in up_ranked}
    dn_addrs = {a for a, _ in dn_ranked}
    streak_up = len(_streak_3_addrs & up_addrs)
    streak_dn = len(_streak_3_addrs & dn_addrs)
    up_streak_str = f"  🔥{streak_up}" if streak_up else ""
    dn_streak_str = f"  🔥{streak_dn}" if streak_dn else ""
    up_hdr = f"  🟢 UP (涨)  {len(up_ranked)}人  净总计 {up_total:,.0f}股{up_streak_str}"
    dn_hdr = f"  🔴 DOWN (跌)  {len(dn_ranked)}人  净总计 {dn_total:,.0f}股{dn_streak_str}"
    print_row(up_hdr, dn_hdr)
    print(f"{'─' * COL}{DIV}{'─' * COL}")

    # 逐行输出 (同排名对齐)
    max_rows = max(len(up_ranked[:100]), len(dn_ranked[:100]))
    for i in range(max_rows):
        # 左列 (UP)
        if i < len(up_ranked) and i < 100:
            addr, shares = up_ranked[i]
            pct = shares / up_total * 100 if up_total > 0 else 0
            left = format_entry(i + 1, addr, shares, pct, addr in hedged_addrs, addr in _streak_3_addrs)
        else:
            left = ""

        # 右列 (DOWN)
        if i < len(dn_ranked) and i < 100:
            addr, shares = dn_ranked[i]
            pct = shares / dn_total * 100 if dn_total > 0 else 0
            right = format_entry(i + 1, addr, shares, pct, addr in hedged_addrs, addr in _streak_3_addrs)
        else:
            right = ""

        print_row(left, right)

    print(f"{'─' * COL}{DIV}{'─' * COL}")
    print(f"  🔄 {datetime.now().strftime('%H:%M:%S')} 更新  |  Ctrl+C 退出")
    print()

    # ── 推送到 Web 前端 ──
    try:
        import quick_trade
        def _entry(addr, shares, hedged, streak):
            info = get_user_info(addr)
            return {
                "addr": addr,
                "shares": round(shares, 1),
                "whale": addr in TRACKED_WHALES_CS,
                "hedged": hedged,
                "streak": streak,
                "name": info.get("name", ""),
                "pnl": info.get("pnl"),
            }
        lb_data = {
            "up": [_entry(a, s, a in hedged_addrs, a in _streak_3_addrs) for a, s in up_ranked[:100]],
            "down": [_entry(a, s, a in hedged_addrs, a in _streak_3_addrs) for a, s in dn_ranked[:100]],
            "up_total": round(up_total, 0),
            "dn_total": round(dn_total, 0),
            "up_count": len(up_ranked),
            "dn_count": len(dn_ranked),
            "hedged_count": len(hedged_addrs),
            "scan_block": scan_block,
            "streak_up": len(_streak_3_addrs & {a for a, _ in up_ranked}),
            "streak_dn": len(_streak_3_addrs & {a for a, _ in dn_ranked}),
        }
        # 上轮赢家统计
        if _last_round_winners:
            up_dict_lb = dict(up_ranked)
            dn_dict_lb = dict(dn_ranked)
            w_up_n_lb = sum(1 for a in _last_round_winners if a in up_dict_lb)
            w_dn_n_lb = sum(1 for a in _last_round_winners if a in dn_dict_lb)
            w_up_s_lb = sum(up_dict_lb.get(a, 0) for a in _last_round_winners)
            w_dn_s_lb = sum(dn_dict_lb.get(a, 0) for a in _last_round_winners)
            lb_data["winners"] = {
                "side": _last_round_winner_side,
                "total": len(_last_round_winners),
                "up_n": w_up_n_lb, "dn_n": w_dn_n_lb,
                "up_s": round(w_up_s_lb, 0), "dn_s": round(w_dn_s_lb, 0),
            }
        # 4连胜统计
        if _streak_list:
            sl_up_lb = len(_streak_list & {a for a, _ in up_ranked})
            sl_dn_lb = len(_streak_list & {a for a, _ in dn_ranked})
            lb_data["streak4"] = {"total": len(_streak_list), "up": sl_up_lb, "dn": sl_dn_lb}
        with quick_trade.state_lock:
            quick_trade.state["leaderboard"] = lb_data

        # ── 15m / 1h 排行榜 ──
        for tf_key in ("15m", "1h"):
            tf_tids = quick_trade.state.get(f"_lb_tids_{tf_key}")
            if not tf_tids:
                continue
            tf_up, tf_dn, tf_hedged = net_positions(balances, tf_tids)
            tf_up_total = sum(s for _, s in tf_up)
            tf_dn_total = sum(s for _, s in tf_dn)
            tf_data = {
                "up": [_entry(a, s, a in tf_hedged, False) for a, s in tf_up[:100]],
                "down": [_entry(a, s, a in tf_hedged, False) for a, s in tf_dn[:100]],
                "up_total": round(tf_up_total, 0),
                "dn_total": round(tf_dn_total, 0),
                "up_count": len(tf_up),
                "dn_count": len(tf_dn),
                "hedged_count": len(tf_hedged),
                "scan_block": scan_block,
            }
            quick_trade.state[f"leaderboard_{tf_key}"] = tf_data
    except Exception:
        pass



# ── 上轮赢家跟踪 ──────────────────────────────────────────────────────────────
SAVE_DIR = os.path.join(os.path.dirname(__file__), "持仓")
_last_round_winners = {}  # {addr: net_shares}  上轮赢家地址及净持仓
_last_round_winner_side = ""  # "up" or "down"
_streak_3_addrs = set()  # 连续3轮获胜的地址

def load_last_round_winners():
    """从持仓目录读取最新 CSV, 提取赢家地址 + 计算三连胜"""
    global _last_round_winners, _last_round_winner_side, _streak_3_addrs
    import glob, re, csv as csv_mod
    csv_files = sorted(glob.glob(os.path.join(SAVE_DIR, "*-blocks.csv")))
    if not csv_files:
        return

    # 最新一轮赢家
    latest = csv_files[-1]
    fname = os.path.basename(latest)
    m = re.match(r"\d{4}-\d{4}-(up|down)-blocks\.csv", fname)
    if not m:
        return
    winner = m.group(1)
    winners = {}
    with open(latest, encoding="utf-8") as f:
        reader = csv_mod.DictReader(f)
        for row in reader:
            if row["方向"] == winner:
                winners[row["地址"]] = float(row["持仓"])
    _last_round_winners = winners
    _last_round_winner_side = winner

    # 三连胜: 最近3个CSV的赢家交集
    _streak_3_addrs = set()
    if len(csv_files) >= 3:
        winner_sets = []
        for cf in csv_files[-3:]:
            fn = os.path.basename(cf)
            m2 = re.match(r"\d{4}-\d{4}-(up|down)-blocks\.csv", fn)
            if not m2:
                winner_sets = []
                break
            w_side = m2.group(1)
            addrs = set()
            with open(cf, encoding="utf-8") as f:
                reader = csv_mod.DictReader(f)
                for row in reader:
                    if row["方向"] == w_side:
                        addrs.add(row["地址"])
            winner_sets.append(addrs)
        if len(winner_sets) == 3:
            _streak_3_addrs = winner_sets[0] & winner_sets[1] & winner_sets[2]

# ── 回合结算 + 保存 ──────────────────────────────────────────────────────────
_save_status = ""  # 用于在看板底部显示保存状态


def get_round_winner(round_ts: int, timeout: int = 120) -> str:
    """通过 crypto-price API 快速判断赢家 (通常 <10s)
    原理: 拿到 strike 价和结算价，比较大小即可判断 UP/DOWN"""
    global _save_status
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    session = requests.Session()
    adapter = requests.adapters.HTTPAdapter(max_retries=3)
    session.mount("https://", adapter)

    round_end = round_ts + ROUND_DURATION
    deadline = time.time() + timeout
    attempt = 0

    # 先等回合实际结束
    now = time.time()
    if now < round_end + 5:
        wait = round_end + 5 - now
        _save_status = f"⏳ 等待回合 {datetime.fromtimestamp(round_ts).strftime('%H:%M')} 结束 ({wait:.0f}s)"
        time.sleep(max(0, wait))

    # 1. 获取 strike (本回合开盘价)
    from datetime import timezone as tz
    start_iso = datetime.fromtimestamp(round_ts, tz=tz.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = datetime.fromtimestamp(round_end, tz=tz.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    strike = 0.0
    while time.time() < deadline and strike <= 0:
        attempt += 1
        try:
            url = f"https://polymarket.com/api/crypto/crypto-price?symbol=BTC&eventStartTime={start_iso}&variant=fiveminute&endDate={end_iso}"
            data = _robust_get_json(session, url, timeout=10, headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"
            })
            if data:
                strike = float(data.get("openPrice") or 0)
        except Exception:
            pass
        if strike <= 0:
            _save_status = f"⏳ 获取 strike 第{attempt}次..."
            time.sleep(2)

    if strike <= 0:
        _save_status = f"❌ 无法获取 strike，回退到 Gamma API"
        return _get_round_winner_gamma(round_ts, timeout=180)

    # 2. 获取结算价 (下一回合的 strike 就是本回合的结算价)
    next_start_iso = datetime.fromtimestamp(round_end, tz=tz.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    next_end_iso = datetime.fromtimestamp(round_end + ROUND_DURATION, tz=tz.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    resolution = 0.0
    while time.time() < deadline and resolution <= 0:
        attempt += 1
        try:
            url = f"https://polymarket.com/api/crypto/crypto-price?symbol=BTC&eventStartTime={next_start_iso}&variant=fiveminute&endDate={next_end_iso}"
            data = _robust_get_json(session, url, timeout=10, headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"
            })
            if data:
                resolution = float(data.get("openPrice") or 0)
        except Exception:
            pass
        if resolution <= 0:
            _save_status = f"⏳ 等待结算价 (strike=${strike:.2f})..."
            time.sleep(3)

    if resolution <= 0:
        _save_status = f"❌ 无法获取结算价，回退到 Gamma API"
        return _get_round_winner_gamma(round_ts, timeout=180)

    # 3. 判断赢家
    winner = "up" if resolution > strike else "down"
    _save_status = f"📊 strike=${strike:.2f} → ${resolution:.2f} → {winner.upper()}"
    return winner


def _get_round_winner_gamma(round_ts: int, timeout: int = 180) -> str:
    """回退: 通过 Gamma API 获取赢家 (慢, 需要 2-3 分钟)"""
    global _save_status
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    session = requests.Session()
    adapter = requests.adapters.HTTPAdapter(max_retries=3)
    session.mount("https://", adapter)

    slug = f"btc-updown-5m-{round_ts}"
    deadline = time.time() + timeout
    attempt = 0

    while time.time() < deadline:
        attempt += 1
        try:
            r = session.get(
                "https://gamma-api.polymarket.com/events",
                params={"slug": slug}, timeout=15,
                verify=False,
            )
            events = r.json()
            if events and isinstance(events, list):
                mkt = events[0].get("markets", [{}])[0]
                prices = mkt.get("outcomePrices", "")
                if isinstance(prices, str):
                    try:
                        prices = json.loads(prices)
                    except Exception:
                        prices = []
                outcomes = mkt.get("outcomes", [])
                if isinstance(outcomes, str):
                    outcomes = json.loads(outcomes)
                for i, p in enumerate(prices):
                    if float(p) > 0.9 and i < len(outcomes):
                        return outcomes[i].lower()
        except Exception:
            pass
        _save_status = f"⏳ Gamma回退: 等待结算 (第{attempt}次)..."
        time.sleep(5)

    return "unknown"


def save_round_file(round_ts: int, balances_snapshot: dict, token_ids: dict, block_map: dict = None):
    """后台线程: 等待结算 → 保存持仓 + 区块信息"""
    global _save_status

    round_time = datetime.fromtimestamp(round_ts)
    _save_status = f"⏳ 等待回合 {round_time.strftime('%H:%M')} 结算..."

    # 1. 等待赢家
    winner = get_round_winner(round_ts)

    # 2. 生成文件名: 0411-1855-up.txt
    fname = f"{round_time.strftime('%m%d-%H%M')}-{winner}.txt"
    fpath = os.path.join(SAVE_DIR, fname)
    os.makedirs(SAVE_DIR, exist_ok=True)

    # 3. 净额计算
    up_ranked, dn_ranked, hedged_addrs = net_positions(balances_snapshot, token_ids)
    up_total = sum(s for _, s in up_ranked)
    dn_total = sum(s for _, s in dn_ranked)

    # 获取 token_id → side 映射
    tid_to_side = {}
    for side, tid in token_ids.items():
        tid_to_side[tid] = side

    # 合并所有 token 的 block_map: addr -> {side: [blocks]}
    addr_blocks = defaultdict(lambda: defaultdict(list))
    if block_map:
        for tid, addr_map in block_map.items():
            side = tid_to_side.get(tid, "?")
            for addr, blocks in addr_map.items():
                addr_blocks[addr.lower()][side].extend(blocks)

    # 4. 写 txt (同终端显示格式, 全部持仓 + 区块列)
    COL = 105
    DIV = " │ "

    lines = []
    lines.append("═" * (COL * 2 + len(DIV)))
    lines.append(f"  🏆 BTC 5m 链上持仓  |  回合 {round_time.strftime('%H:%M:%S')}  |  赢家: {winner.upper()}  |  📡 链上 maker+taker")
    if hedged_addrs:
        lines.append(f"  ⚖️ = 两边持仓已净额合并 ({len(hedged_addrs)} 个做市商)")
    # 上轮赢家在本轮的方向统计
    if _last_round_winners:
        up_addrs_set = {a for a, _ in up_ranked}
        dn_addrs_set = {a for a, _ in dn_ranked}
        up_dict = dict(up_ranked)
        dn_dict = dict(dn_ranked)
        w_up_n, w_dn_n = 0, 0
        w_up_s, w_dn_s = 0.0, 0.0
        for addr in _last_round_winners:
            if addr in up_addrs_set:
                w_up_n += 1
                w_up_s += up_dict[addr]
            if addr in dn_addrs_set:
                w_dn_n += 1
                w_dn_s += dn_dict[addr]
        net_s = abs(w_up_s - w_dn_s)
        net_dir = "UP" if w_up_s > w_dn_s else "DN" if w_dn_s > w_up_s else "--"
        arrow = "🟢" if net_dir == "UP" else "🔴" if net_dir == "DN" else "⚪"
        side_label = _last_round_winner_side.upper() if _last_round_winner_side else "?"
        total_w = len(_last_round_winners)
        lines.append(f"  🏅 上轮{side_label}赢家 {total_w}人 | 本轮: {w_up_n}人UP({w_up_s:,.0f}股) vs {w_dn_n}人DN({w_dn_s:,.0f}股) | {arrow} 净{net_dir} {net_s:,.0f}股")
    # 4连胜名单方向统计
    if _streak_list:
        up_addrs_sl = {a for a, _ in up_ranked}
        dn_addrs_sl = {a for a, _ in dn_ranked}
        sl_up = len(_streak_list & up_addrs_sl)
        sl_dn = len(_streak_list & dn_addrs_sl)
        sl_arrow = "🟢" if sl_up > sl_dn else "🔴" if sl_dn > sl_up else "⚪"
        lines.append(f"  📊 4连胜名单 {len(_streak_list)}人 | 本轮: {sl_up}人UP vs {sl_dn}人DN | {sl_arrow}")
    lines.append("═" * (COL * 2 + len(DIV)))

    up_hdr = f"  🟢 UP (涨)  {len(up_ranked)}人  净总计 {up_total:,.0f}股"
    dn_hdr = f"  🔴 DOWN (跌)  {len(dn_ranked)}人  净总计 {dn_total:,.0f}股"
    lines.append(f"{up_hdr:<{COL}}{DIV}{dn_hdr:<{COL}}")
    lines.append(f"{'─' * COL}{DIV}{'─' * COL}")

    max_rows = max(len(up_ranked), len(dn_ranked))
    for i in range(max_rows):
        if i < len(up_ranked):
            addr, shares = up_ranked[i]
            pct = shares / up_total * 100 if up_total > 0 else 0
            left = format_entry(i + 1, addr, shares, pct, addr in hedged_addrs)
        else:
            left = ""

        if i < len(dn_ranked):
            addr, shares = dn_ranked[i]
            pct = shares / dn_total * 100 if dn_total > 0 else 0
            right = format_entry(i + 1, addr, shares, pct, addr in hedged_addrs)
        else:
            right = ""

        lines.append(f"{left:<{COL}}{DIV}{right}")

    lines.append(f"{'─' * COL}{DIV}{'─' * COL}")

    with open(fpath, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    # 5. 写区块信息 CSV (用于小号聚类分析)
    if block_map:
        csv_name = f"{round_time.strftime('%m%d-%H%M')}-{winner}-blocks.csv"
        csv_path = os.path.join(SAVE_DIR, csv_name)

        # 合并排名信息
        all_addrs = {}
        for side_list, side_name in [(up_ranked, "up"), (dn_ranked, "down")]:
            for rank, (addr, shares) in enumerate(side_list, 1):
                all_addrs[addr.lower()] = {
                    "addr": addr, "side": side_name,
                    "rank": rank, "shares": shares,
                    "hedged": addr in hedged_addrs,
                }

        with open(csv_path, "w", encoding="utf-8") as f:
            f.write("地址,方向,排名,持仓,对冲,买入区块\n")
            for addr_lower, info in sorted(all_addrs.items(), key=lambda x: x[1]["rank"]):
                side_map = addr_blocks.get(addr_lower, {})
                side_blocks = sorted(set(side_map.get(info['side'], [])))
                blocks_str = "|".join(str(b) for b in side_blocks)
                hedge = "⚖️" if info["hedged"] else ""
                f.write(f"{info['addr']},{info['side']},{info['rank']},{info['shares']:.0f},{hedge},{blocks_str}\n")

    _save_status = f"✅ 已保存 {fname} ({len(up_ranked)}+{len(dn_ranked)} 人)"
    load_last_round_winners()


# ── 主循环 ────────────────────────────────────────────────────────────────────
def main():

    import argparse

    parser = argparse.ArgumentParser(description="链上持仓排行榜")
    parser.add_argument("--once", action="store_true", help="只查一次")
    parser.add_argument("--ts", type=int, help="指定回合时间戳")
    parser.add_argument("--interval", type=int, default=5, help="显示刷新间隔(秒)")
    parser.add_argument("--top", type=int, default=20, help="显示前N名")
    parser.add_argument("--no-save", action="store_true", help="不保存持仓文件")
    parser.add_argument("--lookback", type=int, default=300,
                        help="往前扫描秒数 (捕捉提前布局, 默认 300s = 1个回合)")
    args = parser.parse_args()

    load_username_cache()
    # 启动用户名后台解析线程
    threading.Thread(target=_user_resolver_worker, daemon=True).start()
    w3 = get_w3()

    # 加载鲸鱼列表 (从 tracked_whales_list.txt)
    reload_tracked_whales()

    current_round_ts = args.ts or get_current_round_ts()
    round_end = current_round_ts + ROUND_DURATION

    print(f"🔍 获取回合 {datetime.fromtimestamp(current_round_ts).strftime('%H:%M:%S')} 的 token 信息...")
    token_ids = get_round_token_ids(current_round_ts)
    if not token_ids:
        print("❌ 无法获取回合 token_id，可能回合尚未创建")
        sys.exit(1)

    print(f"   UP  token: {token_ids.get('up', 'N/A')[:20]}...")
    print(f"   DOWN token: {token_ids.get('down', 'N/A')[:20]}...")

    target_set = set(token_ids.values())

    # ── 15m / 1h 额外 token_ids (共用同一套区块扫描) ──
    _extra_rounds = {}
    _extra_tids = {}  # {"15m": {"up": tid, "down": tid}, "1h": ...}
    now_ts = int(time.time())
    for tf_key, duration in [("15m", 900), ("1h", 3600)]:
        tf_round = now_ts - (now_ts % duration)
        tids = get_round_token_ids(tf_round, prefix=tf_key)
        if tids:
            _extra_tids[tf_key] = tids
            _extra_rounds[tf_key] = tf_round
            target_set |= set(tids.values())
            print(f"   {tf_key} tokens: UP={list(tids.values())[0][:16]}... DN={list(tids.values())[1][:16]}...")
        else:
            print(f"   ⚠️ {tf_key} token 获取失败, 跳过")


    # 计算起始区块 (往前 lookback 秒捕捉提前布局)
    scan_from_ts = current_round_ts - args.lookback
    start_block = ts_to_block(w3, scan_from_ts)
    last_scanned_block = start_block - 1

    print(f"   起始区块: {start_block} (往前 {args.lookback}s)")

    # 启动 BTC 实时价格 WebSocket (Coinbase USD 现货)
    set_price_round(current_round_ts, token_ids)
    start_btc_price_feed()

    # 启动 Quick Trade 面板 (嵌入模式, 共享现价)
    try:
        import quick_trade
        quick_trade.start_embedded()
    except Exception as e:
        print(f"  ⚠️ Quick Trade 启动失败: {e}")

    print(f"   启动中...")

    # 加载上轮赢家 (从已保存的 CSV)
    load_last_round_winners()
    if _last_round_winners:
        print(f"   📂 已加载上轮 {_last_round_winner_side.upper()} 赢家 {len(_last_round_winners)} 人")

    # ── 共享状态 (扫描线程 ↔ 显示线程) ──
    _scan_lock = threading.Lock()
    cumulative_balances = defaultdict(lambda: defaultdict(float))
    cumulative_blocks = defaultdict(lambda: defaultdict(list))
    _scan_state = {
        "last_scanned_block": last_scanned_block,
        "current_round_ts": current_round_ts,
        "round_end": round_end,
        "token_ids": dict(token_ids),
        "target_set": set(target_set),
        "next_round_ts": current_round_ts + ROUND_DURATION,
        "next_token_ids": {},
        "extra_tids": dict(_extra_tids),  # 15m/1h token_ids
    }
    # 把 15m/1h token_ids 传给 quick_trade state 供 display_leaderboard 使用
    try:
        import quick_trade
        for tf_key, tids in _extra_tids.items():
            quick_trade.state[f"_lb_tids_{tf_key}"] = tids
    except Exception:
        pass

    def _scan_worker():
        """后台扫描线程: 持续扫描新区块"""
        while True:
            try:
                with _scan_lock:
                    scan_from = _scan_state["last_scanned_block"] + 1
                    ts = _scan_state["target_set"]

                current_block = w3.eth.block_number
                if scan_from > current_block:
                    if args.once:
                        return
                    time.sleep(1)
                    continue

                # 当回合过半，预取下一回合 token
                now_ts = int(time.time())
                with _scan_lock:
                    rts = _scan_state["current_round_ts"]
                    nrt = _scan_state["next_round_ts"]
                    ntids = _scan_state["next_token_ids"]
                if now_ts >= rts + ROUND_DURATION // 2 and not ntids:
                    try:
                        nts = get_round_token_ids(nrt)
                        if nts:
                            with _scan_lock:
                                _scan_state["next_token_ids"] = nts
                                extra = set()
                                for tf_tids in _scan_state.get("extra_tids", {}).values():
                                    extra |= set(tf_tids.values())
                                _scan_state["target_set"] = set(_scan_state["token_ids"].values()) | set(nts.values()) | extra
                                ts = _scan_state["target_set"]
                    except Exception:
                        pass

                # 刷新 15m / 1h token_ids (各自回合可能已换)
                try:
                    for tf_key, duration in [("15m", 900), ("1h", 3600)]:
                        tf_round = now_ts - (now_ts % duration)
                        if _extra_rounds.get(tf_key) == tf_round:
                            continue
                        new_tids = get_round_token_ids(tf_round, prefix=tf_key)
                        if new_tids:
                            _extra_rounds[tf_key] = tf_round
                            with _scan_lock:
                                _scan_state.setdefault("extra_tids", {})[tf_key] = new_tids
                                extra_all = set()
                                for tf_tids_v in _scan_state["extra_tids"].values():
                                    extra_all |= set(tf_tids_v.values())
                                _scan_state["target_set"] = set(_scan_state["token_ids"].values()) | extra_all
                                if ntids:
                                    _scan_state["target_set"] |= set(ntids.values())
                                ts = _scan_state["target_set"]
                            try:
                                import quick_trade
                                quick_trade.state[f"_lb_tids_{tf_key}"] = new_tids
                            except Exception:
                                pass
                except Exception:
                    pass

                quiet = (current_block - scan_from) < 10
                n_blocks = current_block - scan_from + 1
                logs = scan_transfers(w3, scan_from, current_block, quiet=quiet)
                new_balances, new_blocks = build_balances(logs, ts, w3)

                if not logs and n_blocks > 50:
                    # 大量区块但 0 条日志 → RPC 可能有问题
                    print(f"\n   ⚠️ 扫描 {scan_from}-{current_block} ({n_blocks}块) 返回 0 条日志, 可能 RPC 异常", flush=True)

                with _scan_lock:
                    for tid, holders in new_balances.items():
                        for addr, delta in holders.items():
                            cumulative_balances[tid][addr] += delta
                    for tid, addr_blocks in new_blocks.items():
                        for addr, blocks in addr_blocks.items():
                            cumulative_blocks[tid][addr].extend(blocks)
                    _scan_state["last_scanned_block"] = current_block
                if args.once:
                    return

            except Exception as e:
                if args.once:
                    raise
                import traceback
                print(f"\n   ❌ 扫描异常: {e}", flush=True)
                traceback.print_exc()
            time.sleep(3)

    # 启动扫描线程
    if args.once:
        # 单次显示必须等初次扫描完成，否则只会输出空榜。
        _scan_worker()
    else:
        threading.Thread(target=_scan_worker, daemon=True).start()

    try:
        while True:
            with _scan_lock:
                cur_block = _scan_state["last_scanned_block"]
                cur_round_ts = _scan_state["current_round_ts"]
                cur_round_end = _scan_state["round_end"]
                cur_token_ids = dict(_scan_state["token_ids"])

            # 更新价格线程的回合时间
            set_price_round(cur_round_ts, cur_token_ids)

            display_leaderboard(
                cumulative_balances, cur_token_ids,
                cur_round_ts, cur_round_end, cur_block,
            )

            # 显示后台保存状态
            if _save_status:
                print(f"  📁 {_save_status}")

            if args.once:
                break

            # 检查是否进入新回合
            now = int(time.time())
            if now >= cur_round_end:
                # ── 回合结束: 后台保存持仓 (仅旧回合 token) ──
                # 记录本轮赢家地址 (用于下轮显示)
                with _scan_lock:
                    old_tids_set = set(cur_token_ids.values())
                    snapshot = {}
                    for tid in old_tids_set:
                        if tid in cumulative_balances:
                            snapshot[tid] = dict(cumulative_balances[tid])
                    blocks_snapshot = {}
                    for tid in old_tids_set:
                        if tid in cumulative_blocks:
                            blocks_snapshot[tid] = {a: list(bs) for a, bs in cumulative_blocks[tid].items()}
                old_token_ids = dict(cur_token_ids)
                old_round_ts = cur_round_ts

                if not args.no_save:

                    t = threading.Thread(
                        target=save_round_file,
                        args=(old_round_ts, snapshot, old_token_ids, blocks_snapshot),
                        daemon=True,
                    )
                    t.start()

                # ── 立即进入新回合 ──
                save_username_cache()
                reload_tracked_whales()  # 热重载鲸鱼列表
                new_round_ts = get_current_round_ts()
                new_round_end = new_round_ts + ROUND_DURATION

                # 优先用已预取的 token_ids
                with _scan_lock:
                    ntids = _scan_state["next_token_ids"]
                    nrt = _scan_state["next_round_ts"]
                if ntids and nrt == new_round_ts:
                    new_token_ids = ntids
                else:
                    new_token_ids = get_round_token_ids(new_round_ts)
                if not new_token_ids:
                    time.sleep(5)
                    continue

                # 保留 15m/1h 的 token_ids
                extra_tids_keep = set()
                with _scan_lock:
                    for tf_tids in _scan_state.get("extra_tids", {}).values():
                        extra_tids_keep |= set(tf_tids.values())

                new_target = set(new_token_ids.values()) | extra_tids_keep

                # 提取已预扫到的下一回合仓位
                with _scan_lock:
                    new_balances = defaultdict(lambda: defaultdict(float))
                    new_blocks_map = defaultdict(lambda: defaultdict(list))
                    for tid in new_target:
                        if tid in cumulative_balances:
                            new_balances[tid] = cumulative_balances[tid]
                        if tid in cumulative_blocks:
                            new_blocks_map[tid] = cumulative_blocks[tid]
                    # 原地替换共享数据
                    cumulative_balances.clear()
                    cumulative_balances.update(new_balances)
                    cumulative_blocks.clear()
                    cumulative_blocks.update(new_blocks_map)

                    _scan_state["current_round_ts"] = new_round_ts
                    _scan_state["round_end"] = new_round_end
                    _scan_state["token_ids"] = dict(new_token_ids)
                    _scan_state["target_set"] = new_target
                    _scan_state["next_round_ts"] = new_round_ts + ROUND_DURATION
                    _scan_state["next_token_ids"] = {}

                set_price_round(new_round_ts, new_token_ids)

            # ── 等 1 秒后重绘 (倒计时/价格秒级刷新) ──
            time.sleep(1)

    except KeyboardInterrupt:
        print("\n\n👋 已退出")
        save_username_cache()


if __name__ == "__main__":
    main()

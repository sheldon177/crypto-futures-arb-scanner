import asyncio
import json
import websockets
import httpx
import time
from itertools import combinations
from collections import Counter

#bid/ask ar mushaobs ar achvenebs wesivrad 
# --- CONFIGURATION ---
THRESHOLD_PERCENT = 2.0  
MAX_SPREAD_LIMIT = 30.0  # Ignores fake spreads caused by TradFi indices (like HK50)
OKX_WS = "wss://ws.okx.com:8443/ws/v5/public"
GATE_WS = "wss://fx-ws.gateio.ws/v4/ws/usdt"
BINANCE_WS = "wss://fstream.binance.com/ws"
BYBIT_WS = "wss://stream.bybit.com/v5/public/linear"

market_data = {}
last_alert_times = {}

async def get_all_metadata():
    print("🔍 Fetching exchange metadata for 5 exchanges...")
    async with httpx.AsyncClient(follow_redirects=True, timeout=15.0) as client:
        # 1. OKX
        okx_r = await client.get("https://www.okx.com/api/v5/public/instruments?instType=SWAP")
        okx_map = {i['instId'].split('-')[0]: i['instId'] for i in okx_r.json().get('data', []) if "-USDT-SWAP" in i['instId']}
        
        # 2. Gate.io
        gate_r = await client.get("https://fx-api.gateio.ws/api/v4/futures/usdt/contracts")
        gate_map = {i['name'].split('_')[0]: i['name'] for i in gate_r.json()}
        
        # 3. MEXC
        try:
            mexc_r = await client.get("https://api.mexc.com/api/v1/contract/detail")
            mexc_coins = {i['symbol'].split('_')[0] for i in mexc_r.json().get('data', []) if i['symbol'].endswith('_USDT')}
        except:
            print("⚠️ Could not load MEXC coins.")
            mexc_coins = set()

        # 4. Binance
        binance_r = await client.get("https://fapi.binance.com/fapi/v1/exchangeInfo")
        binance_map = {
            i['baseAsset']: i['symbol'] for i in binance_r.json().get('symbols', [])
            if i['quoteAsset'] == 'USDT' and i['contractType'] == 'PERPETUAL' and i['status'] == 'TRADING'
        }

        # 5. Bybit
        bybit_r = await client.get("https://api.bybit.com/v5/market/instruments-info?category=linear")
        bybit_map = {
            i['symbol'].replace('USDT', ''): i['symbol'] for i in bybit_r.json().get('result', {}).get('list', [])
            if i['quoteCoin'] == 'USDT' and i['status'] == 'Trading'
        }
        
        # Master List: Coins that exist on AT LEAST 2 exchanges
        all_coins = list(okx_map.keys()) + list(gate_map.keys()) + list(mexc_coins) + list(binance_map.keys()) + list(bybit_map.keys())
        coin_counts = Counter(all_coins)
        master_list = sorted([coin for coin, count in coin_counts.items() if count >= 2])
        
        print(f"✅ Monitoring {len(master_list)} coins found on at least 2 exchanges.")
        return master_list, okx_map, gate_map, binance_map, bybit_map

# --- EXCHANGE HANDLERS ---

async def handle_okx(symbols, okx_map):
    args = [{"channel": c, "instId": okx_map[s]} for s in symbols if s in okx_map for c in ["tickers", "funding-rate"]]
    if not args: return 
    
    async with websockets.connect(OKX_WS) as ws:
        await ws.send(json.dumps({"op": "subscribe", "args": args}))
        async for msg in ws:
            d = json.loads(msg)
            if "data" in d:
                coin = d["arg"]["instId"].split('-')[0]
                if coin not in market_data: market_data[coin] = {}
                if "okx" not in market_data[coin]: market_data[coin]["okx"] = {"bid_liq": 0, "ask_liq": 0}
                
                item = d["data"][0]
                chan = d["arg"]["channel"]
                
                if chan == "tickers":
                    market_data[coin]["okx"]["price"] = float(item["last"])
                    market_data[coin]["okx"]["bid_liq"] = float(item.get("bidPx", 0)) * float(item.get("bidSz", 0))
                    market_data[coin]["okx"]["ask_liq"] = float(item.get("askPx", 0)) * float(item.get("askSz", 0))
                elif chan == "funding-rate":
                    market_data[coin]["okx"]["funding"] = float(item["fundingRate"])

async def handle_gate(symbols, gate_map):
    payload = [gate_map[s] for s in symbols if s in gate_map]
    if not payload: return
    
    async with websockets.connect(GATE_WS) as ws:
        await ws.send(json.dumps({"channel": "futures.tickers", "event": "subscribe", "payload": payload}))
        await ws.send(json.dumps({"channel": "futures.book_ticker", "event": "subscribe", "payload": payload}))
        
        async for msg in ws:
            d = json.loads(msg)
            if "result" in d and d.get("event") == "update":
                item = d["result"][0] if isinstance(d["result"], list) else d["result"]
                contract_name = item.get("contract") or item.get("s")
                if not contract_name: continue
                
                coin = contract_name.split('_')[0]
                if coin not in market_data: market_data[coin] = {}
                if "gate" not in market_data[coin]: market_data[coin]["gate"] = {"bid_liq": 0, "ask_liq": 0}
                
                if "tickers" in d["channel"]:
                    market_data[coin]["gate"]["price"] = float(item["last"])
                    market_data[coin]["gate"]["funding"] = float(item["funding_rate"])
                elif "book_ticker" in d["channel"]:
                    market_data[coin]["gate"]["bid_liq"] = float(item["b"]) * float(item["B"])
                    market_data[coin]["gate"]["ask_liq"] = float(item["a"]) * float(item["A"])

async def handle_mexc(symbols):
    async with httpx.AsyncClient(timeout=10.0) as client:
        while True:
            try:
                res = await client.get("https://api.mexc.com/api/v1/contract/ticker")
                if res.status_code != 200:
                    await asyncio.sleep(2)
                    continue
                data = res.json()
                if not data.get("success") or "data" not in data:
                    await asyncio.sleep(2)
                    continue
                
                tickers = {i['symbol'].split('_')[0]: i for i in data['data'] if i.get('symbol', '').endswith('_USDT')}
                for s in symbols:
                    if s in tickers:
                        if s not in market_data: market_data[s] = {}
                        if "mexc" not in market_data[s]: market_data[s]["mexc"] = {"bid_liq": 0, "ask_liq": 0, "funding": "N/A"}
                        
                        item = tickers[s]
                        p_val = item.get('lastPrice')
                        market_data[s]["mexc"]["price"] = float(p_val) if p_val else 0.0
                        market_data[s]["mexc"]["bid_liq"] = 1000000
                        market_data[s]["mexc"]["ask_liq"] = 1000000
                        
                await asyncio.sleep(1.0)
            except Exception:
                await asyncio.sleep(3)

async def handle_binance(symbols, binance_map):
    params = []
    for s in symbols:
        if s in binance_map:
            sym = binance_map[s].lower()
            params.extend([f"{sym}@ticker", f"{sym}@markPrice", f"{sym}@bookTicker"])
    if not params: return

    async with websockets.connect(BINANCE_WS) as ws:
        await ws.send(json.dumps({"method": "SUBSCRIBE", "params": params, "id": 1}))
        async for msg in ws:
            d = json.loads(msg)
            
            # 1. Handle Ticker & Funding (These have the "e" event key)
            if "e" in d:
                event, sym = d["e"], d["s"]
                coin = sym.replace("USDT", "")
                if coin not in market_data: market_data[coin] = {}
                if "binance" not in market_data[coin]: market_data[coin]["binance"] = {"bid_liq": 0, "ask_liq": 0}
                
                if event == "24hrTicker":
                    market_data[coin]["binance"]["price"] = float(d["c"])
                elif event == "markPriceUpdate":
                    market_data[coin]["binance"]["funding"] = float(d["r"])
            
            # 2. Handle Order Book Liquidity (Binance bookTicker does NOT have an "e" key)
            elif "b" in d and "a" in d and "s" in d:
                sym = d["s"]
                coin = sym.replace("USDT", "")
                if coin not in market_data: market_data[coin] = {}
                if "binance" not in market_data[coin]: market_data[coin]["binance"] = {"bid_liq": 0, "ask_liq": 0}
                
                market_data[coin]["binance"]["bid_liq"] = float(d["b"]) * float(d["B"])
                market_data[coin]["binance"]["ask_liq"] = float(d["a"]) * float(d["A"])

async def handle_bybit(symbols, bybit_map):
    args = []
    for s in symbols:
        if s in bybit_map:
            sym = bybit_map[s]
            args.extend([f"tickers.{sym}"]) 
    if not args: return

    async with websockets.connect(BYBIT_WS) as ws:
        for i in range(0, len(args), 10):
            await ws.send(json.dumps({"op": "subscribe", "args": args[i:i+10]}))
        async for msg in ws:
            d = json.loads(msg)
            if "topic" in d and "data" in d:
                topic, data = d["topic"], d["data"]
                sym = topic.split('.')[1]
                coin = sym.replace("USDT", "")
                
                if coin not in market_data: market_data[coin] = {}
                if "bybit" not in market_data[coin]: market_data[coin]["bybit"] = {"bid_liq": 0, "ask_liq": 0}
                
                if topic.startswith("tickers"):
                    if "lastPrice" in data: market_data[coin]["bybit"]["price"] = float(data["lastPrice"])
                    if "fundingRate" in data: market_data[coin]["bybit"]["funding"] = float(data["fundingRate"])
                    
                    if "bid1Price" in data and "bid1Size" in data:
                        market_data[coin]["bybit"]["bid_liq"] = float(data["bid1Price"]) * float(data["bid1Size"])
                    if "ask1Price" in data and "ask1Size" in data:
                        market_data[coin]["bybit"]["ask_liq"] = float(data["ask1Price"]) * float(data["ask1Size"])

# --- CORE LOGIC ---

async def monitor_logic():
    print(f"🚀 Monitor running. Spread Threshold: {THRESHOLD_PERCENT}% | Cooldown: 70s")
    while True:
        await asyncio.sleep(0.5)
        now = time.time()
        for coin, exch in list(market_data.items()):
            if now - last_alert_times.get(coin, 0) < 70: continue
            
            ready = [e for e in exch if exch[e].get("price") and exch[e]["price"] > 0]
            if len(ready) < 2: continue
            
            triggered_exchanges = set()

            for ex1, ex2 in combinations(ready, 2):
                p1, p2 = exch[ex1]["price"], exch[ex2]["price"]
                spread = abs(p1 - p2) / min(p1, p2) * 100
                
                # Check if spread is above threshold BUT below the realistic ceiling (filters out index bugs)
                if THRESHOLD_PERCENT <= spread <= MAX_SPREAD_LIMIT:
                    print(f"\n🔔 --- SPREAD ALERT: {coin} ---")
                    print(f"Spread: {spread:.2f}%")
                    for ex in (ex1, ex2):
                        d = exch[ex]
                        fund_str = "N/A" if d.get('funding') == "N/A" else f"{d.get('funding', 0)*100:.4f}%"
                        print(f"Price {ex.upper()}: ${d['price']} | Funding: {fund_str}")
                        print(f"L2 Liquidity {ex.upper()} (Bid/Ask): ${d.get('bid_liq', 0):.0f} / ${d.get('ask_liq', 0):.0f}")
                    
                    triggered_exchanges.update([ex1, ex2])

            if triggered_exchanges:
                last_alert_times[coin] = now

def chunk_list(lst, n):
    for i in range(0, len(lst), n): yield lst[i:i + n]

async def main():
    common, okx_map, gate_map, binance_map, bybit_map = await get_all_metadata()
    if not common:
        return
        
    asyncio.create_task(monitor_logic())
    asyncio.create_task(handle_mexc(common))
    
    for chunk in chunk_list(common, 50):
        asyncio.create_task(handle_okx(chunk, okx_map))
        asyncio.create_task(handle_gate(chunk, gate_map))
        asyncio.create_task(handle_binance(chunk, binance_map))
        asyncio.create_task(handle_bybit(chunk, bybit_map))
        await asyncio.sleep(1.5)
    
    while True: await asyncio.sleep(10)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nMonitor stopped.")
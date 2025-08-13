import os
import time
import json
import asyncio
import websockets
import requests
from collections import deque
from datetime import datetime

# =================== ПАРАМЕТРИ ===================
PUMP_PERCENT = 2.0         # % зростання ціни за 1 хв
VOLUME_THRESHOLD = 50000.0 # Мінімальний об'єм за хвилину в USDT
MIN_PRICE = 0.001          # Мінімальна ціна монети для сигналу
WINDOW_1M = 60             # Вікно аналізу пампа (1 хв)
COOLDOWN_SECONDS = 60      # Затримка перед повторним сигналом

# Telegram (читаємо з Environment Variables)
BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

# Історія цін
price_history = {}
last_alert_time = {}

# Відправка повідомлення в Telegram
def send_telegram_message(text):
    if not BOT_TOKEN or not CHAT_ID:
        print("❌ BOT_TOKEN або CHAT_ID не задані!")
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {"chat_id": CHAT_ID, "text": text, "parse_mode": "HTML"}
    try:
        requests.post(url, json=payload)
    except Exception as e:
        print(f"Помилка відправки в Telegram: {e}")

# Обробка даних по монетах
def process_ticker(data):
    now = time.time()
    for t in data:
        try:
            symbol = t["symbol"]
            price = float(t["lastPrice"])
            vol_usdt = float(t["turnover24h"]) / 1440  # приблизно за хвилину

            if price < MIN_PRICE:
                continue

            # Історія цін
            if symbol not in price_history:
                price_history[symbol] = deque(maxlen=2)
            price_history[symbol].append((now, price))

            # Розрахунок зміни ціни
            if len(price_history[symbol]) == 2:
                old_time, old_price = price_history[symbol][0]
                if now - old_time >= WINDOW_1M:
                    change_1m = ((price - old_price) / old_price) * 100
                    if change_1m >= PUMP_PERCENT and vol_usdt >= VOLUME_THRESHOLD:
                        if symbol not in last_alert_time or now - last_alert_time[symbol] > COOLDOWN_SECONDS:
                            msg = (
                                f"🚀 <b>{symbol}</b>\n"
                                f"📈 +{change_1m:.2f}% за 1 хв\n"
                                f"💰 Об'єм: {vol_usdt:.0f} USDT\n"
                                f"💲 Ціна: {price}"
                            )
                            send_telegram_message(msg)
                            last_alert_time[symbol] = now
        except Exception:
            continue

# WebSocket-підключення
async def handle_ws():
    url = "wss://stream.bybit.com/v5/public/spot"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                print("✅ Підключено до Bybit WS")
                
                # Повідомлення про старт з налаштуваннями
                start_msg = (
                    f"✅ Бот запущено та підключено до Bybit 🚀\n"
                    f"🕒 Час старту: <b>{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</b>\n"
                    f"📊 Параметри:\n"
                    f"   • PUMP_PERCENT = {PUMP_PERCENT}%\n"
                    f"   • VOLUME_THRESHOLD = {VOLUME_THRESHOLD} USDT\n"
                    f"   • MIN_PRICE = {MIN_PRICE} USDT\n"
                    f"   • WINDOW_1M = {WINDOW_1M} сек\n"
                    f"   • COOLDOWN = {COOLDOWN_SECONDS} сек"
                )
                send_telegram_message(start_msg)

                await ws.send(json.dumps({
                    "op": "subscribe",
                    "args": ["tickers"]
                }))

                async for msg in ws:
                    data = json.loads(msg)
                    if "data" in data:
                        process_ticker(data["data"])
        except Exception as e:
            print(f"⚠️ Помилка WS: {e}. Перепідключення через 5 секунд...")
            await asyncio.sleep(5)

# Запуск
if __name__ == "__main__":
    asyncio.run(handle_ws())

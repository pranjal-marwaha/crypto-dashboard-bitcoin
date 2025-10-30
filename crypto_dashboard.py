import streamlit as st
import yfinance as yf
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import asyncio
import websockets
import json
import threading
import queue
import requests
from datetime import datetime

# -----------------------------
# Config
# -----------------------------
st.set_page_config(page_title="Advanced Crypto Dashboard", layout="wide")

coins = {
    "Bitcoin": "BTC-USD",
    "Ethereum": "ETH-USD",
    "Cardano": "ADA-USD",
    "Solana": "SOL-USD",
    "Ripple": "XRP-USD"
}

# -----------------------------
# Sidebar
# -----------------------------
st.sidebar.title("⚙ Settings")
selected_coin = st.sidebar.selectbox("Select Cryptocurrency", list(coins.keys()))
period = st.sidebar.selectbox("Period", ["1d","5d","1mo","3mo","6mo","1y","5y","max"], index=5)
interval = st.sidebar.selectbox("Interval", ["1m","5m","15m","30m","1h","1d","1wk","1mo"], index=6)

# -----------------------------
# Fetch Data
# -----------------------------
ticker = yf.Ticker(coins[selected_coin])
hist = ticker.history(period=period, interval=interval)

# -----------------------------
# Live Price Queue
# -----------------------------
price_queue = queue.Queue()

async def fetch_live_price(symbol):
    url = f"wss://stream.binance.com:9443/ws/{symbol.lower()}@trade"
    async with websockets.connect(url) as ws:
        while True:
            data = await ws.recv()
            json_data = json.loads(data)
            price_queue.put(float(json_data['p']))

def start_price_thread(symbol):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(fetch_live_price(symbol))

threading.Thread(target=start_price_thread, args=(coins[selected_coin].split("-")[0]+"usdt",), daemon=True).start()

# -----------------------------
# Tabs
# -----------------------------
tab1, tab2, tab3, tab4, tab5 = st.tabs(["📈 Overview", "📊 Technicals", "💼 Portfolio", "📉 Order Book", "📰 News & Alerts"])

# -----------------------------
# Overview Tab
# -----------------------------
with tab1:
    st.header(f"{selected_coin} Overview")
    st.metric("Current Price (Yahoo)", f"${hist['Close'][-1]:.2f}")
    
    if not price_queue.empty():
        live_price = price_queue.get()
        st.metric("Live Price (Binance)", f"${live_price:.2f}")

    fig = px.line(hist, x=hist.index, y="Close", title=f"{selected_coin} Price Chart")
    st.plotly_chart(fig, use_container_width=True)

# -----------------------------
# Technicals Tab
# -----------------------------
with tab2:
    st.header("Technical Indicators")
    hist["SMA_20"] = hist["Close"].rolling(window=20).mean()
    hist["SMA_50"] = hist["Close"].rolling(window=50).mean()

    fig = go.Figure()
    fig.add_trace(go.Candlestick(
        x=hist.index, open=hist["Open"], high=hist["High"],
        low=hist["Low"], close=hist["Close"], name="Candlestick"
    ))
    fig.add_trace(go.Scatter(x=hist.index, y=hist["SMA_20"], line=dict(color="blue"), name="SMA 20"))
    fig.add_trace(go.Scatter(x=hist.index, y=hist["SMA_50"], line=dict(color="red"), name="SMA 50"))
    st.plotly_chart(fig, use_container_width=True)

    st.subheader("RSI & MACD")
    delta = hist["Close"].diff()
    gain = (delta.where(delta > 0, 0)).rolling(14).mean()
    loss = (-delta.where(delta < 0, 0)).rolling(14).mean()
    rs = gain / loss
    hist["RSI"] = 100 - (100 / (1 + rs))

    exp1 = hist["Close"].ewm(span=12, adjust=False).mean()
    exp2 = hist["Close"].ewm(span=26, adjust=False).mean()
    hist["MACD"] = exp1 - exp2
    hist["Signal"] = hist["MACD"].ewm(span=9, adjust=False).mean()

    fig = go.Figure()
    fig.add_trace(go.Scatter(x=hist.index, y=hist["RSI"], line=dict(color="purple"), name="RSI"))
    fig.add_hline(y=70, line_dash="dash", line_color="red")
    fig.add_hline(y=30, line_dash="dash", line_color="green")
    st.plotly_chart(fig, use_container_width=True)

    fig = go.Figure()
    fig.add_trace(go.Scatter(x=hist.index, y=hist["MACD"], line=dict(color="blue"), name="MACD"))
    fig.add_trace(go.Scatter(x=hist.index, y=hist["Signal"], line=dict(color="red"), name="Signal"))
    st.plotly_chart(fig, use_container_width=True)

# -----------------------------
# Portfolio Tab
# -----------------------------
with tab3:
    st.header("Portfolio Tracker")
    uploaded_file = st.file_uploader("Upload Portfolio CSV (coin,amount)", type="csv")
    if uploaded_file:
        df = pd.read_csv(uploaded_file)
        prices = {c: yf.Ticker(coins.get(c, c+"-USD")).history(period="1d")["Close"][-1] for c in df["coin"]}
        df["Price"] = df["coin"].map(prices)
        df["Value"] = df["Price"] * df["amount"]
        st.dataframe(df)
        st.metric("Total Value", f"${df['Value'].sum():.2f}")

# -----------------------------
# Order Book Tab (Binance)
# -----------------------------
with tab4:
    st.header("Order Book (Binance)")
    try:
        symbol = coins[selected_coin].split("-")[0].lower()+"usdt"
        url = f"https://api.binance.com/api/v3/depth?symbol={symbol}&limit=10"
        response = requests.get(url).json()
        bids = pd.DataFrame(response["bids"], columns=["Price","Qty"], dtype=float)
        asks = pd.DataFrame(response["asks"], columns=["Price","Qty"], dtype=float)
        col1, col2 = st.columns(2)
        with col1:
            st.subheader("Bids")
            st.dataframe(bids)
        with col2:
            st.subheader("Asks")
            st.dataframe(asks)
    except Exception as e:
        st.error(f"Error fetching order book: {e}")

# -----------------------------
# News Tab (Free CoinGecko Fallback)
# -----------------------------
with tab5:
    st.header("📰 Crypto News")
    try:
        # Try CoinGecko free news API
        url = "https://api.coingecko.com/api/v3/news"
        response = requests.get(url)
        news_data = response.json()

        if "data" in news_data:
            for article in news_data["data"][:5]:
                st.write(f"{article['title']}")
                if article.get("description"):
                    st.write(article["description"])
                st.write(f"[Read more]({article['url']})")
                st.divider()
        else:
            st.info("⚠ No news data available right now.")
    except Exception as e:
        st.error(f"Failed to fetch news: {e}")
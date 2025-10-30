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
from datetime import datetime
from streamlit_autorefresh import st_autorefresh

# -----------------------------
# Config
# -----------------------------
st.set_page_config(page_title="Advanced Crypto Dashboard", layout="wide")

coins = {
    "Bitcoin": "BTC-USD", "Ethereum": "ETH-USD", "Binance Coin": "BNB-USD",
    "Ripple": "XRP-USD", "Cardano": "ADA-USD", "Dogecoin": "DOGE-USD",
    "Solana": "SOL-USD", "Polkadot": "DOT-USD", "Polygon": "MATIC-USD",
    "Litecoin": "LTC-USD", "Shiba Inu": "SHIB-USD", "Avalanche": "AVAX-USD",
    "Uniswap": "UNI-USD", "Chainlink": "LINK-USD", "Cosmos": "ATOM-USD",
    "Filecoin": "FIL-USD", "ApeCoin": "APE-USD", "NEAR Protocol": "NEAR-USD",
    "Ethereum Classic": "ETC-USD", "Stellar": "XLM-USD"
}

valid_intervals = {
    "1d": ["1m", "2m", "5m", "15m", "30m", "60m", "90m"],
    "5d": ["5m", "15m", "30m", "60m", "90m"],
    "1mo": ["30m", "60m", "90m", "1d"],
    "3mo": ["1d", "5d", "1wk"],
    "6mo": ["1d", "5d", "1wk"],
    "1y": ["1d", "5d", "1wk", "1mo"],
    "5y": ["1d", "1wk", "1mo"],
    "max": ["1d", "1wk", "1mo"]
}

# -----------------------------
# Sidebar
# -----------------------------
st.sidebar.title("📌 Navigation")

if "nav" not in st.session_state:
    st.session_state["nav"] = "⚡ Live Feed"

page = st.sidebar.radio("Go to", ["⚡ Live Feed", "🌐 Overview (20 Coins)", "🔍 Detailed Analysis"], key="nav")

period = st.sidebar.selectbox("Select Time Period", list(valid_intervals.keys()), index=3, key="period")
interval = st.sidebar.selectbox("Select Interval", valid_intervals[period], index=0, key="interval")

refresh_interval = st.sidebar.number_input(
    "🔄 Refresh interval (seconds)",
    min_value=1,
    max_value=120,
    value=1,
    step=1
)
st_autorefresh(interval=refresh_interval * 1000, key="refresh")

# -----------------------------
# Helpers
# -----------------------------
@st.cache_data(ttl=300)
def fetch_history(sym: str, prefer_period: str = None, prefer_interval: str = None):
    combos = []
    if prefer_period and prefer_interval:
        combos.append((prefer_period, prefer_interval))
    combos += [
        ("1d", "1h"), ("5d", "1h"), ("7d", "1h"),
        ("5d", "30m"), ("1mo", "1d"), ("3mo", "1d"),
        ("1y", "1d"), ("max", "1d"),
    ]
    for p, i in combos:
        try:
            df = yf.download(sym, period=p, interval=i, progress=False, threads=False)
            if isinstance(df, pd.DataFrame) and not df.empty and "Close" in df.columns:
                df = df.dropna(subset=["Close"])
                if not df.empty:
                    return df
        except Exception:
            continue
    try:
        tk = yf.Ticker(sym)
        df = tk.history(period="5d")
        if isinstance(df, pd.DataFrame) and not df.empty and "Close" in df.columns:
            df = df.dropna(subset=["Close"])
            if not df.empty:
                return df
    except Exception:
        pass
    return pd.DataFrame()

def ensure_timestamp_column(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    if "Datetime" in df.columns:
        df = df.rename(columns={"Datetime": "Timestamp"})
    elif "Date" in df.columns:
        df = df.rename(columns={"Date": "Timestamp"})
    if "Timestamp" not in df.columns:
        df = df.reset_index()
        for c in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[c]):
                df = df.rename(columns={c: "Timestamp"})
                break
    if "Timestamp" not in df.columns and isinstance(df.index, pd.DatetimeIndex):
        df = df.reset_index().rename(columns={df.index.name or "index": "Timestamp"})
    # Ensure Timestamp is datetime
    if "Timestamp" in df.columns:
        df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df

def safe_format(value, is_currency=True):
    try:
        v = float(value)
        return f"${v:,.2f}" if is_currency else f"{v:,.2f}"
    except Exception:
        return "N/A"

# -----------------------------
# LIVE FEED PAGE
# -----------------------------
def live_feed_page():
    st.title("⚡ Live BTC Dashboard")
    st.markdown("Historical analysis for 20 major coins and a live feed for BTC-USD.")

    if "live_prices" not in st.session_state:
        st.session_state["live_prices"] = []
    if "live_volumes" not in st.session_state:
        st.session_state["live_volumes"] = []
    if "live_times" not in st.session_state:
        st.session_state["live_times"] = []

    if "websocket_started" not in st.session_state:
        live_data_queue = queue.Queue()

        async def collect_binance_live_data(q):
            symbol = "btcusdt"
            url = f"wss://fstream.binance.com/ws/{symbol}@trade"
            while True:
                try:
                    async with websockets.connect(url) as ws:
                        while True:
                            data = await ws.recv()
                            trade = json.loads(data)
                            price = float(trade.get("p", 0))
                            volume = float(trade.get("q", 0))
                            time_ms = int(trade.get("T", int(datetime.now().timestamp() * 1000)))
                            q.put({"price": price, "volume": volume, "time": time_ms})
                except Exception:
                    await asyncio.sleep(5)

        def start_websocket_thread(q):
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(collect_binance_live_data(q))

        thread = threading.Thread(target=start_websocket_thread, args=(live_data_queue,), daemon=True)
        thread.start()
        st.session_state["websocket_started"] = True
        st.session_state["live_data_queue"] = live_data_queue

    # Poll new data from queue stored in session_state
    live_data_queue = st.session_state.get("live_data_queue", queue.Queue())
    while not live_data_queue.empty():
        trade_data = live_data_queue.get()
        st.session_state["live_prices"].append(trade_data["price"])
        st.session_state["live_volumes"].append(trade_data["volume"])
        st.session_state["live_times"].append(datetime.fromtimestamp(trade_data["time"] / 1000))

    # Keep last 200 points
    max_points = 200
    if len(st.session_state["live_prices"]) > max_points:
        st.session_state["live_prices"] = st.session_state["live_prices"][-max_points:]
        st.session_state["live_volumes"] = st.session_state["live_volumes"][-max_points:]
        st.session_state["live_times"] = st.session_state["live_times"][-max_points:]

    # Display last price
    last_price = f"${st.session_state['live_prices'][-1]:,.2f}" if st.session_state["live_prices"] else "Connecting..."
    st.metric("Live BTC Price (USD)", last_price)

    # Charts (only when we have data)
    if st.session_state["live_prices"] and st.session_state["live_times"]:
        # Line chart
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=st.session_state["live_times"],
            y=st.session_state["live_prices"],
            mode="lines+markers",
            name="Live Price",
            line=dict(color="blue")
        ))
        fig.update_layout(title="Live BTC Price (Last ~200 trades)", xaxis_title="Time", yaxis_title="Price (USD)", height=400)
        st.plotly_chart(fig, use_container_width=True)

        # Moving Average
        ma20 = pd.Series(st.session_state["live_prices"]).rolling(20).mean()
        ma_fig = go.Figure()
        ma_fig.add_trace(go.Scatter(x=st.session_state["live_times"], y=st.session_state["live_prices"], mode="lines", name="Close Price"))
        ma_fig.add_trace(go.Scatter(x=st.session_state["live_times"], y=ma20, mode="lines", name="MA20", line=dict(color="orange")))
        ma_fig.update_layout(title="Live BTC Price with MA20", height=400)
        st.plotly_chart(ma_fig, use_container_width=True)

        # Volume chart
        vol_fig = go.Figure()
        vol_fig.add_trace(go.Scatter(x=st.session_state["live_times"], y=st.session_state["live_volumes"], mode="lines+markers", name="Volume", line=dict(color="green")))
        vol_fig.update_layout(title="Live BTC Volume Over Time", height=400)
        st.plotly_chart(vol_fig, use_container_width=True)

        # Scatter Price vs Volume
        scatter_fig = px.scatter(x=st.session_state["live_prices"], y=st.session_state["live_volumes"], title="Live Price vs Volume Scatter", labels={"x": "Price (USD)", "y": "Volume"}, color=st.session_state["live_prices"], color_continuous_scale="Viridis")
        st.plotly_chart(scatter_fig, use_container_width=True)

        # Histogram
        hist_fig = px.histogram(st.session_state["live_prices"], nbins=20, title="Live BTC Price Distribution (Last 200 trades)", labels={"value": "Price (USD)"})
        st.plotly_chart(hist_fig, use_container_width=True)

# -----------------------------
# OVERVIEW PAGE (buttons restored + 2-per-row layout)
# -----------------------------
def overview_page():
    st.title("🌐 Multi-Coin Overview")
    st.markdown("Select a coin below to show its quick info (metrics + mini charts).")

    # --- 20 coin buttons (5 columns) ---
    cols = st.columns(5)
    for idx, coin in enumerate(list(coins.keys())[:20]):
        if cols[idx % 5].button(coin):
            st.session_state["selected_overview_coin"] = coin

    selected_overview_coin = st.session_state.get("selected_overview_coin", None)

    overview_data = []
    history_data = {}
    color_map = {}

    for name, sym in coins.items():
        try:
            df = fetch_history(sym)
            if df.empty:
                continue
            df = ensure_timestamp_column(df)
            history_data[name] = df[["Timestamp", "Close", "Open", "High", "Low", "Volume"]].copy()

            latest = df["Close"].iloc[-1]
            prev = df["Close"].iloc[-2] if len(df) > 1 else latest
            change_pct = ((latest - prev) / prev) * 100 if prev != 0 else 0.0

            color_map[name] = "green" if change_pct > 0 else "red" if change_pct < 0 else "gray"

            overview_data.append({"Coin": name, "Symbol": sym, "Price": latest, "Change %": change_pct})
        except Exception:
            continue

    if not overview_data:
        st.warning("No coin data available.")
        return

    df = pd.DataFrame(overview_data)
    st.dataframe(df)

    # If a specific coin selected, show quick info above charts
    if selected_overview_coin and selected_overview_coin in history_data:
        st.markdown(f"### Quick view: {selected_overview_coin}")
        sdf = history_data[selected_overview_coin].copy()
        latest = sdf.iloc[-1]
        prev = sdf.iloc[-2] if len(sdf) > 1 else latest
        delta = latest["Close"] - prev["Close"]
        pct = (delta / prev["Close"] * 100) if prev["Close"] != 0 else 0.0
        k1, k2, k3 = st.columns(3)
        k1.metric(f"{selected_overview_coin} Price", safe_format(latest["Close"]), f"{delta:,.2f} ({pct:.2f}%)")
        k2.metric("Volume", f"{latest.get('Volume', 'N/A'):,}")
        k3.metric("Last Timestamp", latest.name if isinstance(latest.name, pd.Timestamp) else safe_format(latest.get("Timestamp", "")))
        # small mini charts
        c1, c2 = st.columns(2)
        with c1:
            mini_line = px.line(sdf, x="Timestamp", y="Close", title=f"{selected_overview_coin} Price")
            st.plotly_chart(mini_line, use_container_width=True)
        with c2:
            mini_vol = px.bar(sdf.tail(50), x="Timestamp", y="Volume", title=f"{selected_overview_coin} Volume (recent)")
            st.plotly_chart(mini_vol, use_container_width=True)

    # Prepare graphs (6 graphs -> 2 per row)
    graphs = []

    # 1 - Bar chart Change %
    fig1 = px.bar(df.sort_values("Change %", ascending=False), x="Coin", y="Change %", color="Change %", color_continuous_scale="RdYlGn")
    graphs.append(("📊 Coin Change % Overview", fig1))

    # 2 - All coins price trend (line per coin)
    line_fig = go.Figure()
    for name, hist in history_data.items():
        line_fig.add_trace(go.Scatter(x=hist["Timestamp"], y=hist["Close"], mode="lines", name=name, line=dict(color=color_map.get(name, "gray"))))
    line_fig.update_layout(height=400, xaxis_title="Timestamp", yaxis_title="Price (USD)")
    graphs.append(("📈 All Coins Price Trend", line_fig))

    # 3 - Correlation heatmap
    price_df = pd.DataFrame({name: hist.set_index("Timestamp")["Close"] for name, hist in history_data.items()})
    corr = price_df.corr()
    heatmap_fig = px.imshow(corr, text_auto=True, aspect="auto", color_continuous_scale="RdBu_r", title="Correlation Matrix of Coin Prices")
    graphs.append(("🔥 Price Correlation Heatmap", heatmap_fig))

    # 4 - Pie chart approx market cap by price
    pie_fig = px.pie(df, names="Coin", values="Price", title="Approximate Market Cap by Price")
    graphs.append(("🥧 Market Cap Proportion (Approx.)", pie_fig))

    # 5 - Box plot price distribution
    box_df = pd.concat([pd.DataFrame({"Coin": name, "Price": hist["Close"]}) for name, hist in history_data.items()])
    box_fig = px.box(box_df, x="Coin", y="Price", points="outliers", title="Price Distribution per Coin")
    graphs.append(("📦 Price Distribution Box Plot", box_fig))

    # 6 - Scatter Price vs % Change
    scatter_fig = px.scatter(df, x="Price", y="Change %", text="Coin", color="Change %", color_continuous_scale="RdYlGn", size="Price", size_max=30, title="Price vs % Change")
    scatter_fig.update_traces(textposition='top center')
    graphs.append(("🔍 Price vs % Change Scatter Plot", scatter_fig))

    # Render two-per-row
    for i in range(0, len(graphs), 2):
        cols = st.columns(2)
        for j, (title, fig) in enumerate(graphs[i:i+2]):
            with cols[j]:
                st.subheader(title)
                st.plotly_chart(fig, use_container_width=True)

# -----------------------------
# DETAILED ANALYSIS PAGE (with hourly/daily returns correctly handled)
# -----------------------------
def detailed_page():
    st.title("🔍 Detailed Coin Analysis")

    # Coin selection (respect existing selected coin memory if present)
    default_coin = st.session_state.get("selected_coin", list(coins.keys())[0])
    try:
        default_index = list(coins.keys()).index(default_coin)
    except Exception:
        default_index = 0
    selected_coin = st.selectbox("Choose a Coin", list(coins.keys()), index=default_index, key="detailed_select")
    symbol = coins[selected_coin]

    # Fetch main df according to user's period/interval selection
    df = fetch_history(symbol, prefer_period=period, prefer_interval=interval)
    if df.empty:
        st.error("No data available.")
        return
    df = ensure_timestamp_column(df)

    # Basic metrics using main df
    latest = df.iloc[-1]
    prev = df.iloc[-2] if len(df) > 1 else latest
    price_change = latest["Close"] - prev["Close"]
    pct_change = (price_change / prev["Close"] * 100) if prev["Close"] != 0 else 0.0

    c1, c2, c3 = st.columns(3)
    c1.metric("Current Price", safe_format(latest["Close"]), f"{price_change:,.2f} ({pct_change:.2f}%)")
    c2.metric("24h High", safe_format(latest.get("High", "N/A")))
    c3.metric("24h Low", safe_format(latest.get("Low", "N/A")))

    # Candlestick with MAs
    st.subheader("📉 Candlestick Chart with Moving Averages")
    fig = go.Figure(data=[go.Candlestick(x=df["Timestamp"], open=df.get("Open"), high=df.get("High"), low=df.get("Low"), close=df["Close"])])
    if len(df) > 20:
        df["MA20"] = df["Close"].rolling(window=20).mean()
        fig.add_trace(go.Scatter(x=df["Timestamp"], y=df["MA20"], mode="lines", name="MA20", line=dict(color="blue")))
    if len(df) > 50:
        df["MA50"] = df["Close"].rolling(window=50).mean()
        fig.add_trace(go.Scatter(x=df["Timestamp"], y=df["MA50"], mode="lines", name="MA50", line=dict(color="orange")))
    fig.update_layout(xaxis_rangeslider_visible=False, height=500)
    st.plotly_chart(fig, use_container_width=True)

    # Volume chart
    st.subheader("📊 Volume Over Time")
    vol_fig = px.bar(df, x="Timestamp", y="Volume", title="Volume Over Time")
    vol_fig.update_layout(height=400)
    st.plotly_chart(vol_fig, use_container_width=True)

    # === Profit / Loss Analysis (FIXED: uses hourly for 24h and daily for 7d/30d) ===
    st.subheader("💹 Profit/Loss Analysis")

    # Daily data (for 7d & 30d)
    df_daily = fetch_history(symbol, prefer_period="3mo", prefer_interval="1d")
    df_daily = ensure_timestamp_column(df_daily)
    if not df_daily.empty:
        df_daily = df_daily.set_index("Timestamp")

    # Hourly data (for last 24h)
    df_hourly = fetch_history(symbol, prefer_period="2d", prefer_interval="1h")
    df_hourly = ensure_timestamp_column(df_hourly)
    if not df_hourly.empty:
        df_hourly = df_hourly.set_index("Timestamp")

    def calc_return(df_idx, days):
        """Calculate return from earliest price >= last_timestamp - days to last price."""
        try:
            if df_idx is None or df_idx.empty:
                return 0.0
            last_ts = df_idx.index[-1]
            past_date = last_ts - pd.Timedelta(days=days)
            # find first index >= past_date
            past_slice = df_idx[df_idx.index >= past_date]
            if len(past_slice) >= 1:
                past_price = past_slice["Close"].iloc[0]
                return (df_idx["Close"].iloc[-1] / past_price) - 1
        except Exception:
            return 0.0
        return 0.0

    # Use hourly for 24h; fallback to main df if hourly empty
    hourly_idx = df_hourly if (not df_hourly.empty) else ensure_timestamp_column(df).set_index("Timestamp")
    daily_idx = df_daily if (not df_daily.empty) else ensure_timestamp_column(df).set_index("Timestamp")

    last_24h = calc_return(hourly_idx, 1)
    last_7d = calc_return(daily_idx, 7)
    last_30d = calc_return(daily_idx, 30)

    c1, c2, c3 = st.columns(3)
    c1.metric("Last 24h", f"{last_24h*100:.2f}%")
    c2.metric("Last 7d", f"{last_7d*100:.2f}%")
    c3.metric("Last 30d", f"{last_30d*100:.2f}%")

    # Distribution of returns
    df_indexed = ensure_timestamp_column(df).set_index("Timestamp")
    df_indexed["Change %"] = df_indexed["Close"].pct_change() * 100
    pnl_fig = px.histogram(df_indexed.dropna(), x="Change %", nbins=50, title="Distribution of Returns")
    st.plotly_chart(pnl_fig, use_container_width=True)

    # Price distribution
    st.subheader("📦 Price Distribution Histogram")
    hist_fig = px.histogram(df_indexed, x="Close", nbins=50, title=f"{selected_coin} Price Distribution")
    st.plotly_chart(hist_fig, use_container_width=True)

    # Comparison with BTC
    st.subheader("🔀 Comparison with BTC")
    if symbol != "BTC-USD":
        btc_df = fetch_history("BTC-USD", prefer_period=period, prefer_interval=interval)
        btc_df = ensure_timestamp_column(btc_df)
        # align by latest timestamps for simple overlay
        min_len = min(len(df), len(btc_df)) if (not btc_df.empty) else len(df)
        comp_fig = go.Figure()
        comp_fig.add_trace(go.Scatter(x=df["Timestamp"].iloc[-min_len:], y=df["Close"].iloc[-min_len:], mode="lines", name=selected_coin))
        if not btc_df.empty:
            comp_fig.add_trace(go.Scatter(x=btc_df["Timestamp"].iloc[-min_len:], y=btc_df["Close"].iloc[-min_len:], mode="lines", name="BTC"))
        comp_fig.update_layout(height=400, xaxis_title="Timestamp", yaxis_title="Price (USD)")
        st.plotly_chart(comp_fig, use_container_width=True)

    # Raw data
    with st.expander("📊 Raw Data"):
        st.dataframe(df_indexed.reset_index())

# -----------------------------
# ROUTING
# -----------------------------
if page == "⚡ Live Feed":
    live_feed_page()
elif page == "🌐 Overview (20 Coins)":
    overview_page()
elif page == "🔍 Detailed Analysis":
    detailed_page()

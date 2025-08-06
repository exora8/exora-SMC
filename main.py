import time
import json
import threading
from collections import deque, Counter
from datetime import datetime, timezone, timedelta
from flask import Flask, Response, request, jsonify
# import pandas as pd  <- REMOVED
from pybit.unified_trading import WebSocket, HTTP

# =============================================================================
# GLOBAL STATE MANAGEMENT
# =============================================================================
CONFIG_FILE_PATH = "chart_config.json"
AI_CONFIG_FILE_PATH = "ai_settings.json" # For storing AI parameters
AUTO_SETTINGS_FILE_PATH = "auto_settings.json" # For storing auto-settings search results

# We use a dictionary to hold the application's state, allowing for dynamic changes.
app_state = {
    "symbol": "BTCUSDT",
    "timeframe": "1",
    "historical_limit": 500,
    "ws_instance": None,
    "ws_thread": None,
    "price_updater_thread": None,       # For 5-second price refreshes
    "stop_threads_event": threading.Event(), # To signal all background threads to stop
    "reconfig_lock": threading.Lock()   # Ensures one reconfiguration at a time
}

def load_app_config():
    """Loads symbol and timeframe from a config file at startup."""
    try:
        with open(CONFIG_FILE_PATH, 'r') as f:
            config = json.load(f)
            if 'symbol' in config and 'timeframe' in config:
                app_state['symbol'] = config['symbol']
                app_state['timeframe'] = config['timeframe']
                print(f"Loaded config: Starting with {app_state['symbol']} on {app_state['timeframe']}m.")
    except (FileNotFoundError, json.JSONDecodeError):
        print("Config file not found or invalid. Using default values.")

def save_app_config(symbol, timeframe):
    """Saves the current symbol and timeframe to the config file."""
    try:
        with open(CONFIG_FILE_PATH, 'w') as f:
            json.dump({'symbol': symbol, 'timeframe': timeframe}, f, indent=4)
            print(f"Saved config: Symbol={symbol}, Timeframe={timeframe}")
    except Exception as e:
        print(f"Error saving config file: {e}")


# This deque will be cleared and refilled when the symbol changes for LIVE data.
# The maxlen is increased slightly to accommodate the historical limit.
ohlc_data = deque(maxlen=app_state["historical_limit"] + 100)
data_lock = threading.Lock()

# Indicator settings remain globally accessible
settings = {
    "isFvgToShow": True, "fvgHistoryNbr": 2, "showFvgLabel": False,
    "reduceMitigatedFvgBox": True, "extendFvgUntilMitigated": True,
    "deleteFvgOnFullMitigation": True, "isStructBodyCandleBreak": True,
    "isCurrentStructToShow": True, "structHistoryNbr": 21
}
settings_update_lock = threading.Lock()
last_settings_update_time = 0

# =============================================================================
# BACKTESTING & TRADING STATE MANAGEMENT
# =============================================================================
backtest_state = {
    "active": False,
    "all_data": [],       # Holds all candles for the entire backtest period
    "current_step": 0,    # Which chunk of data we are on
    "chunk_size": 500,    # How many new candles per "Next" click
    "lookback_size": 500, # Initial candles for SMC calculation
    "lock": threading.Lock()
}

# New state for the auto-backtest feature
auto_backtest_state = {
    "is_running": False,
    "status_message": "Auto backtest is idle.",
    "thread": None,
    "lock": threading.Lock(),
    "max_trades": 800
}


# State for trading feature
TRADES_FILE_PATH = "trades.json"
TRADE_CONTEXT_CANDLES = 50 # Number of candles to save as context before a trade
trade_file_lock = threading.Lock()
auto_settings_file_lock = threading.Lock() # Lock for the new auto_settings.json file

# =============================================================================
# AI TRADING SETTINGS & STATE
# =============================================================================
# This dictionary now holds all AI parameters.
ai_state = {
    # --- Runtime State (Not saved to config) ---
    "is_running": False,
    "status_message": "AI is disabled.",
    "winning_patterns": [],
    "losing_patterns": [],
    "last_trade_time": 0,
    "lock": threading.Lock(),
    "worker_thread": None,
    "http_session": None,
    "pattern_lookback": 20, # Kept as an internal parameter for pattern extraction logic

    # --- AI Settings (Managed by UI and saved to ai_settings.json) ---
    "stop_loss_pct": 11.0,
    "take_profit_pct": 11.0,
    "fee_pct": 0.05,
    "analysis_interval_sec": 5,
    "use_trailing_tp": False,
    "trailing_tp_activation_pct": 0.55,
    "trailing_tp_gap_pct": 0.05,
    "caution_level": 0.55,
    "max_allowed_funding_rate_pct": 0.075,
    "watched_pairs": {"BRETT-USDT": "5m"},
    "max_trades_in_history": 800,
    "refresh_interval_seconds": 1,
    "chart_candle_limit": 500,
    "similarity_threshold_win": 12,
    "similarity_threshold_loss": 12,
    "cooldown_candles_after_trade": 3,
    "is_real_trading": False,
    "bingx_api_key": "",
    "bingx_api_secret": "",
    "leverage": 10,
    "risk_usdt_per_trade": 5.0,
}

# A list of all keys that should be saved to/loaded from the config file.
AI_CONFIG_KEYS = [
    "stop_loss_pct", "take_profit_pct", "fee_pct", "analysis_interval_sec", "use_trailing_tp",
    "trailing_tp_activation_pct", "trailing_tp_gap_pct", "caution_level",
    "max_allowed_funding_rate_pct", "watched_pairs", "max_trades_in_history",
    "refresh_interval_seconds", "chart_candle_limit", "similarity_threshold_win",
    "similarity_threshold_loss", "cooldown_candles_after_trade", "is_real_trading",
    "bingx_api_key", "bingx_api_secret", "leverage", "risk_usdt_per_trade",
]

def load_ai_config():
    """Loads AI settings from the config file at startup."""
    try:
        with open(AI_CONFIG_FILE_PATH, 'r') as f:
            config = json.load(f)
        with ai_state['lock']:
            if 'min_win_to_risk_ratio' in config and 'take_profit_pct' not in config:
                print("Found legacy 'min_win_to_risk_ratio'. Converting to 'take_profit_pct'.")
                sl = config.get('stop_loss_pct', ai_state['stop_loss_pct'])
                ratio = config.get('min_win_to_risk_ratio', 1.0)
                ai_state['take_profit_pct'] = sl * ratio
                config.pop('min_win_to_risk_ratio', None)

            for key in AI_CONFIG_KEYS:
                if key in config:
                    if isinstance(config[key], type(ai_state.get(key))):
                        ai_state[key] = config[key]
                    else:
                        try:
                            ai_state[key] = type(ai_state.get(key))(config[key])
                        except (ValueError, TypeError):
                            print(f"Warning: Type mismatch for '{key}' in config. Using default.")
        print(f"Loaded AI config from {AI_CONFIG_FILE_PATH}.")
    except (FileNotFoundError, json.JSONDecodeError):
        print(f"{AI_CONFIG_FILE_PATH} not found or is invalid. Using default AI values.")
    except Exception as e:
        print(f"Error loading AI config: {e}")


def save_ai_config():
    """Saves the current AI settings to the config file."""
    with ai_state['lock']:
        config_to_save = {key: ai_state.get(key) for key in AI_CONFIG_KEYS}
    try:
        with open(AI_CONFIG_FILE_PATH, 'w') as f:
            json.dump(config_to_save, f, indent=4)
        # print("AI config saved.") # This can be noisy, so it's commented out
    except Exception as e:
        print(f"Error saving AI config file: {e}")


# Load configurations at startup
load_app_config()
load_ai_config()


# =============================================================================
# DYNAMIC HTML CONTENT
# =============================================================================
def generate_html_content(symbol, timeframe, current_ai_state):
    """Generates the HTML content dynamically to reflect the current state."""
    today_date = datetime.now().strftime('%Y-%m-%d')
    is_checked = lambda key: 'checked' if current_ai_state.get(key, False) else ''
    watched_pairs_str = json.dumps(current_ai_state.get('watched_pairs', {}))

    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>SMC Chart: {symbol} ({timeframe}m) - Real-Time with AI Trading</title>
    <style>
        :root {{
            --bg-color: #131722;
            --surface-color: #1e222d;
            --text-color: #d1d4dc;
            --text-secondary-color: #8a91a0;
            --border-color: #2a2e39;
            --primary-accent: #2962ff;
            --primary-accent-hover: #1e4bbf;
            --green-color: #26a69a;
            --red-color: #ef5350;
            --yellow-color: #ffc107;
            --blue-color: #17a2b8;
            --font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Oxygen, Ubuntu, Cantarell, "Fira Sans", "Droid Sans", "Helvetica Neue", sans-serif;
            --header-height: 110px;
        }}
        *, *::before, *::after {{ box-sizing: border-box; }}
        body {{
            font-family: var(--font-family); background-color: var(--bg-color); color: var(--text-color);
            margin: 0; padding-top: var(--header-height); overflow-x: hidden;
        }}
        #chartdiv {{ width: 100%; height: calc(100vh - var(--header-height) - 50px); }}
        .main-content {{ padding: 0 20px; }}
        h1 {{ text-align: center; color: var(--text-color); margin-bottom: 5px; font-weight: 500; }}
        #status {{ text-align: center; font-size: 0.9em; color: var(--text-secondary-color); padding-bottom: 15px; min-height: 1.2em; }}
        .main-header {{
            position: fixed; top: 0; left: 0; width: 100%; background-color: var(--surface-color); padding: 10px 20px;
            border-bottom: 1px solid var(--border-color); box-shadow: 0 2px 10px rgba(0,0,0,0.2);
            display: flex; flex-direction: column; gap: 10px; z-index: 110;
        }}
        .header-row {{ display: flex; align-items: center; justify-content: space-between; gap: 20px; }}
        .header-group {{
            display: flex; align-items: center; gap: 12px; padding: 8px 15px;
            background-color: rgba(0,0,0,0.1); border-radius: 8px; border: 1px solid var(--border-color);
        }}
        .header-group:first-child {{ flex-grow: 1; }}
        .header-group label {{ font-weight: 500; color: var(--text-secondary-color); font-size: 0.9em; }}
        .header-group input, .header-group select {{
            background-color: #333; border: 1px solid var(--border-color); color: var(--text-color);
            border-radius: 4px; padding: 6px 10px; font-size: 0.95em;
        }}
        .header-group input[type="text"] {{ width: 120px; text-transform: uppercase; }}
        .header-group input[type="number"] {{ width: 80px; }}
        .header-group input[type="checkbox"] {{ width: 16px; height: 16px; }}
        .header-group button, .icon-button {{
            background-color: var(--primary-accent); color: white; border: none; padding: 7px 18px;
            border-radius: 4px; cursor: pointer; font-weight: 500; transition: background-color 0.2s, transform 0.1s;
        }}
        .header-group button:hover:not(:disabled) {{ background-color: var(--primary-accent-hover); }}
        .header-group button:active:not(:disabled) {{ transform: scale(0.98); }}
        .header-group button:disabled {{ background-color: #555; cursor: not-allowed; opacity: 0.7; }}
        #startBacktestBtn {{ background-color: var(--green-color); }}
        #autoBacktestBtn {{ background-color: var(--blue-color); }}
        #nextChunkBtn, #stopAutoBacktestBtn {{ background-color: var(--yellow-color); color: var(--bg-color); }}
        #resetToLiveBtn, #short-btn {{ background-color: var(--red-color); }}
        #long-btn {{ background-color: var(--green-color); }}
        .icon-button {{
            padding: 8px; font-size: 20px; line-height: 1; background-color: transparent;
            border: 1px solid var(--border-color); color: var(--text-secondary-color);
        }}
        .icon-button:hover {{ background-color: var(--border-color); color: var(--text-color); }}
        #data-fix-controls input[type="file"]::file-selector-button {{
            background-color: #444; color: #fff; border: 1px solid #666;
            padding: 4px 8px; border-radius: 4px; cursor: pointer; margin-right: 10px;
        }}
        #fix-data-btn {{ background-color: #6f42c1; }}
        .side-panel {{
            position: fixed; top: calc(var(--header-height) + 10px); width: 380px; background-color: var(--surface-color);
            border: 1px solid var(--border-color); border-radius: 8px; padding: 20px; z-index: 101;
            box-shadow: 0 4px 15px rgba(0,0,0,0.3); max-height: calc(100vh - var(--header-height) - 30px);
            overflow-y: auto; transition: transform 0.4s ease-in-out;
        }}
        #settings-panel, #ai-panel, #dashboard-panel {{ right: 15px; transform: translateX(0); }}
        #settings-panel.hidden, #ai-panel.hidden, #dashboard-panel.hidden {{ transform: translateX(calc(100% + 30px)); }}
        #trading-panel {{ left: 15px; width: 280px; transform: translateX(0); }}
        #trading-panel.hidden {{ transform: translateX(calc(-100% - 30px)); }}
        .side-panel h3 {{ margin-top: 0; border-bottom: 1px solid var(--border-color); padding-bottom: 10px; font-weight: 500; }}
        .side-panel h4 {{ margin-top: 15px; margin-bottom: 10px; color: var(--primary-accent); border-bottom: 1px solid var(--border-color); padding-bottom: 5px; font-weight: 500;}}
        .setting-group {{ margin-bottom: 15px; padding-bottom: 10px; border-bottom: 1px solid var(--border-color); }}
        .setting-group:last-child {{ border-bottom: none; }}
        .setting-row {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; }}
        .setting-row label {{ font-size: 0.9em; color: var(--text-secondary-color); flex-basis: 60%; }}
        .setting-row input, .setting-row select, .setting-row textarea {{ background-color: #333; border: 1px solid #555; color: #fff; border-radius: 4px; padding: 6px 8px; font-family: var(--font-family); }}
        .setting-row input[type="checkbox"] {{ height: 16px; width: 16px; flex-basis: auto; }}
        .setting-row input[type="color"] {{ padding: 0; width: 40px; height: 25px; cursor: pointer; border:none;}}
        .setting-row input[type="number"], .setting-row input[type="text"], .setting-row textarea {{ width: 120px; }}
        .setting-row textarea {{ height: 60px; resize: vertical; }}
        #bingx_api_key, #bingx_api_secret {{ width: 220px; }}
        hr {{ border-color: #333; margin: 12px 0; border-style: solid; border-width: 1px 0 0 0;}}
        #ai-status-box {{
            margin-top: 15px; padding: 10px; border-radius: 5px; background-color: var(--bg-color);
            border: 1px solid var(--border-color); font-size: 0.9em; min-height: 40px;
        }}
        #trade-status {{ margin-top: 10px; font-size: 0.9em; text-align: center; min-height: 1.2em; color: var(--yellow-color); }}
        .trade-buttons {{ display: flex; justify-content: space-around; margin-top: 15px; }}
        .trade-buttons button {{ width: 45%; padding: 8px; font-weight: bold; }}

        /* New Dashboard Styles */
        #dashboard-stats {{ display: flex; justify-content: space-around; text-align: center; margin-bottom: 20px; padding: 10px 0; border-bottom: 1px solid var(--border-color); }}
        #dashboard-stats div {{ flex: 1; }}
        #dashboard-stats .stat-value {{ font-size: 1.5em; font-weight: bold; }}
        #dashboard-stats .stat-value.win-rate-good {{ color: var(--green-color); }}
        #dashboard-stats .stat-value.win-rate-bad {{ color: var(--red-color); }}
        #dashboard-stats .stat-label {{ font-size: 0.8em; color: var(--text-secondary-color); text-transform: uppercase; margin-top: 4px; }}
        #pnl-calendar-heatmap {{ display: grid; grid-template-rows: repeat(7, 1fr); grid-auto-flow: column; gap: 4px; padding: 10px 0; }}
        .calendar-day {{ width: 16px; height: 16px; background-color: rgba(255, 255, 255, 0.05); border-radius: 3px; position: relative; }}
        .calendar-day-empty {{ background-color: transparent; }}
        .calendar-day:hover .day-tooltip {{ display: block; opacity: 1; }}
        .day-tooltip {{ display: none; opacity: 0; position: absolute; bottom: 120%; left: 50%; transform: translateX(-50%); background-color: var(--bg-color); color: var(--text-color); padding: 5px 10px; border-radius: 5px; font-size: 0.85em; white-space: nowrap; z-index: 10; border: 1px solid var(--border-color); box-shadow: 0 2px 5px rgba(0,0,0,0.3); transition: opacity 0.2s; }}
    </style>
</head>
<body>
    <header class="main-header">
        <div class="header-row">
            <div class="header-group">
                <label for="symbolInput">Symbol:</label>
                <input type="text" id="symbolInput" value="{symbol}">
                <label for="timeframeSelect">Timeframe:</label>
                <select id="timeframeSelect"><option value="1">1m</option><option value="3">3m</option><option value="5">5m</option><option value="15">15m</option><option value="30">30m</option><option value="60">1H</option><option value="240">4H</option><option value="D">Daily</option></select>
                <button id="loadChartBtn">Load Chart</button>
            </div>
            <div class="header-group">
                <button id="dashboard-toggle" class="icon-button" title="Toggle Trades Dashboard">📊</button>
                <button id="ai-toggle" class="icon-button" title="Toggle AI Trading Panel">🤖</button>
                <button id="settings-toggle" class="icon-button" title="Toggle Settings Panel">⚙️</button>
            </div>
        </div>
        <div class="header-row">
            <div class="header-group">
                <label for="backtestStartDate">Start:</label><input type="date" id="backtestStartDate" value="{today_date}">
                <label for="backtestEndDate">End:</label><input type="date" id="backtestEndDate" value="{today_date}">
                <button id="startBacktestBtn">Start Backtest</button>
                <button id="nextChunkBtn" style="display: none;">Next Chunk</button>
                <button id="resetToLiveBtn" style="display: none;">Reset</button>
            </div>
            <div class="header-group">
                <label for="maxTradesInput" title="Auto-backtest stops after this many simulated trades.">Max Trades:</label>
                <input type="number" id="maxTradesInput" value="{current_ai_state['max_trades_in_history']}" min="10" max="10000" step="10" style="width: 70px;">
                <label for="autoSettingsCheckbox" title="Enable to find the best settings automatically.">Auto Settings:</label>
                <input type="checkbox" id="autoSettingsCheckbox">
                <button id="autoBacktestBtn">Auto Backtest</button>
                <button id="stopAutoBacktestBtn" style="display: none;">Stop</button>
            </div>
             <div class="header-group">
                <label for="broken-data-file" title="Select your trades JSON file.">Fix Data:</label>
                <input type="file" id="broken-data-file" accept=".json" style="width: 250px;">
                <button id="fix-data-btn">Fix & Export</button>
            </div>
        </div>
    </header>

    <div class="main-content">
        <h1>SMC Chart: {symbol} ({timeframe}m)</h1>
        <div id="status">Connecting to data stream...</div>
        <div id="chartdiv"></div>
    </div>

    <div id="dashboard-panel" class="side-panel hidden">
        <h3>Trades Dashboard</h3>
        <div id="dashboard-stats">
            <p>Loading stats...</p>
        </div>
        <div id="pnl-calendar-container">
            <h4>PnL Calendar (% per day)</h4>
            <div id="pnl-calendar-heatmap">
                <p>Loading calendar...</p>
            </div>
        </div>
    </div>
    
    <div id="ai-panel" class="side-panel hidden">
        <h3>AI Settings</h3>
        <form id="ai-settings-form">
            <div class="setting-group">
                <h4>Trading & Risk</h4>
                <div class="setting-row"><label for="risk_usdt_per_trade">Risk USDT per Trade:</label><input type="number" id="risk_usdt_per_trade" value="{current_ai_state['risk_usdt_per_trade']}" step="0.1"></div>
                <div class="setting-row"><label for="take_profit_pct">Take Profit %:</label><input type="number" id="take_profit_pct" value="{current_ai_state['take_profit_pct']}" step="0.01"></div>
                <div class="setting-row"><label for="stop_loss_pct">Stop Loss %:</label><input type="number" id="stop_loss_pct" value="{current_ai_state['stop_loss_pct']}" step="0.01"></div>
                <div class="setting-row"><label for="leverage">Leverage:</label><input type="number" id="leverage" value="{current_ai_state['leverage']}" min="1" step="1"></div>
                <div class="setting-row"><label for="fee_pct">Fee % (per side):</label><input type="number" id="fee_pct" value="{current_ai_state['fee_pct']}" step="0.01"></div>
                <div class="setting-row"><label for="max_allowed_funding_rate_pct">Max Funding Rate %:</label><input type="number" id="max_allowed_funding_rate_pct" value="{current_ai_state['max_allowed_funding_rate_pct']}" step="0.001"></div>
            </div>
            <div class="setting-group">
                <h4>Trailing Take Profit</h4>
                <div class="setting-row"><label for="use_trailing_tp">Use Trailing TP:</label><input type="checkbox" id="use_trailing_tp" {is_checked('use_trailing_tp')}></div>
                <div class="setting-row"><label for="trailing_tp_activation_pct">Activation %:</label><input type="number" id="trailing_tp_activation_pct" value="{current_ai_state['trailing_tp_activation_pct']}" step="0.01"></div>
                <div class="setting-row"><label for="trailing_tp_gap_pct">Gap %:</label><input type="number" id="trailing_tp_gap_pct" value="{current_ai_state['trailing_tp_gap_pct']}" step="0.01"></div>
            </div>
            <div class="setting-group">
                <h4>Strategy & Analysis</h4>
                <div class="setting-row"><label for="similarity_threshold_win">Similarity Threshold (Win):</label><input type="number" id="similarity_threshold_win" value="{current_ai_state['similarity_threshold_win']}" min="1"></div>
                <div class="setting-row"><label for="similarity_threshold_loss">Similarity Threshold (Loss):</label><input type="number" id="similarity_threshold_loss" value="{current_ai_state['similarity_threshold_loss']}" min="1"></div>
                <div class="setting-row"><label for="cooldown_candles_after_trade">Cooldown (Candles):</label><input type="number" id="cooldown_candles_after_trade" value="{current_ai_state['cooldown_candles_after_trade']}" min="0"></div>
                <div class="setting-row"><label for="caution_level">Caution Level:</label><input type="number" id="caution_level" value="{current_ai_state['caution_level']}" step="0.1"></div>
                <div class="setting-row"><label for="watched_pairs">Watched Pairs (JSON):</label><textarea id="watched_pairs">{watched_pairs_str}</textarea></div>
            </div>
            <div class="setting-group">
                <h4>System & API</h4>
                <div class="setting-row"><label for="is_real_trading">Enable Real Trading:</label><input type="checkbox" id="is_real_trading" {is_checked('is_real_trading')}></div>
                <div class="setting-row"><label for="bingx_api_key">BingX API Key:</label><input type="password" id="bingx_api_key" value="{current_ai_state['bingx_api_key']}"></div>
                <div class="setting-row"><label for="bingx_api_secret">BingX API Secret:</label><input type="password" id="bingx_api_secret" value="{current_ai_state['bingx_api_secret']}"></div>
                <div class="setting-row"><label for="analysis_interval_sec">Analysis Interval (s):</label><input type="number" id="analysis_interval_sec" value="{current_ai_state['analysis_interval_sec']}" min="1"></div>
                <div class="setting-row"><label for="refresh_interval_seconds">Refresh Interval (s):</label><input type="number" id="refresh_interval_seconds" value="{current_ai_state['refresh_interval_seconds']}" min="1"></div>
                <div class="setting-row"><label for="chart_candle_limit">Chart Candle Limit:</label><input type="number" id="chart_candle_limit" value="{current_ai_state['chart_candle_limit']}" min="50"></div>
                <div class="setting-row"><label for="max_trades_in_history">Max Trades in History:</label><input type="number" id="max_trades_in_history" value="{current_ai_state['max_trades_in_history']}" min="10"></div>
            </div>
        </form>
        <p style="font-size: 0.8em; color: var(--yellow-color); margin-top: 5px; text-align: center;">Settings are saved automatically on change.</p>
        <button id="toggle-ai-btn" style="width: 100%; padding: 10px; font-size: 1.1em; background-color: var(--green-color); border:none; color:white; border-radius:4px; cursor:pointer; margin-top: 10px;">Enable AI</button>
        <div id="ai-status-box">AI is currently disabled.</div>
    </div>

    <div id="trading-panel" class="side-panel hidden">
        <h3>Backtest Trading</h3>
        <div id="trade-entry-section" style="margin-bottom:15px; padding-bottom:10px; border-bottom:1px solid #333;">
            <p style="font-size: 0.9em; color: #ccc; margin-top:0; margin-bottom: 12px;">Click a candle or enter time to set entry.</p>
            <div class="setting-row"><label for="entry-date">Date:</label><input type="date" id="entry-date"></div>
            <div class="setting-row"><label for="entry-time">Time:</label><input type="time" id="entry-time" step="1"></div>
        </div>
        <div class="setting-row"><label for="tp-percent">TP %:</label><input type="number" id="tp-percent" value="11.0" step="0.1"></div>
        <div class="setting-row"><label for="sl-percent">SL %:</label><input type="number" id="sl-percent" value="11.0" step="0.1"></div>
        <div class="trade-buttons"><button id="long-btn">Long</button><button id="short-btn">Short</button></div>
        <div id="trade-status"></div>
    </div>
    
    <div id="settings-panel" class="side-panel hidden">
        <h3>Indicator Settings</h3>
        <div class="setting-group"><h4>Fair Value Gap (FVG)</h4><div class="setting-row"><label for="isFvgToShow">Show FVG</label><input type="checkbox" id="isFvgToShow" checked></div><div class="setting-row"><label for="fvgHistoryNbr">Number of FVG</label><input type="number" id="fvgHistoryNbr" value="2" min="1" max="50"></div><div class="setting-row"><label for="showFvgLabel">Show 'FVG' Label</label><input type="checkbox" id="showFvgLabel"></div><div class="setting-row"><label for="reduceMitigatedFvgBox">Reduce Mitigated Box</label><input type="checkbox" id="reduceMitigatedFvgBox" checked></div><div class="setting-row"><label for="extendFvgUntilMitigated">Extend Until Mitigated</label><input type="checkbox" id="extendFvgUntilMitigated" checked></div><div class="setting-row"><label for="deleteFvgOnFullMitigation">Delete on Full Mitigation</label><input type="checkbox" id="deleteFvgOnFullMitigation" checked></div><hr><div class="setting-row"><label for="bullishFvgColor">Bullish FVG</label><input type="color" id="bullishFvgColor" value="#008000"></div><div class="setting-row"><label for="bearishFvgColor">Bearish FVG</label><input type="color" id="bearishFvgColor" value="#ff0000"></div><div class="setting-row"><label for="mitigatedFvgColor">Mitigated FVG</label><input type="color" id="mitigatedFvgColor" value="#808080"></div></div>
        <div class="setting-group"><h4>Structures</h4><div class="setting-row"><label for="isCurrentStructToShow">Display Current Structure</label><input type="checkbox" id="isCurrentStructToShow" checked></div><div class="setting-row"><label for="isStructBodyCandleBreak">Break with Candle's Body</label><input type="checkbox" id="isStructBodyCandleBreak" checked></div><div class="setting-row"><label for="structHistoryNbr">Number of breaks</label><input type="number" id="structHistoryNbr" value="21" min="1" max="50"></div><hr><div class="setting-row"><label for="currentStructColor">Current Structure Color</label><input type="color" id="currentStructColor" value="#0000ff"></div><div class="setting-row"><label for="currentStructWidth">Current Structure Width</label><input type="number" id="currentStructWidth" value="2" min="1" max="5"></div><hr><div class="setting-row"><label for="bullishBosColor">Bullish BOS Color</label><input type="color" id="bullishBosColor" value="#c0c0c0"></div><div class="setting-row"><label for="bearishBosColor">Bearish BOS Color</label><input type="color" id="bearishBosColor" value="#c0c0c0"></div><hr><div class="setting-row"><label for="bullishChochColor">Bullish CHoCH Color</label><input type="color" id="bullishChochColor" value="#ffff00"></div><div class="setting-row"><label for="bearishChochColor">Bearish CHoCH Color</label><input type="color" id="bearishChochColor" value="#ffff00"></div></div>
    </div>

    <script src="https://cdn.amcharts.com/lib/5/index.js"></script>
    <script src="https://cdn.amcharts.com/lib/5/xy.js"></script>
    <script src="https://cdn.amcharts.com/lib/5/themes/Animated.js"></script>
    <script src="https://cdn.amcharts.com/lib/5/themes/Dark.js"></script>
    <script>
    am5.ready(function() {{
        document.getElementById('timeframeSelect').value = "{timeframe}";
        var root = am5.Root.new("chartdiv");
        const myTheme = am5.Theme.new(root);
        myTheme.rule("body").setAll({{
          backgroundColor: am5.color(getComputedStyle(document.documentElement).getPropertyValue('--bg-color')),
          fontFamily: getComputedStyle(document.documentElement).getPropertyValue('--font-family')
        }});
        myTheme.rule("Label").setAll({{
          fill: am5.color(getComputedStyle(document.documentElement).getPropertyValue('--text-color'))
        }});
        root.setThemes([am5themes_Animated.new(root), am5themes_Dark.new(root), myTheme]);

        var chart = root.container.children.push(am5xy.XYChart.new(root, {{ panX: true, panY: false, wheelX: "panX", wheelY: "zoomX", wheelStep: 0.2 }}));
        let baseInterval;
        let timeframeInt = parseInt("{timeframe}");
        if ("{timeframe}" === "D") baseInterval = {{ timeUnit: "day", count: 1 }};
        else baseInterval = {{ timeUnit: "minute", count: timeframeInt }};
        var xAxis = chart.xAxes.push(am5xy.DateAxis.new(root, {{ baseInterval: baseInterval, renderer: am5xy.AxisRendererX.new(root, {{ minGridDistance: 70 }}), tooltip: am5.Tooltip.new(root, {{}}) }}));
        var yAxis = chart.yAxes.push(am5xy.ValueAxis.new(root, {{ renderer: am5xy.AxisRendererY.new(root, {{}}), tooltip: am5.Tooltip.new(root, {{}}) }}));
        var candlestickSeries = chart.series.push(am5xy.CandlestickSeries.new(root, {{ name: "OHLC", xAxis: xAxis, yAxis: yAxis, valueYField: "close", openValueYField: "open", highValueYField: "high", lowValueYField: "low", valueXField: "date", tooltip: am5.Tooltip.new(root, {{ labelText: "O:{{openValueY}} H:{{highValueY}} L:{{lowValueY}} C:{{valueY}}" }}) }}));
        candlestickSeries.data.processor = am5.DataProcessor.new(root, {{ dateFields: ["date"], dateFormat: "x" }});
        
        function createStructureZoneSeries(labelText) {{ const series = chart.series.push(am5xy.ColumnSeries.new(root, {{ xAxis: xAxis, yAxis: yAxis, openValueXField: "start_date", valueXField: "end_date", openValueYField: "bottom_price", valueYField: "top_price", strokeWidth: 1, fillOpacity: 0.25 }})); series.columns.template.set("tooltipText", `${{labelText}}: {{openValueY}} - {{valueY}}`); series.bullets.push(() => am5.Bullet.new(root, {{ locationX: 0.05, locationY: 0, sprite: am5.Label.new(root, {{ text: labelText, fill: series.get("stroke"), fontSize: "0.8em", fontWeight: "bold", centerX: am5.p0, dy: -12 }}) }})); return series; }}
        var bullishBosSeries = createStructureZoneSeries("BOS"); var bearishBosSeries = createStructureZoneSeries("BOS"); var bullishChochSeries = createStructureZoneSeries("CHoCH"); var bearishChochSeries = createStructureZoneSeries("CHoCH");
        function createFvgSeries() {{ const series = chart.series.push(am5xy.ColumnSeries.new(root, {{ xAxis: xAxis, yAxis: yAxis, openValueXField: "start_date", valueXField: "end_date", openValueYField: "bottom_price", valueYField: "top_price", strokeWidth: 0, fillOpacity: 0.2 }})); series.columns.template.set("tooltipText", "FVG: {{openValueY}} - {{valueY}}"); series.bullets.push(() => am5.Bullet.new(root, {{ locationY: 0.5, sprite: am5.Label.new(root, {{ text: "FVG", fill: am5.color(0xffffff), fontSize: "0.7em", centerX: am5.p50, centerY: am5.p50, populateText: true }}) }})); return series; }}
        var bullishFvgSeries = createFvgSeries(); var bearishFvgSeries = createFvgSeries(); var mitigatedFvgSeries = createFvgSeries();
        chart.set("scrollbarX", am5.Scrollbar.new(root, {{ orientation: "horizontal" }}));
        chart.set("cursor", am5xy.XYCursor.new(root, {{ behavior: "panX" }})); 

        const statusDiv = document.getElementById('status');
        window.lastIndicatorData = null;
        
        const tradingPanel = document.getElementById('trading-panel');
        const longBtn = document.getElementById('long-btn');
        const shortBtn = document.getElementById('short-btn');
        const tradeStatus = document.getElementById('trade-status');

        candlestickSeries.columns.template.events.on("click", function(ev) {{
            if (tradingPanel.classList.contains('hidden')) return;
            const dataItem = ev.target.dataItem;
            if (dataItem) {{
                const candleDate = new Date(dataItem.dataContext.date);
                const year = candleDate.getFullYear();
                const month = (candleDate.getMonth() + 1).toString().padStart(2, '0');
                const day = candleDate.getDate().toString().padStart(2, '0');
                document.getElementById('entry-date').value = `${{year}}-${{month}}-${{day}}`;
                const hours = candleDate.getHours().toString().padStart(2, '0');
                const minutes = candleDate.getMinutes().toString().padStart(2, '0');
                const seconds = candleDate.getSeconds().toString().padStart(2, '0');
                document.getElementById('entry-time').value = `${{hours}}:${{minutes}}:${{seconds}}`;
                tradeStatus.textContent = `Entry time set to ${{candleDate.toLocaleString()}}`;
                tradeStatus.style.color = 'var(--yellow-color)';
            }}
        }});
        
        function sendSettingsToServer() {{ const settings = {{ isFvgToShow: document.getElementById('isFvgToShow').checked, fvgHistoryNbr: parseInt(document.getElementById('fvgHistoryNbr').value), showFvgLabel: document.getElementById('showFvgLabel').checked, reduceMitigatedFvgBox: document.getElementById('reduceMitigatedFvgBox').checked, extendFvgUntilMitigated: document.getElementById('extendFvgUntilMitigated').checked, deleteFvgOnFullMitigation: document.getElementById('deleteFvgOnFullMitigation').checked, isStructBodyCandleBreak: document.getElementById('isStructBodyCandleBreak').checked, isCurrentStructToShow: document.getElementById('isCurrentStructToShow').checked, structHistoryNbr: parseInt(document.getElementById('structHistoryNbr').value) }}; fetch('/update-settings', {{ method: 'POST', headers: {{ 'Content-Type': 'application/json' }}, body: JSON.stringify(settings) }}).catch(err => console.error("Failed to update settings:", err)); }}
        function applyVisualSettings() {{ bullishBosSeries.setAll({{ stroke: am5.color(document.getElementById('bullishBosColor').value), fill: am5.color(document.getElementById('bullishBosColor').value) }}); bearishBosSeries.setAll({{ stroke: am5.color(document.getElementById('bearishBosColor').value), fill: am5.color(document.getElementById('bearishBosColor').value) }}); bullishChochSeries.setAll({{ stroke: am5.color(document.getElementById('bullishChochColor').value), fill: am5.color(document.getElementById('bullishChochColor').value) }}); bearishChochSeries.setAll({{ stroke: am5.color(document.getElementById('bearishChochColor').value), fill: am5.color(document.getElementById('bearishChochColor').value) }}); [bullishBosSeries, bearishBosSeries, bullishChochSeries, bearishChochSeries].forEach(series => {{ series.bullets.getIndex(0).get("sprite").set("fill", series.get("stroke")); }}); bullishFvgSeries.setAll({{ fill: am5.color(document.getElementById('bullishFvgColor').value), stroke: am5.color(document.getElementById('bullishFvgColor').value) }}); bearishFvgSeries.setAll({{ fill: am5.color(document.getElementById('bearishFvgColor').value), stroke: am5.color(document.getElementById('bearishFvgColor').value) }}); mitigatedFvgSeries.setAll({{ fill: am5.color(document.getElementById('mitigatedFvgColor').value), stroke: am5.color(document.getElementById('mitigatedFvgColor').value) }}); const showLabels = document.getElementById('showFvgLabel').checked; [bullishFvgSeries, bearishFvgSeries, mitigatedFvgSeries].forEach(series => series.bullets.each(bullet => bullet.get("sprite").set("visible", showLabels))); if (window.lastIndicatorData) {{ drawIndicators(window.lastIndicatorData); }} }}
        function drawIndicators(data) {{ window.lastIndicatorData = data; const lastCandleDate = data.ohlc.length > 0 ? data.ohlc[data.ohlc.length - 1].date : new Date().getTime(); yAxis.axisRanges.clear(); bullishBosSeries.data.setAll([]); bearishBosSeries.data.setAll([]); bullishChochSeries.data.setAll([]); bearishChochSeries.data.setAll([]); bullishFvgSeries.data.setAll([]); bearishFvgSeries.data.setAll([]); mitigatedFvgSeries.data.setAll([]); if (data.fvgs && document.getElementById('isFvgToShow').checked) {{ let bullishFvgs = [], bearishFvgs = [], mitigatedFvgs = []; data.fvgs.forEach(fvg => {{ if (fvg.end_date === null) fvg.end_date = lastCandleDate + 1000 * 60 * 500; if (fvg.mitigated) mitigatedFvgs.push(fvg); else if (fvg.type === 'bullish') bullishFvgs.push(fvg); else bearishFvgs.push(fvg); }}); bullishFvgSeries.data.setAll(bullishFvgs); bearishFvgSeries.data.setAll(bearishFvgs); mitigatedFvgSeries.data.setAll(mitigatedFvgs); }} if (data.structures) {{ let bb_data = [], be_b_data = [], bc_data = [], be_c_data = []; data.structures.forEach(line => {{ if (document.getElementById('isCurrentStructToShow').checked && (line.label === "Current High" || line.label === "Current Low")) {{ let axisRange = yAxis.createAxisRange(yAxis.makeDataItem({{ value: line.price }})); axisRange.get("grid").setAll({{ stroke: am5.color(document.getElementById('currentStructColor').value), strokeOpacity: 0.9, strokeWidth: parseInt(document.getElementById('currentStructWidth').value) }}); }} else if (line.label === "BOS") {{ if (line.type === 'bullish_break') bb_data.push(line); else be_b_data.push(line); }} else if (line.label === "CHoCH") {{ if(line.type === 'bullish_break') bc_data.push(line); else be_c_data.push(line); }} }}); bullishBosSeries.data.setAll(bb_data); bearishBosSeries.data.setAll(be_b_data); bullishChochSeries.data.setAll(bc_data); bearishChochSeries.data.setAll(be_c_data); }} }}
        
        function renderChartData(data) {{
            if (data.ohlc && data.ohlc.length > 0) {{
                candlestickSeries.data.setAll(data.ohlc);
                drawIndicators(data);
                const firstDate = new Date(data.ohlc[0].date).toLocaleString();
                const lastDate = new Date(data.ohlc[data.ohlc.length-1].date).toLocaleString();
                statusDiv.innerHTML = `Displaying backtest data from <span style="color: #fff;">${{firstDate}}</span> to <span style="color: #fff;">${{lastDate}}</span>`;
            }} else if (data.error) {{
                 statusDiv.textContent = `Error: ${{data.error}}`; statusDiv.style.color = 'var(--red-color)';
            }}
        }}

        var eventSource = new EventSource('/stream-data');
        eventSource.onopen = e => {{ statusDiv.textContent = `Connected to {symbol} data stream. Waiting for data...`; statusDiv.style.color = 'var(--green-color)'; }};
        eventSource.onmessage = event => {{
            const data = JSON.parse(event.data);
            if (data.ohlc && data.ohlc.length > 0) {{
                candlestickSeries.data.setAll(data.ohlc);
                drawIndicators(data);
                const lastCandleTime = new Date(data.ohlc[data.ohlc.length-1].date).toLocaleString();
                statusDiv.innerHTML = `Last update: <span style="color: #fff;">${{lastCandleTime}}</span>`;
            }} else if (data.error) {{
                 statusDiv.textContent = `Error: ${{data.error}}`; statusDiv.style.color = 'var(--red-color)';
                 eventSource.close();
            }}
        }};
        eventSource.onerror = e => {{ statusDiv.textContent = 'Connection to data stream lost... Retrying.'; statusDiv.style.color = 'var(--red-color)'; }};
        
        document.querySelectorAll('#settings-panel input').forEach(input => {{ input.addEventListener('change', () => {{ sendSettingsToServer(); applyVisualSettings(); }}); }});
        
        // Panel Toggling Logic
        const settingsPanel = document.getElementById('settings-panel');
        const aiPanel = document.getElementById('ai-panel');
        const dashboardPanel = document.getElementById('dashboard-panel');

        document.getElementById('settings-toggle').addEventListener('click', () => {{
            settingsPanel.classList.toggle('hidden');
            if(!aiPanel.classList.contains('hidden')) aiPanel.classList.add('hidden');
            if(!dashboardPanel.classList.contains('hidden')) dashboardPanel.classList.add('hidden');
        }});
        document.getElementById('ai-toggle').addEventListener('click', () => {{
            aiPanel.classList.toggle('hidden');
            if(!settingsPanel.classList.contains('hidden')) settingsPanel.classList.add('hidden');
            if(!dashboardPanel.classList.contains('hidden')) dashboardPanel.classList.add('hidden');
        }});
        document.getElementById('dashboard-toggle').addEventListener('click', () => {{
            dashboardPanel.classList.toggle('hidden');
            if(!settingsPanel.classList.contains('hidden')) settingsPanel.classList.add('hidden');
            if(!aiPanel.classList.contains('hidden')) aiPanel.classList.add('hidden');
            
            // Fetch data only when opening the panel for the first time
            if (!dashboardPanel.classList.contains('hidden') && !dashboardPanel.dataset.loaded) {{
                loadDashboardData();
                dashboardPanel.dataset.loaded = 'true';
            }}
        }});
        
        document.getElementById('loadChartBtn').addEventListener('click', () => {{
            const symbol = document.getElementById('symbolInput').value.toUpperCase();
            const timeframe = document.getElementById('timeframeSelect').value;
            statusDiv.textContent = `Loading new chart for ${{symbol}}...`;
            statusDiv.style.color = 'var(--yellow-color)';
            window.location.href = `/?symbol=${{symbol}}&timeframe=${{timeframe}}`;
        }});

        const startBtn = document.getElementById('startBacktestBtn');
        const nextBtn = document.getElementById('nextChunkBtn');
        const resetBtn = document.getElementById('resetToLiveBtn');
        const autoBtn = document.getElementById('autoBacktestBtn');
        const stopAutoBtn = document.getElementById('stopAutoBacktestBtn');
        const liveControls = [document.getElementById('loadChartBtn'), document.getElementById('symbolInput'), document.getElementById('timeframeSelect')];
        let autoBacktestInterval = null;

        function setBacktestMode(active) {{
            longBtn.disabled = !active;
            shortBtn.disabled = !active;
            if (active) {{
                if (eventSource) {{ eventSource.close(); }}
                liveControls.forEach(el => el.disabled = true);
                startBtn.style.display = 'none';
                autoBtn.style.display = 'none';
                nextBtn.style.display = 'inline-block';
                resetBtn.style.display = 'inline-block';
                tradingPanel.classList.remove('hidden');
                tradeStatus.textContent = 'Backtest active. Enter trade time.';
            }} else {{
                liveControls.forEach(el => el.disabled = false);
                startBtn.style.display = 'inline-block';
                autoBtn.style.display = 'inline-block';
                nextBtn.style.display = 'none';
                resetBtn.style.display = 'none';
                tradingPanel.classList.add('hidden');
            }}
        }}
        setBacktestMode(false);

        startBtn.addEventListener('click', () => {{
            const payload = {{ symbol: document.getElementById('symbolInput').value.toUpperCase(), timeframe: document.getElementById('timeframeSelect').value, start_date: document.getElementById('backtestStartDate').value, end_date: document.getElementById('backtestEndDate').value, }};
            statusDiv.textContent = 'Starting backtest... Fetching historical data. This may take a moment.';
            statusDiv.style.color = 'var(--yellow-color)';
            startBtn.disabled = true; autoBtn.disabled = true;
            fetch('/backtest/start', {{ method: 'POST', headers: {{ 'Content-Type': 'application/json' }}, body: JSON.stringify(payload) }})
            .then(response => response.json())
            .then(data => {{
                if (data.error) {{
                    statusDiv.textContent = `Error: ${{data.error}}`; statusDiv.style.color = 'var(--red-color)'; startBtn.disabled = false; autoBtn.disabled = false;
                }} else {{
                    setBacktestMode(true); renderChartData(data);
                }}
            }}).catch(err => {{ statusDiv.textContent = `Failed to start backtest: ${{err}}`; statusDiv.style.color = 'var(--red-color)'; startBtn.disabled = false; autoBtn.disabled = false; }});
        }});

        nextBtn.addEventListener('click', () => {{
            statusDiv.textContent = 'Loading next candle chunk...'; statusDiv.style.color = 'var(--yellow-color)'; nextBtn.disabled = true;
            fetch('/backtest/next', {{ method: 'POST' }})
            .then(response => response.json())
            .then(data => {{
                nextBtn.disabled = false;
                if(data.error) {{ statusDiv.textContent = `Error: ${{data.error}}`; statusDiv.style.color = 'var(--red-color)';
                }} else {{
                    renderChartData(data);
                    if (data.is_complete) {{ statusDiv.innerHTML += '<br><strong style="color: var(--green-color);">Backtest Complete!</strong>'; nextBtn.disabled = true; }}
                }}
            }}).catch(err => {{ statusDiv.textContent = `Failed to get next chunk: ${{err}}`; statusDiv.style.color = 'var(--red-color)'; nextBtn.disabled = false; }});
        }});

        resetBtn.addEventListener('click', () => {{ window.location.href = window.location.pathname + `?symbol={app_state['symbol']}&timeframe={app_state['timeframe']}`; }});

        autoBtn.addEventListener('click', () => {{
            const payload = {{ 
                symbol: document.getElementById('symbolInput').value.toUpperCase(), 
                timeframe: document.getElementById('timeframeSelect').value, 
                start_date: document.getElementById('backtestStartDate').value, 
                end_date: document.getElementById('backtestEndDate').value,
                max_trades: parseInt(document.getElementById('maxTradesInput').value),
                auto_settings_enabled: document.getElementById('autoSettingsCheckbox').checked
            }};
            statusDiv.textContent = 'Starting auto backtest...';
            statusDiv.style.color = 'var(--yellow-color)';
            startBtn.disabled = true; autoBtn.disabled = true;

            fetch('/backtest/auto/start', {{ method: 'POST', headers: {{ 'Content-Type': 'application/json' }}, body: JSON.stringify(payload) }})
                .then(res => res.json())
                .then(data => {{
                    if (data.error) {{
                        statusDiv.textContent = `Error: ${{data.error}}`; statusDiv.style.color = 'var(--red-color)';
                        startBtn.disabled = false; autoBtn.disabled = false;
                    }} else {{
                        statusDiv.textContent = data.status;
                        autoBtn.style.display = 'none';
                        stopAutoBtn.style.display = 'inline-block';
                        if (!autoBacktestInterval) {{
                            autoBacktestInterval = setInterval(fetchAutoBacktestStatus, 2000);
                        }}
                    }}
                }}).catch(err => {{
                    statusDiv.textContent = `Error: ${{err}}`; statusDiv.style.color = 'var(--red-color)';
                    startBtn.disabled = false; autoBtn.disabled = false;
                }});
        }});

        stopAutoBtn.addEventListener('click', () => {{
            fetch('/backtest/auto/stop', {{ method: 'POST' }})
            .then(res => res.json())
            .then(data => {{
                statusDiv.textContent = data.status;
                stopAutoBtn.disabled = true;
            }});
        }});

        function fetchAutoBacktestStatus() {{
            fetch('/backtest/auto/status')
                .then(res => res.json())
                .then(data => {{
                    statusDiv.textContent = data.status_message;
                    statusDiv.style.color = '#e0e0e0';
                    if (!data.is_running) {{
                        clearInterval(autoBacktestInterval);
                        autoBacktestInterval = null;
                        startBtn.disabled = false; autoBtn.disabled = false;
                        stopAutoBtn.disabled = false;
                        autoBtn.style.display = 'inline-block';
                        stopAutoBtn.style.display = 'none';
                        if (data.status_message.includes("APPLIED and SAVED") || data.status_message.includes("Best") || data.status_message.includes("Complete") || data.status_message.includes("limit reached")) {{
                            statusDiv.style.color = 'var(--green-color)';
                        }} else if (data.status_message.includes("stopped")) {{
                            statusDiv.style.color = 'var(--yellow-color)';
                        }}

                        // Refresh page to see new settings in the panel
                        if (data.status_message.includes("APPLIED and SAVED")) {{
                           setTimeout(() => window.location.reload(), 2000);
                        }}
                    }}
                }});
        }}

        function placeTrade(direction) {{
            const dateValue = document.getElementById('entry-date').value;
            const timeValue = document.getElementById('entry-time').value;
            if (!dateValue || !timeValue) {{
                tradeStatus.textContent = 'Error: Please select an entry date and time.';
                tradeStatus.style.color = 'var(--red-color)';
                return;
            }}
            
            const entryDate = new Date(`${{dateValue}}T${{timeValue}}`);
            if (isNaN(entryDate.getTime())) {{
                tradeStatus.textContent = 'Error: Invalid date or time format.';
                tradeStatus.style.color = 'var(--red-color)';
                return;
            }}
            const entryTimestamp = entryDate.getTime();

            const tpPercent = document.getElementById('tp-percent').value;
            const slPercent = document.getElementById('sl-percent').value;
            if (!tpPercent || !slPercent || tpPercent <= 0 || slPercent <= 0) {{
                tradeStatus.textContent = 'Error: TP/SL must be > 0.'; tradeStatus.style.color = 'var(--red-color)'; return;
            }}
            const payload = {{ entry_timestamp: entryTimestamp, direction: direction, tp_pct: parseFloat(tpPercent), sl_pct: parseFloat(slPercent) }};
            longBtn.disabled = true; shortBtn.disabled = true;
            tradeStatus.textContent = `Simulating ${{direction}} trade...`; tradeStatus.style.color = 'var(--yellow-color)';

            fetch('/trade/open', {{ method: 'POST', headers: {{ 'Content-Type': 'application/json' }}, body: JSON.stringify(payload) }})
            .then(response => response.json())
            .then(data => {{
                if (data.error) {{
                    tradeStatus.textContent = `Error: ${{data.error}}`; tradeStatus.style.color = 'var(--red-color)';
                }} else {{
                    tradeStatus.textContent = data.message; 
                    tradeStatus.style.color = data.outcome === 'win' ? 'var(--green-color)' : 'var(--red-color)';
                }}
                setTimeout(() => {{
                   longBtn.disabled = false; shortBtn.disabled = false;
                }}, 2000);
            }})
            .catch(err => {{
                tradeStatus.textContent = `Request Failed: ${{err}}`; tradeStatus.style.color = 'var(--red-color)';
                longBtn.disabled = false; shortBtn.disabled = false;
            }});
        }}
        longBtn.addEventListener('click', () => placeTrade('long'));
        shortBtn.addEventListener('click', () => placeTrade('short'));

        const aiSettingsForm = document.getElementById('ai-settings-form');
        const toggleAiBtn = document.getElementById('toggle-ai-btn');
        const aiStatusBox = document.getElementById('ai-status-box');
        let isAiRunning = false;
        let aiStatusInterval;
        let saveSettingsTimeout;
        
        function getAiSettingsFromForm() {{
            const formData = new FormData(aiSettingsForm);
            const data = {{}};
            const keys = {json.dumps(AI_CONFIG_KEYS)};
            
            for (const key of keys) {{
                const el = document.getElementById(key);
                if (!el) continue;

                if (el.type === 'checkbox') {{
                    data[key] = el.checked;
                }} else if (el.type === 'number') {{
                    data[key] = parseFloat(el.value);
                }} else if (el.id === 'watched_pairs') {{
                    try {{
                        data[key] = JSON.parse(el.value);
                    }} catch (e) {{
                        console.error("Invalid JSON in watched_pairs");
                        data[key] = {{}};
                    }}
                }} else {{
                    data[key] = el.value;
                }}
            }}
            return data;
        }}

        function saveAiSettings() {{
            const settings = getAiSettingsFromForm();
            fetch('/ai/settings/update', {{
                method: 'POST',
                headers: {{'Content-Type': 'application/json'}},
                body: JSON.stringify(settings)
            }});
        }}

        aiSettingsForm.addEventListener('change', () => {{
            clearTimeout(saveSettingsTimeout);
            saveSettingsTimeout = setTimeout(saveAiSettings, 500);
        }});
        
        toggleAiBtn.addEventListener('click', () => {{
            isAiRunning = !isAiRunning;
            const payload = {{ run: isAiRunning }};

            fetch('/ai/control', {{
                method: 'POST',
                headers: {{ 'Content-Type': 'application/json' }},
                body: JSON.stringify(payload)
            }})
            .then(res => res.json())
            .then(data => {{
                if (data.error) {{
                    isAiRunning = false;
                    alert(`AI Error: ${{data.error}}`);
                }}
                updateAiUiState();
            }});
        }});

        function updateAiUiState() {{
            const formElements = aiSettingsForm.elements;

            if (isAiRunning) {{
                toggleAiBtn.textContent = 'Disable AI';
                toggleAiBtn.style.backgroundColor = 'var(--red-color)';
                for(let i = 0; i < formElements.length; i++){{
                    formElements[i].disabled = true;
                }}
                if (!aiStatusInterval) {{
                    aiStatusInterval = setInterval(fetchAiStatus, 2000);
                }}
            }} else {{
                toggleAiBtn.textContent = 'Enable AI';
                toggleAiBtn.style.backgroundColor = 'var(--green-color)';
                for(let i = 0; i < formElements.length; i++){{
                    formElements[i].disabled = false;
                }}
                if (aiStatusInterval) {{
                    clearInterval(aiStatusInterval);
                    aiStatusInterval = null;
                }}
                aiStatusBox.textContent = "AI is disabled.";
                aiStatusBox.style.color = "#ccc";
            }}
        }}

        function fetchAiStatus() {{
            fetch('/ai/status')
                .then(res => res.json())
                .then(data => {{
                    aiStatusBox.textContent = data.status_message || "Fetching status...";
                    if(data.status_message && data.status_message.includes("ERROR")) {{
                        aiStatusBox.style.color = "var(--red-color)";
                    }} else if (data.status_message && (data.status_message.includes("Trade") || data.status_message.includes("triggered"))) {{
                        aiStatusBox.style.color = "var(--green-color)";
                    }} else {{
                        aiStatusBox.style.color = "var(--text-color)";
                    }}
                    if (isAiRunning && !data.is_running) {{
                        isAiRunning = false;
                        updateAiUiState();
                    }}
                }});
        }}

        document.getElementById('fix-data-btn').addEventListener('click', () => {{
            const fileInput = document.getElementById('broken-data-file');
            const file = fileInput.files[0];
            const timeframe = document.getElementById('timeframeSelect').value;
            const fixBtn = document.getElementById('fix-data-btn');

            if (!file) {{ alert('Please select a JSON file to fix.'); return; }}

            fixBtn.disabled = true;
            statusDiv.textContent = `Processing '${{file.name}}'...`;
            statusDiv.style.color = 'var(--yellow-color)';
            fixBtn.textContent = 'Processing...';

            const formData = new FormData();
            formData.append('file', file);
            formData.append('timeframe', timeframe);

            fetch('/fix-broken-data', {{ method: 'POST', body: formData }})
            .then(response => {{
                if (!response.ok) return response.json().then(err => {{ throw new Error(err.error || 'Unknown server error'); }});
                return response.json();
            }})
            .then(fixedData => {{
                statusDiv.textContent = 'Data processed successfully! Preparing download...';
                statusDiv.style.color = 'var(--green-color)';
                const blob = new Blob([JSON.stringify(fixedData, null, 4)], {{ type: 'application/json' }});
                const url = URL.createObjectURL(blob);
                const a = document.createElement('a');
                a.style.display = 'none';
                a.download = `${{file.name.replace(/\.json$/i, '')}}_fixed.json`;
                a.href = url;
                document.body.appendChild(a); a.click(); document.body.removeChild(a);
                URL.revokeObjectURL(url);
                alert('Data fixed! Your download should start automatically.');
            }})
            .catch(error => {{
                const errorMessage = `Failed to fix data: ${{error.message}}`;
                statusDiv.textContent = errorMessage; statusDiv.style.color = 'var(--red-color)';
                alert(errorMessage);
            }})
            .finally(() => {{
                fixBtn.disabled = false; fixBtn.textContent = 'Fix & Export';
            }});
        }});
        
        // ===== New Dashboard Logic =====
        function loadDashboardData() {{
            fetch('/trades/dashboard-data')
                .then(res => res.json())
                .then(data => {{
                    if (data.error) {{
                        document.getElementById('dashboard-stats').innerHTML = `<p style="color:var(--red-color)">${{data.error}}</p>`;
                        document.getElementById('pnl-calendar-heatmap').innerHTML = '';
                        return;
                    }}
                    renderDashboardStats(data);
                    renderPnlCalendar(data.daily_pnl);
                }})
                .catch(err => {{
                    console.error('Error loading dashboard data:', err);
                    document.getElementById('dashboard-stats').innerHTML = `<p style="color:var(--red-color)">Could not load dashboard data.</p>`;
                }});
        }}

        function renderDashboardStats(data) {{
            const statsContainer = document.getElementById('dashboard-stats');
            const winRate = data.win_rate * 100;
            const winRateClass = winRate >= 50 ? 'win-rate-good' : 'win-rate-bad';

            statsContainer.innerHTML = `
                <div>
                    <div class="stat-value ${{winRateClass}}">${{winRate.toFixed(1)}}%</div>
                    <div class="stat-label">Win Rate</div>
                </div>
                <div>
                    <div class="stat-value" style="color:var(--green-color)">${{data.wins}}</div>
                    <div class="stat-label">Wins</div>
                </div>
                <div>
                    <div class="stat-value" style="color:var(--red-color)">${{data.losses}}</div>
                    <div class="stat-label">Losses</div>
                </div>
                <div>
                    <div class="stat-value">${{data.total_trades}}</div>
                    <div class="stat-label">Total Trades</div>
                </div>
            `;
        }}

        function renderPnlCalendar(pnlData) {{
            const heatmap = document.getElementById('pnl-calendar-heatmap');
            heatmap.innerHTML = '';
            
            const pnlMap = new Map(pnlData.map(d => [d.date, d.value]));
            const pnlValues = Array.from(pnlMap.values());
            const maxPnl = Math.max(0, ...pnlValues.filter(p => p > 0));
            const minPnl = Math.min(0, ...pnlValues.filter(p => p < 0));

            const endDate = new Date();
            const startDate = new Date();
            startDate.setDate(endDate.getDate() - 182); // Approx 6 months

            // Add empty divs to align the first day to the correct day of the week
            const dayOffset = startDate.getDay();
            for (let i = 0; i < dayOffset; i++) {{
                heatmap.insertAdjacentHTML('beforeend', '<div class="calendar-day-empty"></div>');
            }}

            for (let d = new Date(startDate); d <= endDate; d.setDate(d.getDate() + 1)) {{
                const dateStr = d.toISOString().split('T')[0];
                const pnl = pnlMap.get(dateStr);

                const dayDiv = document.createElement('div');
                dayDiv.classList.add('calendar-day');

                const tooltip = document.createElement('div');
                tooltip.classList.add('day-tooltip');
                
                if (pnl !== undefined) {{
                    dayDiv.style.backgroundColor = getColorForPnl(pnl, minPnl, maxPnl);
                    tooltip.textContent = `${{dateStr}}: ${{pnl.toFixed(2)}}% PnL`;
                }} else {{
                    tooltip.textContent = `${{dateStr}}: No trades`;
                }}
                
                dayDiv.appendChild(tooltip);
                heatmap.appendChild(dayDiv);
            }}
        }}

        function getColorForPnl(pnl, minPnl, maxPnl) {{
            if (pnl > 0) {{
                // Scale opacity from 0.3 to 1.0 for positive PnL
                const intensity = maxPnl > 0 ? Math.min(0.3 + (pnl / maxPnl) * 0.7, 1) : 1;
                return `rgba(38, 166, 154, ${{intensity}})`; // --green-color
            }} else if (pnl < 0) {{
                // Scale opacity from 0.3 to 1.0 for negative PnL
                const intensity = minPnl < 0 ? Math.min(0.3 + (pnl / minPnl) * 0.7, 1) : 1;
                return `rgba(239, 83, 80, ${{intensity}})`; // --red-color
            }}
            return 'rgba(255, 255, 255, 0.1)'; // For PnL of exactly 0
        }}


        applyVisualSettings(); sendSettingsToServer(); 
    }});
    </script>
</body>
</html>
"""

# =============================================================================
# BACKEND LOGIC
# =============================================================================

def get_historical_data(symbol, timeframe, limit):
    """Fetches historical data for the given symbol/timeframe for LIVE mode."""
    try:
        session = HTTP(testnet=False)
        print(f"Fetching {limit} historical candles for {symbol} ({timeframe})...")
        resp = session.get_kline(category="linear", symbol=symbol, interval=timeframe, limit=limit)
        
        with data_lock:
            ohlc_data.clear()
            if resp['retCode'] == 0 and resp['result']['list']:
                # The API returns data newest-first, so we reverse it to get chronological order.
                # Each inner list has a fixed structure: [start_time, open, high, low, close, ...]
                reversed_klines = resp['result']['list'][::-1]
                data_list = [
                    {
                        "date": int(candle[0]),
                        "open": float(candle[1]),
                        "high": float(candle[2]),
                        "low": float(candle[3]),
                        "close": float(candle[4])
                    }
                    for candle in reversed_klines
                ]
                ohlc_data.extend(data_list)
                print(f"Successfully loaded {len(ohlc_data)} historical candles.")
                return True, ""
            else:
                error_msg = resp.get('retMsg', 'Unknown error')
                print(f"Failed to fetch historical data: {error_msg}")
                return False, f"Failed to load data for {symbol}. Error: {error_msg}"
    except Exception as e:
        print(f"An error occurred during historical data fetch: {e}")
        return False, f"An exception occurred: {e}"

def handle_websocket_message(message):
    """Handles incoming WebSocket messages to update candle data."""
    try:
        candle_data = message.get("data", [])
        if not candle_data: return
        candle = candle_data[0]
        new_candle = {"date": int(candle['start']), "open": float(candle['open']), "high": float(candle['high']), "low": float(candle['low']), "close": float(candle['close'])}
        with data_lock:
            if ohlc_data and ohlc_data[-1]['date'] == new_candle['date']:
                ohlc_data[-1] = new_candle
            else:
                ohlc_data.append(new_candle)
    except Exception as e:
        print(f"Error handling websocket message: {e}")

def start_bybit_websocket(symbol, timeframe):
    """Initializes and subscribes to the Bybit WebSocket stream."""
    global app_state
    ws = WebSocket(testnet=False, channel_type="linear")
    ws.subscribe_kline(f"kline.{timeframe}.{symbol}", handle_websocket_message)
    app_state["ws_instance"] = ws
    print(f"WebSocket thread for {symbol}/{timeframe} started and subscribed.")

def realtime_price_updater(stop_event):
    """A background thread worker that fetches the latest price for the current symbol."""
    print("Starting realtime price updater thread...")
    try:
        session = HTTP(testnet=False)
        while not stop_event.is_set():
            refresh_interval = ai_state.get('refresh_interval_seconds', 5)
            if stop_event.wait(refresh_interval): break
            with backtest_state["lock"]:
                if backtest_state["active"]: continue
            with app_state["reconfig_lock"]:
                current_symbol = app_state["symbol"]
            if not current_symbol: continue
            resp = session.get_tickers(category="linear", symbol=current_symbol)
            if resp.get('retCode') == 0 and resp['result'].get('list'):
                last_price = float(resp['result']['list'][0]['lastPrice'])
                with data_lock:
                    if ohlc_data:
                        last_candle = ohlc_data[-1]
                        last_candle['close'] = last_price
                        last_candle['high'] = max(last_candle.get('high', last_price), last_price)
                        last_candle['low'] = min(last_candle.get('low', last_price), last_price)
            else:
                print(f"Price updater: Could not fetch ticker for {current_symbol}. Msg: {resp.get('retMsg')}")
                time.sleep(10)
    except Exception as e:
        print(f"FATAL Error in realtime_price_updater thread: {e}")
    finally:
        print("Realtime price updater thread stopped.")

def find_structure_swing(data, end_index, lookback, find_high):
    start_lookback_idx = max(0, end_index - lookback)
    lookback_data = data[start_lookback_idx : end_index + 1]
    if not lookback_data: return end_index
    if find_high:
        val = max(d['high'] for d in lookback_data)
        relative_idx = [i for i, d in enumerate(lookback_data) if d['high'] == val][-1]
    else:
        val = min(d['low'] for d in lookback_data)
        relative_idx = [i for i, d in enumerate(lookback_data) if d['low'] == val][0]
    return start_lookback_idx + relative_idx

def calculate_smc_final(data_list, current_settings):
    if len(data_list) < 20: return [], []
    struct_history_nbr = current_settings.get('structHistoryNbr', 21)
    fvg_history_nbr = current_settings.get('fvgHistoryNbr', 2)
    ZONE_THICKNESS_PERCENT = 0.0001
    active_bos_choch = deque(maxlen=struct_history_nbr)
    active_fvgs = deque(maxlen=fvg_history_nbr)
    direction = 0
    struct_high, struct_low = data_list[0]['high'], data_list[0]['low']
    struct_high_idx, struct_low_idx = 0, 0
    for i in range(4, len(data_list)):
        current_bar, prev_bar = data_list[i], data_list[i-1]
        if current_settings.get('isFvgToShow', True):
            surviving_fvgs = []
            for fvg in list(active_fvgs):
                is_deleted = False
                if fvg['type'] == 'bullish':
                    is_fully_mitigated, is_partially_mitigated = current_bar['low'] <= fvg['bottom_price'], current_bar['low'] < fvg['top_price']
                    if (current_settings['deleteFvgOnFullMitigation'] and is_fully_mitigated) or (not current_settings['deleteFvgOnFullMitigation'] and is_partially_mitigated): is_deleted = True
                    if not is_deleted and is_partially_mitigated and not fvg.get('mitigated'):
                        fvg['mitigated'] = True
                        if current_settings['reduceMitigatedFvgBox']: fvg['top_price'] = current_bar['low']
                else:
                    is_fully_mitigated, is_partially_mitigated = current_bar['high'] >= fvg['top_price'], current_bar['high'] > fvg['bottom_price']
                    if (current_settings['deleteFvgOnFullMitigation'] and is_fully_mitigated) or (not current_settings['deleteFvgOnFullMitigation'] and is_partially_mitigated): is_deleted = True
                    if not is_deleted and is_partially_mitigated and not fvg.get('mitigated'):
                        fvg['mitigated'] = True
                        if current_settings['reduceMitigatedFvgBox']: fvg['bottom_price'] = current_bar['high']
                if not is_deleted: surviving_fvgs.append(fvg)
            active_fvgs = deque(surviving_fvgs, maxlen=fvg_history_nbr)
            prev_bar_1, prev_bar_3 = data_list[i-1], data_list[i-3]
            if prev_bar_3['high'] < prev_bar_1['low']: active_fvgs.append({'type': 'bullish', 'top_price': prev_bar_1['low'], 'bottom_price': prev_bar_3['high'], 'mitigated': False, 'start_date': prev_bar_3['date'], 'end_date': None})
            if prev_bar_3['low'] > prev_bar_1['high']: active_fvgs.append({'type': 'bearish', 'top_price': prev_bar_3['low'], 'bottom_price': prev_bar_1['high'], 'mitigated': False, 'start_date': prev_bar_3['date'], 'end_date': None})
        use_body = current_settings.get('isStructBodyCandleBreak')
        high_break_price, low_break_price = (current_bar['close'] if use_body else current_bar['high']), (current_bar['close'] if use_body else current_bar['low'])
        prev_high_break_price, prev_low_break_price = (prev_bar['close'] if use_body else prev_bar['high']), (prev_bar['close'] if use_body else prev_bar['low'])
        is_high_broken, is_low_broken = high_break_price > struct_high and prev_high_break_price <= struct_high, low_break_price < struct_low and prev_low_break_price >= struct_low
        if is_low_broken and i > struct_low_idx:
            label = 'CHoCH' if direction == 2 else 'BOS'; thickness = struct_low * ZONE_THICKNESS_PERCENT
            active_bos_choch.append({'label': label, 'top_price': struct_low + thickness, 'bottom_price': struct_low - thickness, 'start_date': data_list[struct_low_idx]['date'], 'end_date': current_bar['date'], 'type': 'bearish_break'})
            direction = 1; struct_high_idx = find_structure_swing(data_list, i, 50, find_high=True); struct_high = data_list[struct_high_idx]['high']; struct_low, struct_low_idx = current_bar['low'], i
        elif is_high_broken and i > struct_high_idx:
            label = 'CHoCH' if direction == 1 else 'BOS'; thickness = struct_high * ZONE_THICKNESS_PERCENT
            active_bos_choch.append({'label': label, 'top_price': struct_high + thickness, 'bottom_price': struct_high - thickness, 'start_date': data_list[struct_high_idx]['date'], 'end_date': current_bar['date'], 'type': 'bullish_break'})
            direction = 2; struct_low_idx = find_structure_swing(data_list, i, 50, find_high=False); struct_low = data_list[struct_low_idx]['low']; struct_high, struct_high_idx = current_bar['high'], i
        else:
            if (direction == 2 or direction == 0) and current_bar['high'] > struct_high: struct_high, struct_high_idx = current_bar['high'], i
            elif (direction == 1 or direction == 0) and current_bar['low'] < struct_low: struct_low, struct_low_idx = current_bar['low'], i
    final_structures = list(active_bos_choch)
    if current_settings.get('isCurrentStructToShow', True) and struct_high_idx < len(data_list) and struct_low_idx < len(data_list):
        final_structures.extend([{'label': 'Current High', 'price': struct_high}, {'label': 'Current Low', 'price': struct_low}])
    return list(active_fvgs), final_structures

# =============================================================================
# NEW AI & PATTERN RECOGNITION LOGIC
# =============================================================================

def _determine_smc_condition(candles_context, entry_candle, trade_direction):
    """
    Analyzes pre-entry candles to determine the most likely SMC trigger.
    """
    if not candles_context or not entry_candle:
        return None

    with settings_update_lock:
        current_settings = settings.copy()

    fvgs, structures = calculate_smc_final(candles_context, current_settings)
    entry_price = entry_candle['close']

    if trade_direction == 'long':
        relevant_fvgs = [f for f in fvgs if f['type'] == 'bullish' and not f.get('mitigated') and f['top_price'] < entry_price]
        if relevant_fvgs:
            target_fvg = max(relevant_fvgs, key=lambda x: x['top_price'])
            if entry_candle['low'] <= target_fvg['top_price']:
                distance_pct = (target_fvg['top_price'] - entry_price) / entry_price * 100
                return {
                    "type": "fvg", "direction": "bullish", "location": "below_entry",
                    "price": target_fvg['top_price'], "distance_pct": round(distance_pct, 4)
                }
    elif trade_direction == 'short':
        relevant_fvgs = [f for f in fvgs if f['type'] == 'bearish' and not f.get('mitigated') and f['bottom_price'] > entry_price]
        if relevant_fvgs:
            target_fvg = min(relevant_fvgs, key=lambda x: x['bottom_price'])
            if entry_candle['high'] >= target_fvg['bottom_price']:
                distance_pct = (target_fvg['bottom_price'] - entry_price) / entry_price * 100
                return {
                    "type": "fvg", "direction": "bearish", "location": "above_entry",
                    "price": target_fvg['bottom_price'], "distance_pct": round(distance_pct, 4)
                }

    if len(candles_context) >= 3:
        lookback_date = candles_context[-3]['date']
        recent_structures = [s for s in structures if s.get('label') in ['BOS', 'CHoCH'] and s.get('end_date') and s['end_date'] >= lookback_date]
        if recent_structures:
            last_structure = recent_structures[-1]
            break_type = last_structure['label'].lower()
            
            if trade_direction == 'long' and 'bullish' in last_structure['type']:
                price = last_structure['top_price']
                location = "below_entry" if price < entry_price else "above_entry"
                distance_pct = (price - entry_price) / entry_price * 100
                return {
                    "type": break_type, "direction": "bullish", "location": location,
                    "price": price, "distance_pct": round(distance_pct, 4)
                }
            elif trade_direction == 'short' and 'bearish' in last_structure['type']:
                price = last_structure['bottom_price']
                location = "below_entry" if price < entry_price else "above_entry"
                distance_pct = (price - entry_price) / entry_price * 100
                return {
                    "type": break_type, "direction": "bearish", "location": location,
                    "price": price, "distance_pct": round(distance_pct, 4)
                }

    return None

def extract_pattern_signature(data_slice, direction="live"):
    """Analyzes candle data and returns a quantifiable dictionary (signature) of the market structure."""
    if not data_slice: return {}
    with settings_update_lock: current_settings = settings.copy()
    current_price = data_slice[-1]['close']
    fvgs, structures = calculate_smc_final(data_slice, current_settings)
    signature = {
        "direction": direction, "bullish_fvg_above": 0, "bullish_fvg_below": 0, "bearish_fvg_above": 0, "bearish_fvg_below": 0,
        "bullish_bos_above": 0, "bullish_bos_below": 0, "bearish_bos_above": 0, "bearish_bos_below": 0,
        "bullish_choch_above": 0, "bullish_choch_below": 0, "bearish_choch_above": 0, "bearish_choch_below": 0,
    }
    for fvg in fvgs:
        if fvg.get('mitigated'): continue
        if fvg['type'] == 'bullish':
            if fvg['top_price'] < current_price: signature['bullish_fvg_below'] += 1
            elif fvg['bottom_price'] > current_price: signature['bullish_fvg_above'] += 1
        elif fvg['type'] == 'bearish':
            if fvg['bottom_price'] > current_price: signature['bearish_fvg_above'] += 1
            elif fvg['top_price'] < current_price: signature['bearish_fvg_below'] += 1
    for s in structures:
        if s['label'] not in ['BOS', 'CHoCH']: continue
        key_prefix = f"{s['type'].split('_')[0]}_{s['label'].lower()}"
        if s['top_price'] < current_price: signature[f"{key_prefix}_below"] += 1
        elif s['bottom_price'] > current_price: signature[f"{key_prefix}_above"] += 1
    return signature

def load_trade_patterns():
    """Reads trades.json and populates the AI state with winning and losing patterns."""
    with ai_state['lock']:
        ai_state['winning_patterns'] = []
        ai_state['losing_patterns'] = []
    try:
        with open(TRADES_FILE_PATH, 'r') as f: trades = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        print(f"AI: No {TRADES_FILE_PATH} file found. No patterns to load.")
        return 0, 0
    current_symbol = app_state['symbol']
    trades_with_context = [t for t in trades if t.get('symbol') == current_symbol and 'market_context' in t and t.get('outcome') in ['win', 'loss']]
    if not trades_with_context:
        print(f"AI: No trades with context found for {current_symbol}.")
        return 0, 0
    win_pattern_counts, loss_pattern_set = Counter(), set()
    for trade in trades_with_context:
        context_candles = trade.get('market_context', {}).get('pre_entry_candles', [])
        if not context_candles: continue
        signature = extract_pattern_signature(context_candles, trade['direction'])
        if not signature: continue
        pattern_str = json.dumps(signature, sort_keys=True)
        if trade.get('outcome') == 'win':
            win_pattern_counts[pattern_str] += 1
        elif trade.get('outcome') == 'loss':
            loss_pattern_set.add(pattern_str)
            
    final_win_patterns = [{'pattern': json.loads(k), 'count': v} for k, v in win_pattern_counts.items()]
    final_loss_patterns = [json.loads(k) for k in loss_pattern_set]
    with ai_state['lock']:
        ai_state['winning_patterns'] = final_win_patterns
        ai_state['losing_patterns'] = final_loss_patterns
    num_wins, num_losses = len(final_win_patterns), len(final_loss_patterns)
    print(f"AI: Loaded {num_wins} unique winning and {num_losses} unique losing patterns for {current_symbol}.")
    return num_wins, num_losses

def ai_trading_worker():
    """Main worker thread for the AI trader."""
    print(f"\n[TERMINAL INFO] AI Trading worker started. This will continue even if you close the browser.")
    num_wins, num_losses = load_trade_patterns()
    with ai_state['lock']:
        is_real = ai_state.get('is_real_trading', False)
        mode_str = "REAL" if is_real else "DEMO"

        if num_wins == 0:
            ai_state['status_message'] = f"ERROR: No winning patterns for {app_state['symbol']}. AI needs training data."
            ai_state['is_running'] = False
            print(f"\n[TERMINAL INFO] AI Trading worker stopping: No winning patterns found.")
            return
        
        status_msg = f"AI enabled ({mode_str}). Using {num_wins} win patterns, avoiding {num_losses} loss patterns."
        ai_state['status_message'] = status_msg
    
    while True:
        with ai_state['lock']:
            if not ai_state['is_running']: break
            current_ai_config = {key: ai_state.get(key) for key in AI_CONFIG_KEYS}
            pattern_lookback = ai_state.get('pattern_lookback')
            last_trade_time = ai_state.get('last_trade_time')

        if time.time() - last_trade_time < 300:
            time.sleep(5); continue

        with data_lock:
            if len(ohlc_data) < pattern_lookback + 1:
                with ai_state['lock']: ai_state['status_message'] = "Waiting for more live data..."
                time.sleep(2); continue
            live_data_slice = list(ohlc_data)[-pattern_lookback-1:-1]
        
        live_signature = extract_pattern_signature(live_data_slice)
        if not live_signature:
            time.sleep(5); continue

        is_losing_pattern = False
        temp_live_sig = live_signature.copy(); temp_live_sig.pop('direction')
        for lp in ai_state['losing_patterns']:
            temp_lp = lp.copy(); lp_direction = temp_lp.pop('direction')
            if temp_lp == temp_live_sig:
                with ai_state['lock']:
                    now = datetime.now().strftime('%H:%M:%S')
                    ai_state['status_message'] = f"Hold: Avoiding known losing pattern ({lp_direction}). ({now})"
                is_losing_pattern = True
                break
        if is_losing_pattern:
            time.sleep(current_ai_config.get('analysis_interval_sec', 5)); continue

        best_match = None
        temp_live_sig = live_signature.copy(); temp_live_sig.pop('direction')
        for wp in ai_state['winning_patterns']:
            temp_wp = wp['pattern'].copy(); temp_wp.pop('direction')
            if temp_wp == temp_live_sig and wp['count'] >= current_ai_config.get('similarity_threshold_win', 1):
                best_match = wp['pattern']; break
        
        if best_match:
            print(f"AI: Confident pattern match found! Pattern: {best_match}")
            handle_ai_trade_action(best_match)
        else:
            with ai_state['lock']:
                now = datetime.now().strftime('%H:%M:%S')
                ai_state['status_message'] = f"({mode_str}) Scanning... No confident match. ({now})"
        
        time.sleep(current_ai_config.get('analysis_interval_sec', 5))
    
    print(f"\n[TERMINAL INFO] AI Trading worker has stopped.")


def handle_ai_trade_action(pattern):
    """Executes a trade based on the matched pattern and current mode."""
    with ai_state['lock']:
        is_real = ai_state.get('is_real_trading', False)
        mode_str = "REAL" if is_real else "DEMO"
        
    if is_real:
        place_real_ai_trade(pattern)
    else:
        simulate_demo_ai_trade(pattern)
        
    with ai_state['lock']:
        ai_state['last_trade_time'] = time.time()
        cooldown = ai_state.get('cooldown_candles_after_trade', 3)
        direction = pattern['direction']
        ai_state['status_message'] = f"({mode_str}) {direction.capitalize()} trade triggered! Cooldown: {cooldown} candles."


def simulate_demo_ai_trade(pattern):
    """Prints a simulated trade to the console for demo mode."""
    with ai_state['lock']:
        risk = ai_state.get('risk_usdt_per_trade')
        sl = ai_state.get('stop_loss_pct')
        tp = ai_state.get('take_profit_pct')

    side = "Long" if pattern['direction'] == 'long' else "Short"
    pattern_details = {k: v for k, v in pattern.items() if k != 'direction' and v > 0}
    print("\n" + "="*30 + f"\n    *** DEMO TRADE SIGNAL ***\nTime:       {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\nSymbol:     {app_state['symbol']}\nDirection:  {side}\nReason:     Live market matched a confident winning pattern.\nPattern:    {json.dumps(pattern_details)}\nRisk:       ${risk} USDT\nTP/SL %:    {tp:.2f}% / {sl:.2f}%\n" + "="*30 + "\n")


def place_real_ai_trade(pattern):
    """Places a real market order."""
    with ai_state['lock']:
        session = ai_state['http_session']
        tp_pct = ai_state.get('take_profit_pct')
        sl_pct = ai_state.get('stop_loss_pct')
        risk_usdt = ai_state.get('risk_usdt_per_trade')
        leverage = ai_state.get('leverage')
        
    if not session:
        print("AI REAL TRADE ERROR: Trading session not initialized.")
        with ai_state['lock']: ai_state['status_message'] = "ERROR: Real trade failed - session not found."
        return
        
    side = "Buy" if pattern['direction'] == 'long' else "Sell"
    try:
        ticker_resp = session.get_tickers(category="linear", symbol=app_state['symbol'])
        if ticker_resp['retCode'] != 0 or not ticker_resp['result']['list']:
            raise Exception("Failed to get current price from API")
        last_price = float(ticker_resp['result']['list'][0]['lastPrice'])
        
        qty = (risk_usdt * leverage) / last_price
        
        tp_price = last_price * (1 + tp_pct / 100) if side == "Buy" else last_price * (1 - tp_pct / 100)
        sl_price = last_price * (1 - sl_pct / 100) if side == "Buy" else last_price * (1 + sl_pct / 100)
        print(f"AI: Placing REAL {side} order for {qty} {app_state['symbol']} at ~{last_price}. TP: {tp_price:.4f}, SL: {sl_price:.4f}")
        response = session.place_order(category="linear", symbol=app_state["symbol"], side=side, orderType="Market", qty=str(qty), takeProfit=f"{tp_price:.4f}", stopLoss=f"{sl_price:.4f}", tpTriggerBy="LastPrice", slTriggerBy="LastPrice")
        print("AI REAL Trade Response:", response)
        if response['retCode'] != 0:
             with ai_state['lock']: ai_state['status_message'] = f"ERROR placing real trade: {response['retMsg']}"
    except Exception as e:
        print(f"AI: An error occurred while placing real trade: {e}")
        with ai_state['lock']: ai_state['status_message'] = f"ERROR placing real trade: {e}"

# =============================================================================
# FLASK APP & ROUTES
# =============================================================================
app = Flask(__name__)
fetch_error_message = ""

@app.route('/')
def index():
    global app_state, fetch_error_message, backtest_state
    with backtest_state["lock"]: backtest_state["active"] = False
    req_symbol = request.args.get('symbol', app_state['symbol']).upper()
    req_timeframe = request.args.get('timeframe', app_state['timeframe'])
    with app_state["reconfig_lock"]:
        is_reconfig_needed = (req_symbol != app_state["symbol"] or req_timeframe != app_state["timeframe"] or app_state["ws_instance"] is None)
        if is_reconfig_needed:
            print(f"--- RECONFIGURING APP for {req_symbol} on timeframe {req_timeframe} ---")
            fetch_error_message = ""
            app_state["stop_threads_event"].set()
            if app_state["ws_instance"]: app_state["ws_instance"].exit()
            if app_state["ws_thread"] and app_state["ws_thread"].is_alive(): app_state["ws_thread"].join(timeout=5)
            if app_state["price_updater_thread"] and app_state["price_updater_thread"].is_alive(): app_state["price_updater_thread"].join(timeout=5)
            
            app_state["historical_limit"] = ai_state.get('chart_candle_limit', 500)
            app_state["symbol"], app_state["timeframe"] = req_symbol, req_timeframe
            save_app_config(req_symbol, req_timeframe)

            success, error_msg = get_historical_data(req_symbol, req_timeframe, app_state["historical_limit"])
            if success:
                app_state["stop_threads_event"].clear()
                app_state["ws_thread"] = threading.Thread(target=start_bybit_websocket, args=(req_symbol, req_timeframe), daemon=True)
                app_state["ws_thread"].start()
                app_state["price_updater_thread"] = threading.Thread(target=realtime_price_updater, args=(app_state["stop_threads_event"],), daemon=True)
                app_state["price_updater_thread"].start()
                time.sleep(2)
            else:
                fetch_error_message = error_msg
    with ai_state['lock']:
        current_ai_state = {key: ai_state.get(key) for key in AI_CONFIG_KEYS}
    return Response(generate_html_content(app_state["symbol"], app_state["timeframe"], current_ai_state), mimetype='text/html')

@app.route('/stream-data')
def stream_data():
    def generate_data():
        global fetch_error_message
        if fetch_error_message:
            yield f"data: {json.dumps({'error': fetch_error_message})}\n\n"; return
        last_sent_candle, last_settings_push_time = None, 0
        while True:
            with backtest_state["lock"]:
                if backtest_state["active"]: time.sleep(1); continue
            with data_lock:
                if not ohlc_data: time.sleep(1); continue
                current_data_list, current_last_candle = list(ohlc_data), ohlc_data[-1]
            with settings_update_lock:
                current_settings = settings.copy()
                settings_have_changed = last_settings_update_time > last_settings_push_time
            if last_sent_candle is None or current_last_candle != last_sent_candle or settings_have_changed:
                fvgs, structures = calculate_smc_final(current_data_list, current_settings)
                payload = {'ohlc': current_data_list, 'fvgs': fvgs, 'structures': structures}
                yield f"data: {json.dumps(payload)}\n\n"
                last_sent_candle = current_last_candle.copy()
                if settings_have_changed: last_settings_push_time = time.time()
            time.sleep(0.5)
    return Response(generate_data(), mimetype='text/event-stream')

@app.route('/update-settings', methods=['POST'])
def update_settings_route():
    global settings, last_settings_update_time
    new_settings = request.get_json()
    if new_settings:
        with settings_update_lock:
            settings.update(new_settings)
            last_settings_update_time = time.time()
    return jsonify({"status": "success"})

@app.route('/ai/settings/update', methods=['POST'])
def update_ai_settings():
    """Endpoint to receive and save all AI settings from the UI."""
    data = request.get_json()
    with ai_state['lock']:
        for key in AI_CONFIG_KEYS:
            if key in data:
                ai_state[key] = data[key]
    save_ai_config()
    return jsonify({"status": "success"})


@app.route('/ai/control', methods=['POST'])
def control_ai():
    data = request.get_json()
    with ai_state['lock']:
        if data.get('run', False) and not ai_state['is_running']:
            if ai_state['is_real_trading']:
                api_key = ai_state.get('bingx_api_key')
                api_secret = ai_state.get('bingx_api_secret')
                if not api_key or not api_secret:
                    return jsonify({"error": "API Key and Secret are required for Real Trading."}), 400
                
                try:
                    ai_state['http_session'] = HTTP(testnet=False, api_key=api_key, api_secret=api_secret)
                    if ai_state['http_session'].get_api_key_information().get('retCode') != 0:
                        raise Exception('Invalid API credentials')
                except Exception as e:
                    return jsonify({"error": f"API connection failed: {e}"}), 500
            
            ai_state['is_running'] = True
            ai_state['worker_thread'] = threading.Thread(target=ai_trading_worker, daemon=True)
            ai_state['worker_thread'].start()

        elif not data.get('run', False) and ai_state['is_running']:
            ai_state['is_running'] = False
            if ai_state['worker_thread'] and ai_state['worker_thread'].is_alive():
                ai_state['worker_thread'].join(timeout=5)
            ai_state['http_session'] = None
            ai_state['status_message'] = "AI is disabled."

    return jsonify({"status": "ok"})


@app.route('/ai/status')
def ai_status():
    with ai_state['lock']: status = {"is_running": ai_state['is_running'], "status_message": ai_state['status_message']}
    return jsonify(status)

def _log_trade_and_trim(new_trade):
    """
    Logs a new trade to the trades file and trims the file if it exceeds the max history size.
    """
    with trade_file_lock:
        trades = []
        try:
            with open(TRADES_FILE_PATH, 'r') as f:
                trades = json.load(f)
            if not isinstance(trades, list):
                trades = []
        except (FileNotFoundError, json.JSONDecodeError):
            pass

        if any(t.get('trade_id') and t.get('trade_id') == new_trade.get('trade_id') for t in trades):
            return

        trades.append(new_trade)

        with ai_state['lock']:
            max_history = ai_state.get('max_trades_in_history', 800)
        
        if len(trades) > max_history:
            trades = trades[-max_history:]

        with open(TRADES_FILE_PATH, 'w') as f:
            json.dump(trades, f, indent=4)

@app.route('/trade/open', methods=['POST'])
def open_trade():
    req = request.get_json()
    with backtest_state["lock"]:
        if not backtest_state["active"]:
            return jsonify({"error": "Backtest is not active."}), 400
        all_data, entry_index, entry_candle = backtest_state["all_data"], -1, None
        for i, c in enumerate(all_data):
            if c['date'] <= req['entry_timestamp']:
                entry_index, entry_candle = i, c
            else:
                break
        if not entry_candle:
            return jsonify({"error": "Entry time is before backtest range."}), 404
    
    context_slice = all_data[max(0, entry_index - TRADE_CONTEXT_CANDLES) : entry_index]
    smc_condition = _determine_smc_condition(context_slice, entry_candle, req['direction'])
    
    with ai_state['lock']:
        fee_per_side_pct = ai_state.get('fee_pct', 0.0)
    total_fee_pct = fee_per_side_pct * 2

    entry_price, direction, tp_pct, sl_pct = entry_candle['close'], req['direction'], req['tp_pct'], req['sl_pct']
    tp_price = entry_price * (1 + tp_pct/100) if direction == 'long' else entry_price * (1 - tp_pct/100)
    sl_price = entry_price * (1 - sl_pct/100) if direction == 'long' else entry_price * (1 + sl_pct/100)
    
    outcome, gross_pnl = 'open', 0.0
    for fc in all_data[entry_index + 1:]:
        if (direction == 'long' and fc['low'] <= sl_price) or (direction == 'short' and fc['high'] >= sl_price):
            outcome = 'loss'
            gross_pnl = -sl_pct
            break
        if (direction == 'long' and fc['high'] >= tp_price) or (direction == 'short' and fc['low'] <= tp_price):
            outcome = 'win'
            gross_pnl = tp_pct
            break
            
    if outcome not in ['win', 'loss']:
        return jsonify({"message": "Trade remains open, did not hit TP/SL in the available data.", "outcome": "open"})

    net_pnl = gross_pnl - total_fee_pct

    trade = {
        "symbol": app_state['symbol'],
        "trade_id": f"{direction}-{entry_candle['date']}",
        "outcome": outcome,
        "pnl_percentage": net_pnl,
        "market_context": {"pre_entry_candles": context_slice},
        "smc_condition": smc_condition,
        **req
    }
    
    _log_trade_and_trim(trade)
    
    condition_str = "Lucky" if not smc_condition else f"Valid ({smc_condition['direction'].upper()} {smc_condition['type'].upper()})"
    msg = f"Trade simulated: {outcome.upper()}! PnL: {net_pnl:.2f}% (Setup: {condition_str})"
    return jsonify({"message": msg, "outcome": outcome, "smc_condition": smc_condition})

def _get_backtest_data_chunk():
    with backtest_state["lock"]:
        if not backtest_state["active"]: return jsonify({"error": "Backtest not active."})
        end_index = backtest_state["lookback_size"] + ((backtest_state["current_step"] + 1) * backtest_state["chunk_size"])
        data_slice = backtest_state["all_data"][0:end_index]
    with settings_update_lock: fvgs, structures = calculate_smc_final(data_slice, settings.copy())
    return jsonify({'ohlc': data_slice, 'fvgs': fvgs, 'structures': structures, 'is_complete': end_index >= len(backtest_state["all_data"])})

@app.route('/backtest/start', methods=['POST'])
def start_backtest():
    req = request.get_json()
    start_dt = datetime.strptime(f"{req['start_date']} 00:00:00", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    end_dt = datetime.strptime(f"{req['end_date']} 23:59:59", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    tf_min = 1440 if req['timeframe'] == 'D' else int(req['timeframe'])
    start_ms, end_ms = int(start_dt.timestamp() * 1000) - (backtest_state["lookback_size"] * tf_min * 60000), int(end_dt.timestamp()*1000)
    session, klines_raw, current_end = HTTP(testnet=False), [], end_ms
    while True:
        resp = session.get_kline(category="linear", symbol=req['symbol'], interval=req['timeframe'], endTime=current_end, limit=1000)
        if resp['retCode'] != 0: return jsonify({"error": f"API Error: {resp['retMsg']}"}), 500
        if not resp['result']['list']: break
        klines_raw.extend(resp['result']['list'])
        first_ts = int(resp['result']['list'][-1][0])
        if first_ts <= start_ms: break
        current_end = first_ts - 1; time.sleep(0.2)
    klines_raw.reverse()
    final_list = list({int(k[0]): {"date": int(k[0]), "open": float(k[1]), "high": float(k[2]), "low": float(k[3]), "close": float(k[4])} for k in klines_raw if int(k[0]) >= start_ms}.values())
    if len(final_list) < backtest_state["lookback_size"]: return jsonify({"error": f"Not enough data for lookback. Found {len(final_list)}."}), 400
    with backtest_state["lock"]: backtest_state.update({"active": True, "all_data": final_list, "current_step": 0})
    return _get_backtest_data_chunk()

@app.route('/backtest/next', methods=['POST'])
def next_backtest_chunk():
    with backtest_state["lock"]:
        if not backtest_state["active"]: return jsonify({"error": "Backtest not active."}), 400
        backtest_state["current_step"] += 1
    return _get_backtest_data_chunk()


def _run_single_backtest_simulation(all_data, winning_patterns, losing_patterns, symbol, ai_settings, max_trades, progress_callback=None):
    """
    Core simulation engine. Runs one full backtest and returns win/loss counts for the run.
    It does not modify global state directly, making it reusable.
    Accepts an optional callback for progress reporting.
    """
    lookback = ai_settings.get('pattern_lookback', 20)
    win_thresh = ai_settings.get('similarity_threshold_win', 1)
    cooldown_candles = ai_settings.get('cooldown_candles_after_trade', 3)
    
    tp_pct = ai_settings.get("take_profit_pct", 1.0)
    sl_pct = ai_settings.get("stop_loss_pct", 1.0)
    fee_per_side_pct = ai_settings.get('fee_pct', 0.0)
    total_fee_pct = fee_per_side_pct * 2
    
    win_count, loss_count, trades_simulated = 0, 0, 0
    last_trade_candle_index = -1
    total_candles = len(all_data)
    
    for i in range(lookback, total_candles):
        with auto_backtest_state['lock']:
            if not auto_backtest_state.get('is_running', False):
                break
        
        if trades_simulated >= max_trades:
            break

        if i < last_trade_candle_index + cooldown_candles:
            continue
            
        # Call progress callback periodically
        if progress_callback and (i % 250 == 0 or i == total_candles - 1):
            stats = {
                "current_candle": i, "total_candles": total_candles,
                "trades_simulated": trades_simulated, "max_trades": max_trades,
                "wins": win_count, "losses": loss_count,
            }
            progress_callback(stats)

        pre_entry_slice = all_data[i - lookback : i]
        current_candle = all_data[i]
        
        live_signature = extract_pattern_signature(pre_entry_slice)
        if not live_signature: continue

        is_losing_pattern = False
        temp_live_sig_no_dir = {k: v for k, v in live_signature.items() if k != 'direction'}
        for lp in losing_patterns:
            lp_no_dir = {k: v for k, v in lp.items() if k != 'direction'}
            if lp_no_dir == temp_live_sig_no_dir:
                is_losing_pattern = True; break
        if is_losing_pattern: continue

        best_match = None
        for wp in winning_patterns:
            wp_no_dir = {k: v for k, v in wp['pattern'].items() if k != 'direction'}
            if wp_no_dir == temp_live_sig_no_dir and wp['count'] >= win_thresh:
                best_match = wp['pattern']; break
        
        if best_match:
            trades_simulated += 1
            last_trade_candle_index = i
            entry_candle, direction = current_candle, best_match['direction']
            
            entry_price = entry_candle['close']
            tp_price = entry_price * (1 + tp_pct/100 if direction == 'long' else 1 - tp_pct/100)
            sl_price = entry_price * (1 - sl_pct/100 if direction == 'long' else 1 + sl_pct/100)
            
            outcome, gross_pnl = 'open', 0.0
            for fc in all_data[i + 1:]:
                if (direction == 'long' and fc['low'] <= sl_price) or (direction == 'short' and fc['high'] >= sl_price):
                    outcome, gross_pnl = 'loss', -sl_pct
                    break
                if (direction == 'long' and fc['high'] >= tp_price) or (direction == 'short' and fc['low'] <= tp_price):
                    outcome, gross_pnl = 'win', tp_pct
                    break
            
            if outcome == 'win': win_count += 1
            elif outcome == 'loss': loss_count += 1
            
            if outcome in ['win', 'loss']:
                net_pnl = gross_pnl - total_fee_pct
                smc_condition = _determine_smc_condition(pre_entry_slice, entry_candle, direction)
                trade = {
                    "symbol": symbol, "trade_id": f"auto-{direction}-{entry_candle['date']}",
                    "outcome": outcome, "pnl_percentage": net_pnl,
                    "market_context": {"pre_entry_candles": pre_entry_slice},
                    "smc_condition": smc_condition, "entry_timestamp": entry_candle['date'],
                    "direction": direction, "tp_pct": tp_pct, "sl_pct": sl_pct
                }
                _log_trade_and_trim(trade)

    return (win_count, loss_count, trades_simulated)


def auto_settings_finder_worker(all_data, winning_patterns, losing_patterns, symbol, base_ai_settings, max_trades):
    """
    Worker thread that iterates through different AI settings to find the optimal ones.
    """
    global auto_backtest_state
    print(f"\n[TERMINAL INFO] Auto-settings finder started for {symbol}. This will continue even if you close the browser.")
    
    win_thresholds = range(1, 16)
    loss_thresholds = range(1, 16)
    caution_levels = [round(0.1 * i, 2) for i in range(1, 11)]

    try:
        with auto_settings_file_lock:
            with open(AUTO_SETTINGS_FILE_PATH, 'r') as f: tested_results = json.load(f)
        tested_settings_str = {json.dumps(res['settings'], sort_keys=True) for res in tested_results}
    except (FileNotFoundError, json.JSONDecodeError):
        tested_results, tested_settings_str = [], set()
    
    combinations_to_test = []
    for wt in win_thresholds:
        for lt in loss_thresholds:
            for cl in caution_levels:
                settings_combo = {"similarity_threshold_win": wt, "similarity_threshold_loss": lt, "caution_level": cl}
                if json.dumps(settings_combo, sort_keys=True) not in tested_settings_str:
                    combinations_to_test.append(settings_combo)

    if not combinations_to_test:
        with auto_backtest_state['lock']:
            auto_backtest_state['status_message'] = "All setting combinations have been tested. See auto_settings.json."
            auto_backtest_state['is_running'] = False
        print(f"\n[TERMINAL INFO] Auto-settings finder for {symbol} has finished: All combinations tested.")
        return

    total_combinations = len(combinations_to_test)
    for i, combo in enumerate(combinations_to_test):
        with auto_backtest_state['lock']:
            if not auto_backtest_state['is_running']:
                auto_backtest_state['status_message'] = "Auto settings search stopped by user."
                print(f"\n[TERMINAL INFO] Auto-settings finder for {symbol} stopped by user.")
                return
            status_msg = f"Finding Settings ({i+1}/{total_combinations}): Testing {combo}"
            auto_backtest_state['status_message'] = status_msg
            print(f"[TERMINAL INFO] {status_msg}")

        run_settings = base_ai_settings.copy()
        run_settings.update(combo)
        
        wins, losses, trades = _run_single_backtest_simulation(all_data, winning_patterns, losing_patterns, symbol, run_settings, max_trades)
        winrate = wins / (wins + losses) if (wins + losses) > 0 else 0.0
        
        result_to_save = { "settings": combo, "winrate": winrate, "wins": wins, "losses": losses, "total_trades": trades, "timestamp": datetime.now(timezone.utc).isoformat() }
        tested_results.append(result_to_save)
        try:
            with auto_settings_file_lock:
                with open(AUTO_SETTINGS_FILE_PATH, 'w') as f: json.dump(tested_results, f, indent=4)
        except Exception as e: print(f"ERROR: Could not save auto settings result: {e}")

    # ===== MODIFICATION START =====
    # This block now automatically applies the best settings found.
    with auto_backtest_state['lock']:
        if tested_results:
            best_result = max(tested_results, key=lambda x: x['winrate'])
            best_settings = best_result['settings']
            
            print(f"[TERMINAL INFO] Auto-settings search complete. Found best settings: {best_settings}. Applying and saving now...")
            
            # Lock the main AI state to update it safely
            with ai_state['lock']:
                # Only update the specified keys to avoid unintended changes
                ai_state['similarity_threshold_win'] = best_settings.get('similarity_threshold_win', ai_state['similarity_threshold_win'])
                ai_state['similarity_threshold_loss'] = best_settings.get('similarity_threshold_loss', ai_state['similarity_threshold_loss'])
                ai_state['caution_level'] = best_settings.get('caution_level', ai_state['caution_level'])
            
            # Persist the changes to the main config file
            save_ai_config()

            final_status = f"Complete! Best settings {best_settings} (WR: {best_result['winrate']:.2%}) have been APPLIED and SAVED."
            auto_backtest_state['status_message'] = final_status
            print(f"[TERMINAL INFO] {final_status}")
        else:
            auto_backtest_state['status_message'] = "Auto settings search finished. No results to apply."
        
        auto_backtest_state['is_running'] = False
    # ===== MODIFICATION END =====


def auto_backtest_worker(all_data, winning_patterns, losing_patterns, symbol, ai_settings, max_trades):
    """
    A wrapper for a single auto-backtest run. It calls the simulation engine and reports progress and the final status.
    """
    print(f"\n[TERMINAL INFO] Auto-backtest worker started for {symbol}. This will continue even if you close the browser.")
    final_status = "Backtest did not complete."
    try:
        def update_progress(stats):
            """Nested callback to update global state with progress."""
            with auto_backtest_state['lock']:
                if not auto_backtest_state.get('is_running', False): return
                winrate = stats['wins'] / (stats['wins'] + stats['losses']) if (stats['wins'] + stats['losses']) > 0 else 0.0
                progress_msg = (
                    f"Simulating: {stats['current_candle']}/{stats['total_candles']} candles. "
                    f"Trades: {stats['trades_simulated']}/{stats['max_trades']}. "
                    f"W/L: {stats['wins']}/{stats['losses']} ({winrate:.1%})"
                )
                auto_backtest_state['status_message'] = progress_msg
                print(f"[TERMINAL PROGRESS] {progress_msg}", end='\r')

        with auto_backtest_state['lock']:
            auto_backtest_state['status_message'] = f"Simulating up to {max_trades} trades on {len(all_data)} candles..."

        wins, losses, trades = _run_single_backtest_simulation(
            all_data, winning_patterns, losing_patterns, symbol, ai_settings, max_trades,
            progress_callback=update_progress
        )
        print() # Newline after progress bar

        final_msg = "Backtest Complete."
        if trades >= max_trades: final_msg = "Max trades limit reached."
        winrate = wins / (wins + losses) if (wins + losses) > 0 else 0.0
        final_status = f"{final_msg} Trades: {trades}, Winrate: {winrate:.2%} ({wins}W/{losses}L)"

        with auto_backtest_state['lock']:
            if auto_backtest_state['is_running']:
                auto_backtest_state['status_message'] = final_status
            else:
                final_status = f"Backtest stopped by user. Final stats: {trades} trades, {winrate:.2%} WR."
                auto_backtest_state['status_message'] = final_status
    except Exception as e:
        import traceback
        final_status = f"Auto-backtest failed with an error: {e}"
        print(f"\n[TERMINAL ERROR] {final_status}")
        traceback.print_exc()
        with auto_backtest_state['lock']: auto_backtest_state['status_message'] = final_status
    finally:
        with auto_backtest_state['lock']: auto_backtest_state['is_running'] = False
        print(f"\n[TERMINAL INFO] Auto-backtest worker for {symbol} has finished. Result: {final_status}")


@app.route('/backtest/auto/start', methods=['POST'])
def start_auto_backtest():
    with auto_backtest_state['lock']:
        if auto_backtest_state['is_running']: return jsonify({"error": "An auto backtest is already running."}), 409
    
    req_data = request.get_json()
    symbol = req_data['symbol']
    num_wins, _ = load_trade_patterns()
    if num_wins == 0:
        return jsonify({"error": f"No WINNING trades with context found for {symbol}. Log some first."}), 400
    
    start_dt = datetime.strptime(f"{req_data['start_date']} 00:00:00", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    end_dt = datetime.strptime(f"{req_data['end_date']} 23:59:59", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    start_ms, end_ms = int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)
    session, klines_raw = HTTP(testnet=False), []
    current_end = end_ms
    while True:
        resp = session.get_kline(category="linear", symbol=symbol, interval=req_data['timeframe'], endTime=current_end, limit=1000)
        if resp['retCode'] != 0: return jsonify({"error": f"API Error: {resp['retMsg']}"}), 500
        klines = resp['result']['list']
        if not klines: break
        klines_raw.extend(klines); first_ts = int(klines[-1][0])
        if first_ts <= start_ms: break
        current_end = first_ts - 1; time.sleep(0.2)
    klines_raw.reverse()
    final_data_list = list({int(k[0]): {"date": int(k[0]), "open": float(k[1]), "high": float(k[2]), "low": float(k[3]), "close": float(k[4])} for k in klines_raw if int(k[0]) >= start_ms}.values())
    if len(final_data_list) < ai_state['pattern_lookback'] + 1: return jsonify({"error": "Not enough data for pattern matching."}), 400
    
    with ai_state['lock']:
        winning_patterns = ai_state['winning_patterns'][:]
        losing_patterns = ai_state['losing_patterns'][:]
        current_ai_settings = {key: ai_state.get(key) for key in AI_CONFIG_KEYS}
    
    max_trades = req_data.get('max_trades', 800)
    auto_settings_enabled = req_data.get('auto_settings_enabled', False)

    with auto_backtest_state['lock']:
        auto_backtest_state['is_running'] = True
        if auto_settings_enabled:
            auto_backtest_state['status_message'] = 'Starting auto settings search...'
            target_worker, args = auto_settings_finder_worker, (final_data_list, winning_patterns, losing_patterns, symbol, current_ai_settings, max_trades)
        else:
            auto_backtest_state['status_message'] = 'Starting single auto backtest...'
            target_worker, args = auto_backtest_worker, (final_data_list, winning_patterns, losing_patterns, symbol, current_ai_settings, max_trades)
            
        auto_backtest_state['thread'] = threading.Thread(target=target_worker, args=args, daemon=True)
        auto_backtest_state['thread'].start()
        
    return jsonify({"status": auto_backtest_state['status_message']})


@app.route('/backtest/auto/status')
def get_auto_backtest_status():
    with auto_backtest_state['lock']: status = {"is_running": auto_backtest_state['is_running'], "status_message": auto_backtest_state['status_message']}
    return jsonify(status)

@app.route('/backtest/auto/stop', methods=['POST'])
def stop_auto_backtest():
    with auto_backtest_state['lock']:
        if auto_backtest_state['is_running']:
            auto_backtest_state['is_running'] = False
            auto_backtest_state['status_message'] = "Stop signal sent. Finishing current operation..."
    return jsonify({"status": "Stop signal sent."})

@app.route('/fix-broken-data', methods=['POST'])
def fix_broken_data_route():
    if 'file' not in request.files: return jsonify({"error": "No file part"}), 400
    file, timeframe = request.files['file'], request.form.get('timeframe')
    if not file or not file.filename.endswith('.json'): return jsonify({"error": "Invalid file"}), 400
    try:
        broken_trades, fixed_trades = json.loads(file.stream.read().decode("utf-8")), []
        session = HTTP(testnet=False)
        tf_min = 1440 if timeframe == 'D' else int(timeframe)
        tf_ms = tf_min * 60 * 1000

        for i, trade in enumerate(broken_trades):
            symbol, entry_ts, direction = trade.get("symbol"), trade.get("entry_timestamp"), trade.get("direction")
            if not all([symbol, entry_ts, direction]):
                fixed_trades.append(trade); continue

            print(f"Processing trade {i+1}/{len(broken_trades)}: {symbol}")
            
            resp = session.get_kline(category="linear", symbol=symbol, interval=timeframe, end=entry_ts + (tf_ms * 5), limit=TRADE_CONTEXT_CANDLES + 10)
            
            if resp['retCode'] != 0 or not resp['result']['list']:
                print(f"  -> Could not fetch klines for trade {trade.get('trade_id', entry_ts)}. Skipping.")
                fixed_trades.append(trade); time.sleep(0.2); continue

            klines = resp['result']['list']; klines.reverse()
            candles = [{"date": int(k[0]), "open": float(k[1]), "high": float(k[2]), "low": float(k[3]), "close": float(k[4])} for k in klines]
            
            entry_candle, entry_idx = None, -1
            for idx, c in enumerate(candles):
                if c['date'] == entry_ts:
                    entry_candle, entry_idx = c, idx
                    break

            if not entry_candle:
                print(f"  -> Could not find exact entry candle for trade {trade.get('trade_id', entry_ts)}. Skipping context.")
                fixed_trades.append(trade); continue

            pre_entry_candles = candles[max(0, entry_idx - TRADE_CONTEXT_CANDLES) : entry_idx]
            if not pre_entry_candles:
                 print(f"  -> No pre-entry candles found for trade {trade.get('trade_id', entry_ts)}. Skipping context.")
                 fixed_trades.append(trade); continue
            
            smc_condition = _determine_smc_condition(pre_entry_candles, entry_candle, direction)

            new_trade = trade.copy()
            if 'market_context' not in new_trade or not isinstance(new_trade['market_context'], dict):
                new_trade['market_context'] = {}
            new_trade['market_context']['pre_entry_candles'] = pre_entry_candles
            new_trade['smc_condition'] = smc_condition
            fixed_trades.append(new_trade)
            time.sleep(0.2)
            
        return jsonify(fixed_trades)
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({"error": f"Server error: {str(e)}"}), 500

@app.route('/trades/dashboard-data')
def get_trades_dashboard_data():
    """
    Reads trades.json, calculates daily PnL and overall win rate,
    and returns the data for the dashboard.
    """
    try:
        with open(TRADES_FILE_PATH, 'r') as f:
            trades = json.load(f)
        if not isinstance(trades, list):
             return jsonify({"error": "trades.json is not a list."}), 500
    except FileNotFoundError:
        return jsonify({"error": "trades.json not found."}), 404
    except json.JSONDecodeError:
        return jsonify({"error": "trades.json is not valid JSON."}), 500
    
    daily_pnl = {}
    wins, losses = 0, 0
    
    for trade in trades:
        # Validate trade entry
        if 'outcome' not in trade or 'pnl_percentage' not in trade or 'entry_timestamp' not in trade:
            continue
            
        if trade['outcome'] == 'win':
            wins += 1
        elif trade['outcome'] == 'loss':
            losses += 1
        
        # Aggregate PnL by day
        try:
            date_str = datetime.fromtimestamp(trade['entry_timestamp'] / 1000, tz=timezone.utc).strftime('%Y-%m-%d')
            daily_pnl[date_str] = daily_pnl.get(date_str, 0) + float(trade['pnl_percentage'])
        except (ValueError, TypeError):
            continue # Skip trades with invalid timestamps or PnL

    total_trades = wins + losses
    win_rate = wins / total_trades if total_trades > 0 else 0
    
    # Format daily PnL for the heatmap
    pnl_heatmap_data = [{"date": k, "value": round(v, 2)} for k, v in daily_pnl.items()]
    
    response_data = {
        "win_rate": win_rate,
        "wins": wins,
        "losses": losses,
        "total_trades": total_trades,
        "daily_pnl": pnl_heatmap_data
    }
    
    return jsonify(response_data)


if __name__ == '__main__':
    import os
    if os.path.exists(TRADES_FILE_PATH):
        print(f"Reminder: To train the AI, log winning and losing trades using the manual backtester.")
        print(f"The AI learns from 'market_context' and 'smc_condition' in your '{TRADES_FILE_PATH}' file.")
    if os.path.exists(AI_CONFIG_FILE_PATH):
        print(f"AI settings will be loaded from '{AI_CONFIG_FILE_PATH}'.")
    print("\nFlask app is running. Open http://127.0.0.1:5000 in your browser.")
    app.run(debug=False, threaded=True)

import os
import json
import threading
import websocket
from flask import Flask, render_template
from flask_socketio import SocketIO
from dotenv import load_dotenv
from datetime import datetime, UTC

# Load environment variables
load_dotenv()

# Initialize Flask app and SocketIO
app = Flask(__name__)
app.config['SECRET_KEY'] = os.urandom(24).hex()
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading', engineio_logger=True)

# Debug template path
print(f"Template folder: {app.template_folder}")
print(f"Current working directory: {os.getcwd()}")
print(f"Template exists: {os.path.exists(os.path.join(app.template_folder, 'index.html'))}")

# Alpaca API credentials
APCA_API_KEY_ID = os.getenv('APCA_API_KEY_ID')
APCA_API_SECRET_KEY = os.getenv('APCA_API_SECRET_KEY')

if not APCA_API_KEY_ID or not APCA_API_SECRET_KEY:
    raise ValueError("Please set APCA_API_KEY_ID and APCA_API_SECRET_KEY environment variables")


# WebSocket URL (toggle between test and delayed_sip)
# WEBSOCKET_URL = 'wss://stream.data.alpaca.markets/v2/test'  # Uncomment for FAKEPACA
WEBSOCKET_URL = 'wss://stream.data.alpaca.markets/v2/delayed_sip'  # Delayed SIP

# Track per-client watchlists (sid -> set of tickers)
from flask import request
watchlists = {}
MAX_TICKERS = 30

# Track websocket connection and current subscription
ws_app = None
current_subscribed = set()

def on_message(ws, message):
    print(f"Message received at {datetime.now(UTC).isoformat()}")
    try:
        messages = json.loads(message)
        for msg in messages:
            if msg['T'] == 'success':
                print(f"Success: {msg['msg']}")
                if msg['msg'] == 'authenticated':
                    # Subscribe to all currently watched tickers
                    subscribe_message = {
                        "action": "subscribe",
                        "quotes": list(current_subscribed) if current_subscribed else ['AAPL']
                    }
                    print(f"Sending subscription at {datetime.now(UTC).isoformat()}: {subscribe_message}")
                    ws.send(json.dumps(subscribe_message))
            elif msg['T'] == 'subscription':
                print(f"Current subscriptions: {msg}")
            elif msg['T'] == 'q':
                data = {
                    'symbol': msg['S'],
                    'bid_price': float(msg.get('bp', 0)),
                    'ask_price': float(msg.get('ap', 0)),
                    'bid_size': int(msg.get('bs', 0)),
                    'ask_size': int(msg.get('as', 0)),
                    'timestamp': msg.get('t', '')
                }
                if data['bid_price'] == 0 and data['ask_price'] == 0:
                    print(f"Skipping zero-price quote for {data['symbol']}")
                    return
                # Emit only to clients watching this symbol
                for sid, tickers in watchlists.items():
                    if data['symbol'] in tickers:
                        socketio.emit('quote', {'data': data, 'type': 'quote'}, namespace='/ws/watchlist', to=sid)
            elif msg['T'] == 'error':
                print(f"Error: {msg['code']} - {msg['msg']}")
                if msg['code'] == 406:
                    ws.close()
    except Exception as e:
        print(f"Error processing message: {e}")

def on_error(ws, error):
    print(f"WebSocket error at {datetime.now(UTC).isoformat()}: {error}")
    threading.Timer(3, run_websocket).start()

def on_close(ws, close_status_code, close_msg):
    print(f"WebSocket closed at {datetime.now(UTC).isoformat()}: {close_status_code} - {close_msg}")
    threading.Timer(3, run_websocket).start()

def on_open(ws):
    print(f"WebSocket connected at {datetime.now(UTC).isoformat()}")
    auth_message = {
        "action": "auth",
        "key": APCA_API_KEY_ID,
        "secret": APCA_API_SECRET_KEY
    }
    print(f"Sending auth at {datetime.now(UTC).isoformat()}: {auth_message}")
    ws.send(json.dumps(auth_message))

def run_websocket():
    global ws_app
    print(f"Starting WebSocket thread at {datetime.now(UTC).isoformat()}")
    ws_app = websocket.WebSocketApp(
        WEBSOCKET_URL,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
        on_open=on_open
    )
    ws_app.run_forever()

# Helper to update websocket subscription
def update_ws_subscription():
    if ws_app:
        subscribe_message = {
            "action": "subscribe",
            "quotes": list(current_subscribed) if current_subscribed else ['AAPL']
        }
        print(f"Updating subscription: {subscribe_message}")
        ws_app.send(json.dumps(subscribe_message))

# Periodic test message and fake quote
def send_test_message():
    while True:
        socketio.emit('quote', {'data': {'symbol': 'TEST', 'message': 'SocketIO heartbeat'}, 'type': 'test'}, namespace='/ws/watchlist')
        print(f"Emitted test message at {datetime.now(UTC).isoformat()}")
        symbol = 'FAKEPACA' if 'test' in WEBSOCKET_URL else 'AAPL'
        socketio.emit('quote', {
            'data': {
                'symbol': symbol,
                'bid_price': 999.99,
                'ask_price': 1000.01,
                'bid_size': 100,
                'ask_size': 100,
                'timestamp': datetime.now(UTC).isoformat()
            },
            'type': 'quote'
        }, namespace='/ws/watchlist')
        print(f"Emitted fake {symbol} quote at {datetime.now(UTC).isoformat()}")
        socketio.sleep(3)


# Flask routes
@app.route('/')
def index():
    print(f"Rendering index.html at {datetime.now(UTC).isoformat()}")
    return render_template('index.html')


@socketio.on('connect', namespace='/ws/watchlist')
def handle_connect():
    print(f"Client connected to watchlist namespace at {datetime.now(UTC).isoformat()}")
    sid = request.sid
    watchlists[sid] = set(['AAPL'])  # Default ticker
    global current_subscribed
    current_subscribed = set.union(*(watchlists.values())) if watchlists else set()
    update_ws_subscription()
    socketio.emit('quote', {'data': {'symbol': 'TEST', 'message': 'SocketIO connected'}, 'type': 'test'}, namespace='/ws/watchlist', to=sid)
    if not any(t.name == 'websocket_thread' for t in threading.enumerate()):
        ws_thread = threading.Thread(target=run_websocket, name='websocket_thread', daemon=True)
        ws_thread.start()


@socketio.on('disconnect', namespace='/ws/watchlist')
def handle_disconnect():
    print(f"Client disconnected from watchlist namespace at {datetime.now(UTC).isoformat()}")
    sid = request.sid
    if sid in watchlists:
        del watchlists[sid]
    global current_subscribed
    current_subscribed = set.union(*(watchlists.values())) if watchlists else set()
    update_ws_subscription()

# Add ticker to watchlist
@socketio.on('add_ticker', namespace='/ws/watchlist')
def handle_add_ticker(data):
    sid = request.sid
    ticker = data.get('ticker', '').upper()
    if not ticker or not ticker.isalnum():
        socketio.emit('error', {'message': 'Invalid ticker'}, namespace='/ws/watchlist', to=sid)
        return
    if sid not in watchlists:
        watchlists[sid] = set()
    if len(watchlists[sid]) >= MAX_TICKERS:
        socketio.emit('error', {'message': f'Maximum {MAX_TICKERS} tickers allowed'}, namespace='/ws/watchlist', to=sid)
        return
    watchlists[sid].add(ticker)
    global current_subscribed
    current_subscribed = set.union(*(watchlists.values())) if watchlists else set()
    update_ws_subscription()
    socketio.emit('watchlist', {'tickers': list(watchlists[sid])}, namespace='/ws/watchlist', to=sid)

# Remove ticker from watchlist
@socketio.on('remove_ticker', namespace='/ws/watchlist')
def handle_remove_ticker(data):
    sid = request.sid
    ticker = data.get('ticker', '').upper()
    if sid in watchlists and ticker in watchlists[sid]:
        watchlists[sid].remove(ticker)
        global current_subscribed
        current_subscribed = set.union(*(watchlists.values())) if watchlists else set()
        update_ws_subscription()
    socketio.emit('watchlist', {'tickers': list(watchlists.get(sid, []))}, namespace='/ws/watchlist', to=sid)

if __name__ == '__main__':
    socketio.run(app, debug=True, host='0.0.0.0', port=5000)
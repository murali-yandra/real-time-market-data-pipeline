#Main file for Finnhub API & Kafka integration
import os
import ast
import json
import time
import random
import websocket
from utils.functions import *

#proper class that ingests upcoming messages from Finnhub websocket into Kafka
class FinnhubProducer:

    def __init__(self):

        print('Environment:')
        for k, v in os.environ.items():
            print(f'{k}={v}')

        self.producer = load_producer(f"{os.environ['KAFKA_SERVER']}:{os.environ['KAFKA_PORT']}")
        self.avro_schema = load_avro_schema('src/schemas/trades.avsc')
        self.tickers = ast.literal_eval(os.environ['FINNHUB_STOCKS_TICKERS'])
        self.validate = os.environ.get('FINNHUB_VALIDATE_TICKERS', '0')
        self.token = os.environ.get('FINNHUB_API_TOKEN', '')

        # no token configured - fall back to a synthetic trade stream
        self.mock_mode = self.token in ('', 'mock')

        if self.mock_mode:
            print('No FINNHUB_API_TOKEN provided (or set to "mock") - running in mock data mode.')
            self.run_mock_stream()
        else:
            self.finnhub_client = load_client(self.token)

            websocket.enableTrace(True)
            self.ws = websocket.WebSocketApp(f'wss://ws.finnhub.io?token={self.token}',
                                  on_message = self.on_message,
                                  on_error = self.on_error,
                                  on_close = self.on_close)
            self.ws.on_open = self.on_open
            self.ws.run_forever()

    def publish_trades(self, trades):
        avro_message = avro_encode(
            {
                'data': trades,
                'type': 'trade'
            },
            self.avro_schema
        )
        self.producer.send(os.environ['KAFKA_TOPIC_NAME'], avro_message)

    def on_message(self, ws, message):
        message = json.loads(message)
        if message.get('type') != 'trade':
            return
        self.publish_trades(message['data'])

    def on_error(self, ws, error):
        print(error)

    def on_close(self, ws):
        print("### closed ###")

    def on_open(self, ws):
        for ticker in self.tickers:
            if self.validate=="1":
                if(ticker_validator(self.finnhub_client,ticker)==True):
                    self.ws.send(json.dumps({"type": "subscribe", "symbol": ticker}))
                    print(f'Subscription for {ticker} succeeded')
                else:
                    print(f'Subscription for {ticker} failed - ticker not found')
            else:
                self.ws.send(json.dumps({"type": "subscribe", "symbol": ticker}))

    # synthetic trade generator, matches the real Finnhub schema
    def run_mock_stream(self):
        prices = {ticker: round(random.uniform(50, 400), 2) for ticker in self.tickers}
        print(f'Starting mock trade stream for: {", ".join(self.tickers)}')
        while True:
            trades = []
            for ticker in self.tickers:
                prices[ticker] = max(1.0, prices[ticker] + random.uniform(-1.5, 1.5))
                trades.append({
                    'c': [],
                    'p': round(prices[ticker], 2),
                    's': ticker,
                    't': int(time.time() * 1000),
                    'v': round(random.uniform(1, 500), 2)
                })
            self.publish_trades(trades)
            time.sleep(1)

if __name__ == "__main__":
    FinnhubProducer()

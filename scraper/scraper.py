# scraper/scraper.py
import requests
from bs4 import BeautifulSoup
from kafka import KafkaProducer
import json
import time
import sys

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "crypto_topic"
URL = "https://coinmarketcap.com/"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=5
)

def scrape_and_send():
    try:
        resp = requests.get(URL, timeout=10)
        resp.raise_for_status()
    except Exception as e:
        print("Failed to download:", e, file=sys.stderr)
        return

    soup = BeautifulSoup(resp.text, "html.parser")
    rows = soup.select("tbody tr")[:10]

    for row in rows:
        try:
            name_tag = row.select_one("p[class*='coin-item-symbol']")
            name = row.select_one("p[class*='sc-1eb5slv-0']").text if row.select_one("p[class*='sc-1eb5slv-0']") else None
            symbol = name_tag.text if name_tag else None
            price_tag = row.select_one("a[href*='/price/'] span")
            price = price_tag.text if price_tag else None

            # fallback parse of numbers from row text if needed
            market_cap = None
            volume = None

            record = {
                "name": name,
                "symbol": symbol,
                "price": price,
                "market_cap": market_cap,
                "volume": volume,
                "timestamp": time.time()
            }

            producer.send(TOPIC, value=record)
        except Exception as ex:
            print("row parse error:", ex, file=sys.stderr)
    producer.flush()

if _name_ == "_main_":
    interval = 10
    if len(sys.argv) >= 2:
        interval = int(sys.argv[1])
    print("Starting scraper, sending to", KAFKA_BOOTSTRAP, "topic", TOPIC)
    while True:
        scrape_and_send()
        time.sleep(interval)
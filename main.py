#!/usr/bin/env python3.11

import requests
import time
import json
import logging
from quixstreams import Application

def get_weather():
    response = requests.get("https://api.open-meteo.com/v1/forecast", 
        params={
            "latitude": 49.195061,
            "longitude": 16.606836,
            "current": "temperature_2m",
        },
    )

    return response.json()

# A delivery callback

def delivery_report(err, msg):
    """
    Called once Kafka responds to the produce request.
    """
    if err is not None:
        logging.error("Delivery failed: %s", err)
    else:
        logging.info(
            "Message delivered to %s [%s] @ offset %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )

def main():
    app = Application(
        broker_address="localhost:9092",
        loglevel="DEBUG",
        producer_extra_config={
            "enable.idempotence": False
        }
    )

    with app.get_producer() as producer:
        try:
            while True:
                weather = get_weather()
                logging.debug("Got weather: %s", weather)
                producer.produce(
                    topic="weather_data_demo",
                    key="Brno",
                    value=json.dumps(weather),
                    on_delivery=delivery_report,
                )

                producer.poll(0)

                logging.info("Produced. Sleeping...")
                time.sleep(10)
        except KeyboardInterrupt:
            logging.info("Stopping producer...")
        finally:
            producer.flush()

if __name__ == "__main__":
    logging.basicConfig(level="DEBUG")
    main()
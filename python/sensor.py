from kafka import KafkaProducer
from datetime import datetime, timezone
import json
import random
import time

import const

SENSOR_ID           = 'sensor-1'
VARIATION_THRESHOLD = 0.5 
POLL_INTERVAL       = 1.0 

producer = KafkaProducer(
    bootstrap_servers=[const.BROKER_ADDR + ':' + const.BROKER_PORT],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

temperature    = 25.0
last_published = temperature

print(f'[sensor] Iniciado. Publicando em "{const.RAW_TOPIC}" '
      f'(threshold={VARIATION_THRESHOLD}°C)')

while True:
    change      = random.uniform(-0.8, 0.8)
    temperature = round(max(10.0, min(40.0, temperature + change)), 2)

    if abs(temperature - last_published) >= VARIATION_THRESHOLD:
        event = {
            'sensor_id':   SENSOR_ID,
            'temperature': temperature,
            'timestamp':   datetime.now(timezone.utc).isoformat(),
        }
        producer.send(const.RAW_TOPIC, value=event)
        producer.flush()
        last_published = temperature
        print(f'[sensor] Publicado: {event}')

    time.sleep(POLL_INTERVAL)

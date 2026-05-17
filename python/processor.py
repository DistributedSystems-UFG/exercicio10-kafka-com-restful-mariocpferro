from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime, timezone, timedelta
from collections import deque
import json

import const

WINDOW_HOURS = 2

consumer = KafkaConsumer(
    const.RAW_TOPIC,
    bootstrap_servers=[const.BROKER_ADDR + ':' + const.BROKER_PORT],
    auto_offset_reset='latest',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=[const.BROKER_ADDR + ':' + const.BROKER_PORT],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

window = deque()

print(f'[processor] Iniciado. '
      f'Consumindo "{const.RAW_TOPIC}" → publicando "{const.PROCESSED_TOPIC}" '
      f'(janela={WINDOW_HOURS}h)')

for msg in consumer:
    data = msg.value
    ts   = datetime.fromisoformat(data['timestamp'])
    temp = data['temperature']

    window.append((ts, temp))

    cutoff = datetime.now(timezone.utc) - timedelta(hours=WINDOW_HOURS)
    while window and window[0][0] < cutoff:
        window.popleft()

    avg_2h = round(sum(t for _, t in window) / len(window), 2)

    processed = {
        'sensor_id':   data['sensor_id'],
        'temperature': temp,
        'avg_2h':      avg_2h,
        'timestamp':   data['timestamp'],
    }

    producer.send(const.PROCESSED_TOPIC, value=processed)
    producer.flush()
    print(f'[processor] temp={temp}°C | avg_{WINDOW_HOURS}h={avg_2h}°C '
          f'| janela={len(window)} leituras')

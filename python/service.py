from datetime import datetime, timezone, timedelta
import json
import logging
import sqlite3
import threading

from flask import Flask, jsonify, request
from kafka import KafkaConsumer
import const

DB_PATH = 'temperatures.db'
db_lock = threading.Lock()
app     = Flask(__name__)
def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute('''
        CREATE TABLE IF NOT EXISTS readings (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            sensor_id   TEXT,
            temperature REAL,
            avg_2h      REAL,
            timestamp   TEXT
        )
    ''')
    conn.commit()
    conn.close()


def kafka_consumer_thread():
    consumer = KafkaConsumer(
        const.PROCESSED_TOPIC,
        bootstrap_servers=[const.BROKER_ADDR + ':' + const.BROKER_PORT],
        auto_offset_reset='latest',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    print(f'[service/kafka] Consumindo "{const.PROCESSED_TOPIC}"')
    for msg in consumer:
        data = msg.value
        with db_lock:
            conn = sqlite3.connect(DB_PATH)
            conn.execute(
                'INSERT INTO readings (sensor_id, temperature, avg_2h, timestamp) '
                'VALUES (?, ?, ?, ?)',
                (data['sensor_id'], data['temperature'],
                 data['avg_2h'],    data['timestamp'])
            )
            conn.commit()
            conn.close()
        print(f'[service/kafka] Armazenado: {data}')

@app.route('/latest', methods=['GET'])
def get_latest_reading():
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        row = conn.execute(
            'SELECT sensor_id, temperature, avg_2h, timestamp '
            'FROM readings ORDER BY id DESC LIMIT 1'
        ).fetchone()
        conn.close()
    if row:
        return jsonify({
            'sensor_id':   row[0],
            'temperature': row[1],
            'avg_2h':      row[2],
            'timestamp':   row[3],
        })
    return jsonify({'sensor_id': '', 'temperature': 0.0, 'avg_2h': 0.0, 'timestamp': ''})


@app.route('/history', methods=['GET'])
def get_history():
    hours = request.args.get('hours', 1, type=int)
    if hours <= 0:
        hours = 1
    since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        rows = conn.execute(
            'SELECT sensor_id, temperature, avg_2h, timestamp '
            'FROM readings WHERE timestamp >= ? ORDER BY timestamp',
            (since,)
        ).fetchall()
        conn.close()
    readings = [
        {'sensor_id': r[0], 'temperature': r[1], 'avg_2h': r[2], 'timestamp': r[3]}
        for r in rows
    ]
    return jsonify({'hours': hours, 'count': len(readings), 'readings': readings})


@app.route('/stats', methods=['GET'])
def get_stats():
    hours = request.args.get('hours', 2, type=int)
    if hours <= 0:
        hours = 2
    since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        row = conn.execute(
            'SELECT MIN(temperature), MAX(temperature), '
            '       AVG(temperature), COUNT(*) '
            'FROM readings WHERE timestamp >= ?',
            (since,)
        ).fetchone()
        conn.close()
    if row and row[3] > 0:
        return jsonify({
            'min_temp': round(row[0], 2),
            'max_temp': round(row[1], 2),
            'avg_temp': round(row[2], 2),
            'count':    row[3],
            'period':   f'Últimas {hours} hora(s)',
        })
    return jsonify({
        'min_temp': 0.0, 'max_temp': 0.0, 'avg_temp': 0.0, 'count': 0,
        'period':   f'Últimas {hours} hora(s) — sem dados',
    })

if __name__ == '__main__':
    logging.basicConfig()
    init_db()

    t = threading.Thread(target=kafka_consumer_thread, daemon=True)
    t.start()

    print(f'[service/rest] Servidor RESTful escutando em '
          f'http://{const.REST_HOST}:{const.REST_PORT}')
    app.run(host='0.0.0.0', port=int(const.REST_PORT))

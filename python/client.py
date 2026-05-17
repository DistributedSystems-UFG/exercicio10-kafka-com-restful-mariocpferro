import requests
import const

BASE_URL = f'http://{const.REST_HOST}:{const.REST_PORT}'


def run():
    resp = requests.get(f'{BASE_URL}/latest')
    resp.raise_for_status()
    data = resp.json()
    print('=== Leitura mais recente ===')
    print(f'  Sensor     : {data["sensor_id"]}')
    print(f'  Temperatura: {data["temperature"]:.2f} °C')
    print(f'  Média 2h   : {data["avg_2h"]:.2f} °C')
    print(f'  Timestamp  : {data["timestamp"]}')

    resp = requests.get(f'{BASE_URL}/history', params={'hours': 1})
    resp.raise_for_status()
    data = resp.json()
    readings = data['readings']
    print(f'\n=== Histórico (última 1 hora) — {data["count"]} leituras ===')
    print(f'  {r["timestamp"]}  temp={r["temperature"]:.2f}°C  avg_2h={r["avg_2h"]:.2f}°C')

    resp = requests.get(f'{BASE_URL}/stats', params={'hours': 2})
    resp.raise_for_status()
    data = resp.json()
    print(f'\n=== Estatísticas ({data["period"]}) ===')
    print(f'  Mínima : {data["min_temp"]:.2f} °C')
    print(f'  Máxima : {data["max_temp"]:.2f} °C')
    print(f'  Média  : {data["avg_temp"]:.2f} °C')
    print(f'  Total  : {data["count"]} leituras')


if __name__ == '__main__':
    run()

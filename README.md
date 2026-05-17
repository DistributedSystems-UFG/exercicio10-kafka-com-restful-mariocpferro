# Exercício 10 — Kafka + RESTful

Variação do exercício 9: o serviço gRPC foi substituído por uma **API RESTful** (Flask + JSON).

## Arquitetura

```
(1) sensor.py ──Kafka──► (2) processor.py ──Kafka──► (3) service.py ◄──HTTP/JSON──► (4) client.py
   [Produtor]   raw topic   [Consumidor/Produtor]  processed topic  [Consumidor/Serviço]  [Cliente]
```

| Componente | Papel | Descrição |
|---|---|---|
| `sensor.py` | Produtor | Simula sensor; publica em `temperature-raw` apenas quando variação ≥ 0,5 °C |
| `processor.py` | Consumidor/Produtor | Calcula média móvel das últimas 2h e publica em `temperature-processed` |
| `service.py` | Consumidor/Serviço | Persiste dados no SQLite e expõe API RESTful para consultas |
| `client.py` | Cliente REST | Consulta leitura mais recente, histórico e estatísticas via HTTP |

## Dependências

```bash
pip install kafka-python flask requests
```

## Configuração

Edite `python/const.py` com o endereço do broker Kafka e a porta REST:

```python
BROKER_ADDR = '172.31.91.151'   # broker Kafka
BROKER_PORT = '9092'
REST_HOST   = 'localhost'        # serviço REST corre localmente
REST_PORT   = '5000'
```

## Execução

Abra **quatro terminais** separados e execute na ordem indicada:

```bash
# Terminal 1 — serviço RESTful + consumidor Kafka
cd python && python service.py

# Terminal 2 — processador (consumidor/produtor Kafka)
cd python && python processor.py

# Terminal 3 — sensor simulado (produtor Kafka)
cd python && python sensor.py

# Terminal 4 — cliente REST (pode ser executado várias vezes)
cd python && python client.py
```

## API REST — endpoints disponíveis

| Método | Endpoint | Parâmetros | Descrição |
|---|---|---|---|
| `GET` | `/latest` | — | Leitura mais recente armazenada |
| `GET` | `/history` | `hours` (int, default 1) | Lista de leituras das últimas N horas |
| `GET` | `/stats` | `hours` (int, default 2) | Min / max / média das últimas N horas |

### Exemplos de resposta

**GET /latest**
```json
{
  "sensor_id": "sensor-1",
  "temperature": 24.73,
  "avg_2h": 25.01,
  "timestamp": "2025-05-17T10:00:00+00:00"
}
```

**GET /history?hours=1**
```json
{
  "hours": 1,
  "count": 42,
  "readings": [
    {"sensor_id": "sensor-1", "temperature": 24.73, "avg_2h": 25.01, "timestamp": "..."}
  ]
}
```

**GET /stats?hours=2**
```json
{
  "min_temp": 22.10,
  "max_temp": 27.85,
  "avg_temp": 25.01,
  "count": 98,
  "period": "Últimas 2 hora(s)"
}
```

## Diferenças em relação ao exercício 9 (gRPC)

| Aspecto | Exercício 9 (gRPC) | Exercício 10 (RESTful) |
|---|---|---|
| Protocolo | gRPC (HTTP/2 + Protobuf) | HTTP/1.1 + JSON |
| Contrato | `.proto` (tipado, compilado) | Endpoints documentados |
| Dependências | `grpcio`, `grpcio-tools` | `flask`, `requests` |
| Geração de código | `generate_proto.py` | Não necessário |
| Serialização | Protobuf (binário) | JSON (texto) |

## Fluxo de dados

```
sensor.py:
  leitura aleatória ──[variação ≥ 0,5°C]──► {sensor_id, temperature, timestamp}
                                                      │ Kafka: temperature-raw

processor.py:
  {sensor_id, temperature, timestamp} ──► janela deslizante 2h
                                      ──► {sensor_id, temperature, avg_2h, timestamp}
                                                      │ Kafka: temperature-processed

service.py (thread Kafka):
  {sensor_id, temperature, avg_2h, timestamp} ──► SQLite (temperatures.db)

service.py (Flask) ◄──► client.py:
  GET /latest        → leitura mais recente
  GET /history?hours → lista de leituras do período
  GET /stats?hours   → min / max / média do período
```

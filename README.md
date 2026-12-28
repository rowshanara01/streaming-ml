#### Streaming ML with Kafka ####

Real-time fraud scoring. Transactions flow through Kafka; an online-learning model scores each event as it arrives and then learns from its label, with no batch retraining.

#### How it works ####
1. `producer.py` publishes synthetic transactions (about 5% fraud) to the `transactions` topic.
2. `consumer.py` reads each event, predicts a risk score, publishes it to `risk-scores`, then updates the model with `learn_one`.
3. Running accuracy is printed as the stream progresses.

## Tech stack
Python, Apache Kafka, confluent-kafka, River (online ML), Docker

## Setup
```bash
cd 04-streaming-ml
docker compose up -d                 # starts Kafka on localhost:9092
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

Run in two terminals:
```bash
python consumer.py
python producer.py
```

## Expected output
Lines like `42 0.031 Accuracy: 95.12%` from the consumer as events stream in.

## Project structure
```
04-streaming-ml/
├── producer.py
├── consumer.py
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Roadmap
- Node.js producer
- WebSocket feed to a live Next.js dashboard
- Redis feature store
- Latency benchmark (p95 / p99)
- Dead-letter topic and monitoring

import json, random, time
from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092"})
for i in range(1000):
    amount = random.uniform(5, 200)
    fraud = random.random() < 0.05
    if fraud: amount = random.uniform(800, 5000)
    event = {"id": i, "features": {"amount": amount, "hour": random.randint(0, 23)}, "label": fraud}
    p.produce("transactions", json.dumps(event))
    p.poll(0); time.sleep(0.05)
p.flush()

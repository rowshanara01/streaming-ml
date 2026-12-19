import json
from confluent_kafka import Consumer, Producer
from river import linear_model, preprocessing, metrics

model = preprocessing.StandardScaler() | linear_model.LogisticRegression()
acc = metrics.Accuracy()
consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "ml", "auto.offset.reset": "earliest"})
consumer.subscribe(["transactions"])
producer = Producer({"bootstrap.servers": "localhost:9092"})

while True:
    msg = consumer.poll(1.0)
    if msg is None or msg.error():
        continue
    e = json.loads(msg.value())
    x, y = e["features"], e.get("label")
    prob = model.predict_proba_one(x).get(True, 0.0)
    producer.produce("risk-scores", json.dumps({"id": e["id"], "risk": prob}))
    if y is not None:
        acc.update(y, model.predict_one(x))
        model.learn_one(x, y)
        print(e["id"], round(prob, 3), acc)

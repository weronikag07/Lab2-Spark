
from kafka import KafkaConsumer
from collections import defaultdict
import json
from datetime import datetime

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

user_transactions = defaultdict(list)

print("Nasłuchuję anomalii...")

for message in consumer:

    transaction = message.value

    user_id = transaction['user_id']
    timestamp = transaction['timestamp']

    current_time = datetime.fromisoformat(timestamp)

    user_transactions[user_id].append(current_time)

    valid_transactions = []

    for t in user_transactions[user_id]:

        diff = (current_time - t).total_seconds()

        if diff <= 60:
            valid_transactions.append(t)

    user_transactions[user_id] = valid_transactions

    if len(user_transactions[user_id]) > 3:


        print("ALERT")
        print("za dużo transakcji w krótkim czasie")
        print("user_id:", user_id)
        print("liczba transakcji:", len(user_transactions[user_id]))
        print("timestamp:", timestamp)


from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

tx_number = 1

while True:

    transaction = {
        "tx_id": "TX" + str(tx_number),
        "user_id": random.choice(["u01", "u01", "u02"]),
        "amount": round(random.uniform(5.0, 5000.0), 2),
        "store": random.choice(["Warszawa", "Kraków", "Gdańsk", "Wrocław"]),
        "category": random.choice(["elektronika", "odzież", "żywność", "książki"]),
        "timestamp": datetime.now().isoformat()
    }

    producer.send('transactions', transaction)

    print(transaction)

    tx_number += 1

    time.sleep(1)

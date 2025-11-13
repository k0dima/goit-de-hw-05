import uuid
import time
import random

from producer import producer
from topic_names import TOPIC_NAMES

# Генеруємо постійний ID датчика для цього запуску
sensor_id = f'building_{random.randint(1000, 9999)}'
topic_name = TOPIC_NAMES['building_sensors']

print(f"Starting sensor with ID: {sensor_id}")

# Відправлення повідомлень в топік
try:
    while True:
        data = {
            "id": sensor_id,
            "timestamp": time.time(),  # Часова мітка
            "humidity": random.randint(15, 85),
            "temperature": random.randint(25, 45),  # Температура від 25 до 45
        }
        producer.send(topic_name, key=sensor_id, value=data)
        producer.flush()  # Очікування, поки всі повідомлення будуть відправлені
        print(
            f"Sent: Temperature={data['temperature']}°C, Humidity={data['humidity']}%")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nStopping sensor...")
except Exception as e:
    print(f"An error occurred: {e}")
finally:
    producer.close()  # Закриття producer

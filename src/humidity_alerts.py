import datetime

from consumer import consumer
from topic_names import TOPIC_NAMES


# Назва топіку
humidity_alerts = TOPIC_NAMES['humidity_alerts']

# Підписка на тему
consumer.subscribe([humidity_alerts])

print("Humidity alerts consumer started. Listening for humidity alerts...")

# Обробка сповіщень про вологість
try:
    for message in consumer:
        value = message.value
        message_datetime = datetime.datetime.fromtimestamp(
            value["timestamp"]).strftime('%Y-%m-%d %H:%M:%S')

        # Виводимо повідомлення про перевищення порогового значення
        alert_msg = value.get("alert_message",
                              f"Humidity is {'too high' if value['humidity'] > 80 else 'too low'}: "
                              f"{value['humidity']}% (threshold: {80 if value['humidity'] > 80 else 20}%)")
        print(
            f"[HUMIDITY ALERT] Sensor ID: {value['id']} | {alert_msg} | Timestamp: {message_datetime}")

except KeyboardInterrupt:
    print("\nStopping humidity alerts consumer...")
except Exception as e:
    print(f"An error occurred: {e}")
finally:
    consumer.close()  # Закриття consumer

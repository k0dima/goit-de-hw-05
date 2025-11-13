import datetime
from consumer import consumer
from topic_names import TOPIC_NAMES


# Назва топіку
temperature_alerts = TOPIC_NAMES['temperature_alerts']

# Підписка на тему
consumer.subscribe([temperature_alerts])

print("Temperature alerts consumer started. Listening for temperature alerts...")

# Обробка сповіщень про температуру
try:
    for message in consumer:
        value = message.value
        message_datetime = datetime.datetime.fromtimestamp(
            value["timestamp"]).strftime('%Y-%m-%d %H:%M:%S')

        # Виводимо повідомлення про перевищення порогового значення
        alert_msg = value.get(
            "alert_message", f"Temperature is too high: {value['temperature']}°C (threshold: 40°C)")
        print(
            f"[TEMPERATURE ALERT] Sensor ID: {value['id']} | {alert_msg} | Timestamp: {message_datetime}")

except KeyboardInterrupt:
    print("\nStopping temperature alerts consumer...")
except Exception as e:
    print(f"An error occurred: {e}")
finally:
    consumer.close()  # Закриття consumer

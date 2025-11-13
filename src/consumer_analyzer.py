from consumer import consumer
from producer import producer
from topic_names import TOPIC_NAMES


temperature_alerts = TOPIC_NAMES['temperature_alerts']
humidity_alerts = TOPIC_NAMES['humidity_alerts']

# Підписка на тему
consumer.subscribe([TOPIC_NAMES['building_sensors']])

print("Consumer analyzer started. Listening for sensor data...")

# Обробка повідомлень з топіку
try:
    for message in consumer:
        sensor_data = message.value
        temperature = sensor_data['temperature']
        humidity = sensor_data['humidity']
        sensor_id = sensor_data['id']

        # Перевірка температури
        if temperature > 40:
            alert_message = f"Temperature is too high: {temperature}°C (threshold: 40°C)"
            print(f"[ALERT] Sensor {sensor_id}: {alert_message}")
            alert_data = {
                **sensor_data,
                "alert_message": alert_message,
                "alert_type": "temperature_high"
            }
            producer.send(temperature_alerts, key=sensor_id, value=alert_data)
            producer.flush()

        # Перевірка вологості
        if humidity > 80 or humidity < 20:
            alert_type = "too high" if humidity > 80 else "too low"
            threshold = 80 if humidity > 80 else 20
            alert_message = f"Humidity is {alert_type}: {humidity}% (threshold: {threshold}%)"
            print(f"[ALERT] Sensor {sensor_id}: {alert_message}")
            alert_data = {
                **sensor_data,
                "alert_message": alert_message,
                "alert_type": f"humidity_{alert_type.replace(' ', '_')}"
            }
            producer.send(humidity_alerts, key=sensor_id, value=alert_data)
            producer.flush()

except KeyboardInterrupt:
    print("\nStopping consumer analyzer...")
except Exception as e:
    print(f"An error occurred: {e}")
finally:
    consumer.close()  # Закриття consumer
    producer.close()  # Закриття producer

# ================================================================
# mqtt_client.py — Cliente MQTT que actúa como puente hacia Django
# ================================================================
# Este módulo se ejecuta junto con Django y escucha mensajes MQTT
# provenientes del broker. Cada mensaje recibido se envía al canal
# de WebSockets "mqtt_logs", que el consumer transmitirá al frontend.
# ================================================================

import json
import threading
import time
import paho.mqtt.client as mqtt
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer

# ---------------------------------------------------------------
# Parámetros del broker
# ---------------------------------------------------------------
BROKER = "192.168.50.200"   # Dirección IP de broker Mosquitto
PORT   = 1880               # Puerto del broker
TOPIC  = "mocap/#"          # Escucha todos los subtopics bajo mocap/
QOS    = 0                  # Nivel de servicio (QoS)


detected_topics = set()

# ---------------------------------------------------------------
# Función que se llama al conectarse correctamente al broker
# ---------------------------------------------------------------
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print(f"[MQTT] Conectado exitosamente al broker {BROKER}:{PORT}")
        client.subscribe(TOPIC, qos=QOS)
        print(f"[MQTT] Suscrito al tópico: {TOPIC}")
    else:
        print(f"[MQTT] Error de conexión. Código: {rc}")

# ---------------------------------------------------------------
# Función que maneja cada mensaje recibido desde MQTT
# ---------------------------------------------------------------
def on_message(client, userdata, msg):
    try:
        # Decodifica el payload
        payload = msg.payload.decode("utf-8")

        detected_topics.add(msg.topic)


        # Obtiene referencia al channel layer (para comunicación WS)
        channel_layer = get_channel_layer()

        # Envía el mensaje al grupo "mqtt_logs"
        async_to_sync(channel_layer.group_send)(
            "mqtt_logs",  # nombre del grupo compartido con WebSockets
            {
                "type": "mqtt_message",  # nombre del evento que manejará el consumer
                "topic": msg.topic,
                "payload": payload,
            },
        )

        # También muestra en consola
        print(f"[MQTT] Mensaje recibido en {msg.topic}: {payload[:100]}...")
        time.sleep(0.23)  # Delay de 20 ms para evitar saturación

    except Exception as e:
        print(f"[ERROR MQTT] No se pudo procesar mensaje: {e}")
    


# ---------------------------------------------------------------
# Función para iniciar el cliente MQTT en un hilo aparte
# ---------------------------------------------------------------
def start_mqtt_client():
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message

    # Conecta al broker
    client.connect(BROKER, PORT, keepalive=60)

    # Ejecuta el loop en un hilo aparte (no bloquea Django)
    thread = threading.Thread(target=client.loop_forever, daemon=True)
    thread.start()

    print("[MQTT] Cliente MQTT iniciado en segundo plano.")

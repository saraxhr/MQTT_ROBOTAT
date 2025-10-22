



# ================================================================

#Código 2 
# ================================================================
# mqtt_client.py — Cliente MQTT que actúa como puente hacia Django
# ================================================================
# Este módulo se ejecuta junto con Django y escucha mensajes MQTT
# provenientes del broker. Cada mensaje recibido se envía al canal
# de WebSockets "mqtt_logs", que el consumer transmitirá al frontend.
# ================================================================

import json
import threading
import socket                 # <-- Importado para detectar IP local
import paho.mqtt.client as mqtt
from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer

# ---------------------------------------------------------------
# Parámetros base del broker (Robotat)
# ---------------------------------------------------------------
BROKER_ROBOTAT = "192.168.50.200"   # IP del broker Mosquitto en Robotat
BROKER_LOCAL   = "localhost"        # Simulación MQTT local cuando estás fuera
PORT           = 1880               # Puerto del broker
TOPIC          = "mocap/#"          # Escucha todos los subtopics bajo mocap/
QOS            = 0                  # Nivel de servicio (QoS)

# ---------------------------------------------------------------
# Función para detectar si estás en la red del Robotat
# ---------------------------------------------------------------
def is_robotat_network():
    """
    Retorna True si la IP local pertenece al rango 192.168.50.x.
    De lo contrario, retorna False.
    """
    try:
        hostname = socket.gethostname()                 # Obtiene el nombre del host
        local_ip = socket.gethostbyname(hostname)       # Determina IP actual
        print(f"[MQTT] IP local detectada: {local_ip}") # Muestra IP detectada
        return local_ip.startswith("192.168.50.")       # Evalúa si pertenece a la red Robotat
    except Exception as e:
        print(f"[MQTT] No se pudo determinar la IP local: {e}")
        return False

# ---------------------------------------------------------------
# Callbacks de conexión y recepción de mensajes
# ---------------------------------------------------------------
def on_connect(client, userdata, flags, rc):
    """
    Se ejecuta automáticamente cuando el cliente MQTT logra conectarse al broker.
    """
    if rc == 0:
        print(f"[MQTT] Conectado exitosamente al broker {client._host}:{client._port}")
        client.subscribe(TOPIC, qos=QOS)
        print(f"[MQTT] Suscrito al tópico: {TOPIC}")
    else:
        print(f"[MQTT] Error de conexión. Código: {rc}")

def on_message(client, userdata, msg):
    """
    Se ejecuta cada vez que llega un mensaje MQTT al tópico suscrito.
    """
    try:
        # Decodifica el mensaje recibido desde MQTT
        payload = msg.payload.decode("utf-8")

        # Envía el mensaje al grupo "mqtt_logs" mediante Channels
        channel_layer = get_channel_layer()
        async_to_sync(channel_layer.group_send)(
            "mqtt_logs",
            {
                "type": "mqtt_message",   # Evento que manejará el consumer
                "topic": msg.topic,       # Tópico MQTT
                "payload": payload,       # Contenido del mensaje
            },
        )

        # Muestra en consola los primeros caracteres (para depuración)
        print(f"[MQTT] Mensaje recibido en {msg.topic}: {payload[:100]}...")

    except Exception as e:
        print(f"[ERROR MQTT] No se pudo procesar mensaje: {e}")

# ---------------------------------------------------------------
# Inicialización del cliente MQTT
# ---------------------------------------------------------------
def start_mqtt_client():
    """
    Inicia el cliente MQTT en un hilo aparte.
    Si no estás en la red del Robotat, usa un broker local (localhost)
    para simular la comunicación MQTT sin generar errores.
    """
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message

    # --- Detecta red actual ---
    if is_robotat_network():
        broker = BROKER_ROBOTAT
        print("[MQTT] Red Robotat detectada. Se conectará al broker oficial.")
    else:
        broker = BROKER_LOCAL
        print("[MQTT] Red Robotat no detectada. Se usará broker local (simulación).")

    # --- Intento de conexión ---
    try:
        client.connect(broker, PORT, keepalive=60)
        thread = threading.Thread(target=client.loop_forever, daemon=True)
        thread.start()
        print(f"[MQTT] Cliente MQTT iniciado y escuchando en {broker}:{PORT}")

    except Exception as e:
        print(f"[MQTT] No se pudo conectar al broker ({broker}:{PORT}): {e}")
        print("[MQTT] Django continuará ejecutándose sin conexión MQTT.")

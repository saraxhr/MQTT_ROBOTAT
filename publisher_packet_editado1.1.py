# ===============================================================
# Publisher MQTT + NatNet 
# ===============================================================

# --- Importaciones estándar ---
import json
import hashlib
from datetime import datetime
from enum import Enum

# --- Cliente MQTT (paho-mqtt) ---
import paho.mqtt.client as mqtt

# --- Importaciones NatNet / numpy ---
from NatNetClient import NatNetClient
import numpy as np

# === Tabla global de datos de MoCap ===
mocap_data = np.empty([100, 7])

# === Parámetros de conexión MQTT ===
BROKER = "192.168.50.75"
PORT   = 1883
TOPIC_ALL = "mocap/all"
TOPIC_TELEMETRY_BASE = "mocap/telemetry/"
TOPIC_CONTROL_BASE   = "mocap/control/"
QOS    = 0

# ===============================================================
# ENUMERACIONES
# ===============================================================

# ---------------------------------------------------------------
# Fuente del paquete (src)
# ---------------------------------------------------------------
class Source(Enum):
    # Nodos principales
    ROBOTAT_SERVER = 0
    USER_PC = 1

    # Pololu (00–32)
    POLOLU_00 = 10
    POLOLU_01 = 11
    POLOLU_02 = 12
    POLOLU_03 = 13
    POLOLU_04 = 14
    POLOLU_05 = 15
    POLOLU_06 = 16
    POLOLU_07 = 17
    POLOLU_08 = 18
    POLOLU_09 = 19
    POLOLU_10 = 20
    POLOLU_11 = 21
    POLOLU_12 = 22
    POLOLU_13 = 23
    POLOLU_14 = 24
    POLOLU_15 = 25
    POLOLU_16 = 26
    POLOLU_17 = 27
    POLOLU_18 = 28
    POLOLU_19 = 29
    POLOLU_20 = 30
    POLOLU_21 = 31
    POLOLU_22 = 32
    POLOLU_23 = 33
    POLOLU_24 = 34
    POLOLU_25 = 35
    POLOLU_26 = 36
    POLOLU_27 = 37
    POLOLU_28 = 38
    POLOLU_29 = 39
    POLOLU_30 = 40
    POLOLU_31 = 41
    POLOLU_32 = 42

    # Crazyflie (00–20)
    CRAZYFLIE_00 = 50
    CRAZYFLIE_01 = 51
    CRAZYFLIE_02 = 52
    CRAZYFLIE_03 = 53
    CRAZYFLIE_04 = 54
    CRAZYFLIE_05 = 55
    CRAZYFLIE_06 = 56
    CRAZYFLIE_07 = 57
    CRAZYFLIE_08 = 58
    CRAZYFLIE_09 = 59
    CRAZYFLIE_10 = 60
    CRAZYFLIE_11 = 61
    CRAZYFLIE_12 = 62
    CRAZYFLIE_13 = 63
    CRAZYFLIE_14 = 64
    CRAZYFLIE_15 = 65
    CRAZYFLIE_16 = 66
    CRAZYFLIE_17 = 67
    CRAZYFLIE_18 = 68
    CRAZYFLIE_19 = 69
    CRAZYFLIE_20 = 70

    # MaxArm (00–20)
    MAXARM_00 = 80
    MAXARM_01 = 81
    MAXARM_02 = 82
    MAXARM_03 = 83
    MAXARM_04 = 84
    MAXARM_05 = 85
    MAXARM_06 = 86
    MAXARM_07 = 87
    MAXARM_08 = 88
    MAXARM_09 = 89
    MAXARM_10 = 90
    MAXARM_11 = 91
    MAXARM_12 = 92
    MAXARM_13 = 93
    MAXARM_14 = 94
    MAXARM_15 = 95
    MAXARM_16 = 96
    MAXARM_17 = 97
    MAXARM_18 = 98
    MAXARM_19 = 99
    MAXARM_20 = 100


# ---------------------------------------------------------------
# Tipo de paquete (ptp)
# ---------------------------------------------------------------
class PacketType(Enum):
    DATA = 0
    COMMAND = 1
    MOCAP = 2


# ---------------------------------------------------------------
# Identificador del paquete (pid)
# ---------------------------------------------------------------
class PacketID(Enum):
    # --- Para paquetes DATA ---
    STATE = 0
    SENSOR = 1
    MESSAGE = 2

    # --- Para paquetes COMMAND ---
    FORCE_STOP = 10
    FORWARD = 11
    BACKWARD = 12
    LEFT = 13
    RIGHT = 14

    # --- Para paquetes MOCAP ---
    # En lugar de escribir los 99 manualmente, se generan dinámicamente:
    # Esto crea atributos MARKER_01 a MARKER_99 con valores consecutivos
    pass


# --- Generación dinámica de los markers MOCAP (01–99) ---
for i in range(1, 100):
    setattr(PacketID, f"MARKER_{i:02d}", i + 100)


# === Estado global del cliente MQTT ===
_mqtt = None
# === Lista dinámica de tópicos activos ===
active_topics = set()



def _init_mqtt():
    global _mqtt
    if _mqtt is not None:
        return
    client = mqtt.Client()
        # --- Callbacks para comandos de suscripción ---
    def on_message(client, userdata, msg):
        """Recibe comandos para activar/desactivar envío de datos en topics específicos."""
        global active_topics
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
            cmd = payload.get("cmd")
            topic = payload.get("topic")

            if cmd == "subscribe" and topic:
                active_topics.add(topic)
                print(f"[INFO] Activado envío a {topic}")
            elif cmd == "unsubscribe" and topic:
                active_topics.discard(topic)
                print(f"[INFO] Desactivado envío a {topic}")
        except Exception as e:
            print(f"[ERROR] Procesando comando MQTT: {e}")

    # Suscribirse a los topics de control de estado
    client.on_message = on_message
    client.subscribe("mocap/status/#", qos=0)

    client.connect(BROKER, PORT, keepalive=60)
    client.loop_start()
    _mqtt = client



def _calculate_checksum(packet_dict: dict) -> str:
    """Calcula el checksum del paquete (excluyendo el propio campo 'cks')."""
    temp_packet = {k: v for k, v in packet_dict.items() if k != "cks"}
    json_bytes = json.dumps(temp_packet, separators=(',', ':'), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(json_bytes).hexdigest()


def _publish_packet(packet: dict):
    payload_out = json.dumps(packet, separators=(',', ':'), ensure_ascii=False)
    _mqtt.publish(TOPIC_ALL, payload_out, qos=QOS, retain=False)
    
     # Publicar en los tópicos activos
    for topic in active_topics:
        _mqtt.publish(topic, payload_out, qos=QOS, retain=False)


def receive_new_frame(data_dict):
    pass
    # order_list=[ "frameNumber", "markerSetCount", "unlabeledMarkersCount", "rigidBodyCount", "skeletonCount",
    #              "labeledMarkerCount", "timecode", "timecodeSub", "timestamp", "isRecording", "trackedModelsChanged" ]
    # dump_args = False
    # if dump_args == True:
    #     out_string = "    "
    #     for key in data_dict:
    #         out_string += key + "="
    #         if key in data_dict :
    #             out_string += data_dict[key] + " "
    #         out_string+="/"
    #     print(out_string)


def receive_rigid_body_frame(id, position, rotation):
    #print("ID: " + str(id) + " position: [" + str(position[0]) + ", " + str(position[1]) + ", " + str(position[2]) + "]")
    #mocap_data[id, 0] = position[0];
    #mocap_data[id, 1] = position[1];
    #mocap_data[id, 2] = position[2];
    #mocap_data[id, 3] = rotation[3];
    #mocap_data[id, 4] = rotation[0];
    #mocap_data[id, 5] = rotation[1];
    #mocap_data[id, 6] = rotation[2];
    print(f"Hola, {id}")


# ===============================================================
# WRAPPER: PUBLICA EL PAQUETE EN MQTT
# ===============================================================
def on_rigid_body(id, position, rotation):

    _init_mqtt()
    receive_rigid_body_frame(id, position, rotation)

    # ---- Construcción de pose_payload ----
    pose_payload = {}
    pose_payload["pose"] = {}
    pose_payload["pose"]["position"] = {}
    pose_payload["pose"]["position"]["x"] = float(position[0])
    pose_payload["pose"]["position"]["y"] = float(position[1])
    pose_payload["pose"]["position"]["z"] = float(position[2])
    pose_payload["pose"]["rotation"] = {}
    pose_payload["pose"]["rotation"]["qx"] = float(rotation[0])
    pose_payload["pose"]["rotation"]["qy"] = float(rotation[1])
    pose_payload["pose"]["rotation"]["qz"] = float(rotation[2])
    pose_payload["pose"]["rotation"]["qw"] = float(rotation[3])

    # ---- Cálculo tamaño del payload ----
    payload_json = json.dumps(pose_payload, separators=(',', ':'), ensure_ascii=False)
    payload_size_bytes = len(payload_json.encode("utf-8"))

    # ---- Paquete final ----
    packet = {
        "src": Source.ROBOTAT_SERVER.value,                          # Fuente (Enum)
        #"src": Source.POLOLU_03.value,
        #"src": Source.USER_PC.value, 
        "pts": datetime.utcnow().timestamp(),                      # Timestamp UNIX
        "ptp": PacketType.MOCAP.value,                              # Tipo de paquete (Enum)
        #Agarra valores de 1 a 99 y si no existe usa 01 por default. 
        "pid": getattr(PacketID, f"MARKER_{id:02d}", PacketID.MARKER_01).value,  # ID
        "psb": payload_size_bytes,                                 # Tamaño del payload
        "pld": pose_payload,                                       # Payload (pose)
        "cks": None                                                # Checksum 
    }

    # ---- Calcular y asignar checksum ----
    packet["cks"] = _calculate_checksum(packet)

    # ---- Publicar en MQTT ----
    _publish_packet(packet)


# ===============================================================
# MAIN PROGRAM
# ===============================================================
streaming_client = NatNetClient()
streaming_client.set_print_level(0)
streaming_client.new_frame_listener = receive_new_frame
streaming_client.rigid_body_listener = on_rigid_body
streaming_client.run()

# ===============================================================
# Subscriber MQTT – Compatible con Robotat Publisher (v2)
# ===============================================================
# Recibe mensajes desde el broker MQTT, valida su formato y checksum,
# e interpreta sus campos (Source, PacketType, PacketID).
# ===============================================================

import json
import hashlib
from enum import Enum
import paho.mqtt.client as mqtt

# ===============================================================
# ENUMERACIONES
# ===============================================================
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

class PacketType(Enum):
    DATA = 0
    COMMAND = 1
    MOCAP = 2


class PacketID(Enum):
    # --- DATA ---
    STATE = 0
    SENSOR = 1
    MESSAGE = 2
    # --- COMMAND ---
    FORCE_STOP = 10
    FORWARD = 11
    BACKWARD = 12
    LEFT = 13
    RIGHT = 14
    # MOCAP (MARKER_01–MARKER_99 se interpretan dinámicamente)

# ===============================================================
# PARÁMETROS DEL BROKER
# ===============================================================
BROKER = "192.168.50.200"   # Dirección del broker Mosquitto
PORT   = 1880               # Puerto 
TOPIC  = "mocap/#"          # Escucha todos los subtopics bajo mocap/
QOS    = 0

# ===============================================================
# FUNCIONES AUXILIARES
# ===============================================================

def calculate_checksum(packet_dict: dict) -> str:
    """Calcula SHA-256 del paquete (sin el campo 'cks')."""
    temp_packet = {k: v for k, v in packet_dict.items() if k != "cks"}
    json_bytes = json.dumps(temp_packet, separators=(',', ':'), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(json_bytes).hexdigest()


def interpret_source(src_value: int) -> str:
    """Convierte el valor numérico de 'src' en texto legible."""
    for s in Source:
        if s.value == src_value:
            return s.name
    return f"UNKNOWN({src_value})"


def interpret_packet_type(ptp_value: int) -> str:
    """Convierte el valor numérico de 'ptp' en texto legible."""
    for p in PacketType:
        if p.value == ptp_value:
            return p.name
    return f"UNKNOWN({ptp_value})"


def interpret_packet_id(pid_value: int) -> str:
    """Convierte el valor numérico de 'pid' en texto legible."""
    for pid in PacketID:
        if pid.value == pid_value:
            return pid.name
    if 100 < pid_value < 200:
        return f"MARKER_{pid_value-100:02d}"
    return f"UNKNOWN({pid_value})"


def validate_packet_structure(packet: dict) -> bool:
    """
    Verifica que el paquete contenga todos los campos obligatorios
    y que tengan el tipo de dato correcto.
    """
    required_fields = {
        "src": int,
        "pts": (int, float),
        "ptp": int,
        "pid": int,
        "psb": int,
        "pld": dict,
        "cks": str
    }

    for field, expected_type in required_fields.items():
        if field not in packet:
            print(f"[WARN] Campo faltante: {field}")
            return False
        if not isinstance(packet[field], expected_type):
            print(f"[WARN] Tipo incorrecto en '{field}'. Se esperaba {expected_type}, se recibió {type(packet[field])}")
            return False

    return True


# ===============================================================
# CALLBACKS MQTT
# ===============================================================

def on_connect(client, userdata, flags, rc):
    """Callback ejecutado al conectar con el broker."""
    if rc == 0:
        print(f"[OK] Conectado al broker MQTT ({BROKER}:{PORT})")
        client.subscribe(TOPIC, qos=QOS)
        print(f"[OK] Suscrito al tópico: {TOPIC}")
    else:
        print(f"[ERROR] Fallo de conexión. Código: {rc}")


def on_message(client, userdata, msg):
    """Callback ejecutado al recibir un mensaje."""
    try:
        # --- Decodifica el mensaje JSON ---
        payload = json.loads(msg.payload.decode("utf-8"))

        # --- Verifica estructura ---
        if not validate_packet_structure(payload):
            print("[ERROR] Paquete rechazado: formato inválido ❌")
            return

        # --- Verifica checksum ---
        cks_local = calculate_checksum(payload)
        cks_remote = payload.get("cks", None)
        checksum_ok = (cks_local == cks_remote)

        # --- Interpreta campos ---
        src_name = interpret_source(payload.get("src"))
        ptp_name = interpret_packet_type(payload.get("ptp"))
        pid_name = interpret_packet_id(payload.get("pid"))
        pld = payload.get("pld")

        # --- Despliega resultado ---
        print("\n📦 Nuevo paquete recibido")
        print("──────────────────────────────")
        print(f"Tópico:     {msg.topic}")
        print(f"Source:     {src_name}")
        print(f"Tipo:       {ptp_name}")
        print(f"Packet ID:  {pid_name}")
        print(f"Checksum:   {'✅ OK' if checksum_ok else '❌ ERROR'}")
        print("Payload:")
        print(json.dumps(pld, indent=4, ensure_ascii=False))
        print("──────────────────────────────")

    except json.JSONDecodeError:
        print("[ERROR] El mensaje recibido no es un JSON válido ❌")
    except Exception as e:
        print(f"[ERROR] Excepción al procesar mensaje: {e}")


def on_disconnect(client, userdata, rc):
    """Callback ejecutado al desconectarse del broker."""
    print("[INFO] Desconectado del broker MQTT.")


# ===============================================================
# MAIN PROGRAM
# ===============================================================

if __name__ == "__main__":
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    client.on_disconnect = on_disconnect

    print(f"[INFO] Conectando al broker {BROKER}:{PORT} ...")
    client.connect(BROKER, PORT, keepalive=60)

    try:
        print("[INFO] Esperando mensajes...\n")
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n[STOP] Interrupción manual. Cerrando conexión...")
        client.disconnect()

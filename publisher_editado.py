# ===============================================================
# Publisher MQTT + NatNet 
# ===============================================================

# --- Importaciones estándar ---
import json

from datetime import datetime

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
TOPIC  = "Robotat"
QOS    = 0

# === Metadatos del paquete ===
SOURCE        = "mocap_node"
TYPE_VALUE    = "data"
COMMAND_NAME  = "send_pose"

# === Estado global del cliente MQTT ===
_mqtt = None


def _init_mqtt():
    global _mqtt
    if _mqtt is not None:
        return
    client = mqtt.Client()
    client.connect(BROKER, PORT, keepalive=60)
    client.loop_start()
    _mqtt = client


def _publish_packet(packet: dict):
    payload_out = json.dumps(packet, separators=(',', ':'), ensure_ascii=False)
    _mqtt.publish(TOPIC, payload_out, qos=QOS, retain=False)


def receive_new_frame(data_dict):
    pass
    # order_list=[ "frameNumber", "markerSetCount", "unlabeledMarkersCount", "rigidBodyCount", "skeletonCount",
                # "labeledMarkerCount", "timecode", "timecodeSub", "timestamp", "isRecording", "trackedModelsChanged" ]
    # dump_args = False
    # if dump_args == True:
        # out_string = "    "
        # for key in data_dict:
            # out_string += key + "="
            # if key in data_dict :
                # out_string += data_dict[key] + " "
            # out_string+="/"
        # print(out_string)


def receive_rigid_body_frame(id, position, rotation):
    #print("ID: " + str(id) + " position: [" + str(position[0]) + ", " + str(position[1]) + ", " + str(position[2]) + "]")
    #mocap_data[id, 0] = position[0];
    #mocap_data[id, 1] = position[1];
    #mocap_data[id, 2] = position[2];
    #mocap_data[id, 3] = rotation[3];
    #mocap_data[id, 4] = rotation[0];
    #mocap_data[id, 5] = rotation[1];
    #mocap_data[id, 6] = rotation[2];
    print (f"Hola,{id}")
    
    
    #struct.id = id
    #struct.position = position
    #print(json.dumps(np.ndarray.tolist(mocap_data[id-1])).encode())  


#Filtrado test

# ===============================================================
# WRAPPER: PUBLICA EL PAQUETE EN MQTT
# ===============================================================
def on_rigid_body(id, position, rotation):
    
    _init_mqtt()
    receive_rigid_body_frame(id, position, rotation)

    # ---- Construcción de pose_payload----
    pose_payload = {}
    pose_payload["pose"] = {}
    #pose_payload["pose"]["id"] = id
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
        "source": SOURCE,
        "ts": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "type": TYPE_VALUE,
        "command_name": COMMAND_NAME,
        "identifier": str(id),
        "payload_size_bytes": payload_size_bytes,
        "payload": pose_payload,
    }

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

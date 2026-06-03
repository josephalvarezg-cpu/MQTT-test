import json
from datetime import datetime
import paho.mqtt.client as mqtt
from pydantic import BaseModel, Field, ValidationError

# Definimos el esquema de datos esperado usando Pydantic
class LecturaSensor(BaseModel):
    sensor_id: int
    timestamp: float
    valor: float = Field(..., ge=-50.0, le=100.0) # Validación de límites físicos de temperatura
    unidad: str

BROKER = "broker.hivemq.com"
PUERTO = 1883

TOPICO_WILDCARD = "unmsm/callao/camara/+/telemetria"
# Callback cuando el cliente recibe una confirmación de conexión (CONNACK) del broker
def on_connect(client, userdata, flags, rc, properties):
    if rc == 0:
        print("Conectado exitosamente al Broker MQTT")
        # Suscribirse al tópico con comodín
        client.subscribe(TOPICO_WILDCARD)
        print(f"Suscrito a: {TOPICO_WILDCARD}")
    else:
        print(f"Error de conexión. Código de retorno: {rc}")

# Callback cuando llega un mensaje publicado al tópico suscrito
def on_message(client, userdata, msg):
    raw_payload = msg.payload.decode()
    print(f"\n[SUBSCRIBER] Mensaje recibido en {msg.topic}")
    
    # Extraer el ID de la cámara desde el tópico
    # Estructura esperada: unmsm/callao/camara/[ID_CAMARA]/telemetria
    try:
        partes_topico = msg.topic.split('/')
        id_camara = partes_topico[3]
    except IndexError:
        id_camara = "Desconocida"

    try:
        # Intentar transformar de JSON plano a Objeto Validado
        datos_json = json.loads(raw_payload)
        lectura = LecturaSensor(**datos_json)
        
        # Procesar lectura validada de forma segura
        print(f"-> Datos Validados Correctamente. ID Sensor: {lectura.sensor_id}")
        print(f"-> Temperatura Registrada: {lectura.valor} {lectura.unidad}")
        
        # Sistema de alertas en tiempo real (Umbral crítico: superior a 5 grados)
        if lectura.valor > 5.0:
            print(f"[PELIGRO] ¡Pérdida de cadena de frío en Cámara {id_camara}!")
            
    except (json.JSONDecodeError, ValidationError) as e:
        print(f"[ALERTA DE SEGURIDAD] Datos corruptos o inválidos detectados. Descartando y registrando...")
        
        # Guardar de forma persistente el error en log_errores.txt
        with open("log_errores.txt", "a", encoding="utf-8") as log_file:
            fecha_hora = datetime.now().strftime("%d-%m-%Y %H:%M:%S")
            error = str(e).replace('\n', ' ')
            log_file.write(f"[{fecha_hora}] Tópico: {msg.topic} | Payload: {raw_payload} | Detalle: {error}\n")

def main():
    cliente = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    # Asignar los callbacks de eventos de red
    cliente.on_connect = on_connect
    cliente.on_message = on_message
    cliente.connect(BROKER, PUERTO, 60)
    
    # Iniciar bucle síncrono infinito para escuchar mensajes de red
    cliente.loop_forever()

if __name__ == "__main__":
    main()

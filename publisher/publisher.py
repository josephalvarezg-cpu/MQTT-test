import time
import random
import json
import paho.mqtt.client as mqtt

# Configuración del Broker Público de Pruebas
BROKER = "broker.hivemq.com"
PUERTO = 1883
TOPICO_BASE = "unmsm/callao/camara/{id_camara}/telemetria"

CAMARAS_MONITOREADAS = ["camara_01", "camara_02"]

def conectar_mqtt():
    # Inicializar cliente MQTT utilizando la API moderna v2
    client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    print(f"Conectando al broker {BROKER}...")
    client.connect(BROKER, PUERTO, 60)
    return client

def obtener_lectura():
    rnd = random.randint(1, 6)
    if rnd == 5: 
        return "lectura" # Provoca falla de tipo
    if rnd == 4:
        return 150.0     # Provoca falla de validación pydantic
    
    return round(random.uniform(-50.0, 10.0), 2)

def main():
    cliente = conectar_mqtt()
    cliente.loop_start() # Iniciar el bucle de red de fondo
    try:
        while True:
            for id_camara in CAMARAS_MONITOREADAS:
                # Generar datos simulados del sensor
                temperatura = obtener_lectura()
                datos_sensor = {
                    "sensor_id": random.randint(400, 410),
                    "timestamp": time.time(),
                    "valor": temperatura,
                    "unidad": "Celsius"
                }
                
                # Serializar diccionario a JSON string
                mensaje = json.dumps(datos_sensor)

                topico_dinamico = TOPICO_BASE.format(id_camara=id_camara)
                
                # Publicar el mensaje con QoS 1 (Asegurar entrega)
                info = cliente.publish(topico_dinamico, mensaje, qos=1)
                info.wait_for_publish() # Bloquear hasta asegurar el envío
                
                print(f"[PUBLISHER] Enviado a {topico_dinamico}: {mensaje}")
                time.sleep(3) # Esperar 3 segundos
                
    except KeyboardInterrupt:
        print("\nDeteniendo publicador...")
    finally:
        cliente.loop_stop()
        cliente.disconnect()

if __name__ == "__main__":
    main()

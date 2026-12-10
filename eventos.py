import json
import random
import uuid
import time
from datetime import datetime
from kafka import KafkaProducer
#topic creado en kafka para guardar los eventos generados por el script
TOPIC = "eventos"
#productor de kafka para enviar los eventos generados al topic "eventos"
producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)
#creación de una lista de usuarios ficticios para simular eventos de diferentes usuarios
USUARIOS = [f"user_{i}" for i in range(1, 51)]
#creación de una lista de páginas ficticias para simular eventos en diferentes páginas de un sitio web
PAGINAS = [
    "/home",
    "/dashboard",
    "/clientes",
    "/reportes",
    "/configuracion"
]
#creación de una lista de acciones ficticias para simular diferentes tipos de eventos que un usuario puede realizar en un sitio web
ACCIONES = [
    "click",
    "search",
    "view",
    "download"
]

#método para generar un evento normal con datos aleatorios de usuario, página, acción y tiempo de respuesta
def generar_evento_normal():

    usuario = random.choice(USUARIOS)

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": usuario,
        "event_time": datetime.utcnow().isoformat(),
        "page": random.choice(PAGINAS),
        "action": random.choice(ACCIONES),
        "response_time_ms": random.randint(100, 800),
        "event_type":"normal",
        "session_id": str(uuid.uuid4())
    }

#método para generar un evento sospechoso de tipo click con datos aleatorios de usuario, página, acción y tiempo de respuesta
def generar_evento_sospechoso_click():

    usuario = "user_sospechoso"

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": usuario,
        "event_time": datetime.utcnow().isoformat(),
        "page": "/dashboard",
        "action": "click",
        "button": "btn_consultar",
        "event_type": "sospechoso",
        "response_time_ms": random.randint(100, 300)
    }

#metoodo para generar un evento de tipo bot con datos aleatorios de usuario, página, acción y tiempo de respuesta
def generar_bot():

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": "bot_user",
        "event_time": datetime.utcnow().isoformat(),
        "page": "/reportes",
        "action": "download",
        "event_type": "bot",
        "response_time_ms": 1
    }

#bucle infinito para generar eventos de manera continua y enviarlos al topic "eventos" en Kafka. La probabilidad de generar un evento normal es del 75%, un evento sospechoso del 20% y un evento de bot del 5%. Después de enviar cada evento, el script espera un tiempo aleatorio entre 0.2 y 1.5 segundos antes de generar el siguiente evento.
while True:

    prob = random.random()

    if prob < 0.75:
        evento = generar_evento_normal()

    elif prob < 0.95:
        evento = generar_evento_sospechoso_click()

    else:
        evento = generar_bot()

    producer.send(TOPIC, evento)

    print(evento)

    time.sleep(random.uniform(0.2, 1.5))
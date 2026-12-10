from kafka import KafkaConsumer
import json
import smtplib
from email.message import EmailMessage

# Función para enviar correo electrónico
def enviar_correo(alerta):
    #colocar correo de origen
    remitente = "CORREO_ORIGEN"
    #colocar correo de destino
    destinatario = "CORREO_DESTINO"

    # Contraseña de aplicación de Gmail
    password = "CONTRASEÑA_APLICACION_GMAIL"

    msg = EmailMessage()
    msg["Subject"] = "🚨 Alerta Detectada"
    msg["From"] = remitente
    msg["To"] = destinatario

    msg.set_content(
        f"¡Precaución! Se ha detectado una alerta sospechosa.\n\n"
        f"Usuario: {alerta['user_id']}\n"
        f"Número de clics: {alerta['total_clicks']}"
    )

    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
        server.set_debuglevel(1)
        server.login(remitente, password)
        server.send_message(msg)
# Configuración del consumidor de Kafka
consumer = KafkaConsumer(
    "alertas",
    bootstrap_servers="localhost:29092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)
# Conjunto para almacenar los usuarios que ya han recibido notificaciones
notificaciones = set()

print("Escuchando alertas...")
# Bucle para procesar los mensajes de alertas del consumidor
for msg in consumer:

    alerta = msg.value

    if alerta["user_id"] not in notificaciones:
        #añade a la lista de notificaciones para no enviar correos repetidos
        notificaciones.add(alerta["user_id"])
        #genera la alerta en consola y envia el correo
        print("\n🚨 ALERTA DETECTADA")
        print(f"Usuario: {alerta['user_id']}")
        print(f"Clicks: {alerta['total_clicks']}")

        enviar_correo(alerta)
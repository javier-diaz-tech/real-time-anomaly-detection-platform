# Real-Time Anomaly Detection Platform

Plataforma de detección de anomalías en tiempo real utilizando Apache Kafka, Apache Flink y Python. La solución procesa eventos de telemetría en streaming, detecta comportamientos anómalos mediante ventanas deslizantes y genera alertas automáticas que son enviadas por correo electrónico.

---

## Arquitectura
<p align="center">
  <img src="docs/arquitectura.png" alt="Arquitectura de la solución" width="900"/>
</p>

La solución implementa una arquitectura orientada a eventos donde un productor Python genera telemetría que es procesada en tiempo real por Apache Flink. Las anomalías detectadas son publicadas en Kafka y posteriormente consumidas para generar notificaciones por correo electrónico.

## Objetivo

Implementar una arquitectura basada en eventos capaz de:

- Generar eventos de telemetría simulados.
- Procesar eventos en tiempo real.
- Detectar actividad sospechosa mediante ventanas deslizantes.
- Generar alertas automáticas.
- Notificar anomalías por correo electrónico.

---

## Tecnologías Utilizadas

- Python
- Apache Kafka
- Apache Flink
- Flink SQL
- Docker
- Docker Compose
- SMTP (correo electrónico)

---

## Casos de Uso Simulados

### Eventos normales

Simulación de navegación de usuarios legítimos.

```json
{
  "user_id": "user_15",
  "action": "view",
  "page": "/clientes"
}
```

### Usuario sospechoso

Genera una frecuencia elevada de clics.

```json
{
  "user_id": "user_sospechoso",
  "action": "click",
  "page": "/dashboard"
}
```

### Bot

Simulación de actividad automatizada.

```json
{
  "user_id": "bot_user",
  "action": "download",
  "response_time_ms": 1
}
```

---

## Detección de Anomalías

La detección se realiza utilizando una ventana deslizante de Apache Flink.

```sql
HOP(
    TABLE eventos_rt,
    DESCRIPTOR(proc_time),
    INTERVAL '10' SECOND,
    INTERVAL '1' MINUTE
)
```

Regla utilizada:

```sql
HAVING COUNT(*) > 20
```

Cuando un usuario supera los 20 eventos dentro de una ventana de un minuto se genera una alerta.

---

## Flujo de Procesamiento

### 1. Generación de eventos

El productor Python genera eventos de forma continua.

```powershell
python eventos.py
```

---

### 2. Publicación en Kafka

Los eventos son enviados al tópico:

```text
eventos
```

---

### 3. Procesamiento en Apache Flink

Flink consume los eventos y ejecuta una ventana deslizante para analizar el comportamiento de los usuarios.

---

### 4. Generación de alertas

Las anomalías detectadas son publicadas en el tópico:

```text
alertas
```

Ejemplo:

```json
{
  "user_id": "user_sospechoso",
  "total_clicks": 39
}
```

---

### 5. Consumo de alertas

El consumidor Python recibe las alertas.

```powershell
python consumidor.py
```

---

### 6. Envío de correo

Cuando se detecta una anomalía, el sistema envía una notificación por correo electrónico indicando:

- Usuario detectado.
- Número de eventos.
- Fecha y hora de la detección.

Ejemplo:

```text
Asunto:
Alerta de actividad sospechosa detectada

Mensaje:
El usuario user_sospechoso registró 39 eventos
durante la última ventana de análisis.
```

---

## Estructura del Proyecto

```text
.
├── docker-compose.yml
├── Dockerfile
├── inicializar.ps1
├── limpiar.ps1
│
├── eventos.py
├── consumidor.py
│
├── sql
│   ├── 01_eventos.sql
│   ├── 02_eventos_rt.sql
│   ├── 03_alertas.sql
│   └── 04_alertas_job.sql
│
├── notebooks
│   └── Guia_Instalacion_Ejecucion.ipynb
│
└── README.md
```

---

## Instalación

### Dependencias Python

```powershell
pip install kafka-python
```

---

## Ejecución

### Inicializar infraestructura

```powershell
.\inicializar.ps1
```

El script:

- Construye la imagen de Flink.
- Levanta Kafka y Flink.
- Crea los tópicos necesarios.
- Crea las tablas SQL.
- Despliega el Job de detección.

---

### Iniciar productor

```powershell
python eventos.py
```

---

### Iniciar consumidor

```powershell
python consumidor.py
```

---

### Verificar Flink

Abrir:

```text
http://localhost:8081
```

---

## Resultados

La solución permite:

✅ Procesamiento continuo de eventos.

✅ Ventanas deslizantes en tiempo real.

✅ Detección de anomalías.

✅ Arquitectura orientada a eventos.

✅ Generación de alertas automáticas.

✅ Notificación mediante correo electrónico.

---
## Evidencias
### Kafka Topics

<p align="center">
  <img src="docs/kafka-topics.png" alt="Arquitectura de la solución" width="900"/>
</p>

### Apache Flink

<p align="center">
  <img src="docs/flink-job.png" alt="Arquitectura de la solución" width="900"/>
</p>

### Eventos en kafka

<p align="center">
  <img src="docs/kafka-topic-eventos.png" alt="Arquitectura de la solución" width="900"/>
</p>

### Alertas en Kafka

<p align="center">
  <img src="docs/kafka-topic-alertas.png" alt="Arquitectura de la solución" width="900"/>
</p>

### Notificación en consola

<p align="center">
  <img src="docs/alerta-consola.png" alt="Arquitectura de la solución" width="900"/>
</p>

### Notificación recibida por correo

<p align="center">
  <img src="docs/alerta-email.png" alt="Arquitectura de la solución" width="900"/>
</p>

## Mejoras Futuras

- Dashboard en Grafana.
- Persistencia en PostgreSQL.
- Integración con Microsoft Teams.
- Integración con Slack.
- Detección de anomalías basada en Machine Learning.
- Métricas y observabilidad con Prometheus.

---

## Autor

**Javier Díaz**

Arquitecto y Desarrollador de Software especializado en .NET, soluciones distribuidas, arquitecturas basadas en eventos y procesamiento de datos en tiempo real.

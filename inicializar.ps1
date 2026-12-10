Write-Host ""
Write-Host "==========================================="
Write-Host " Plataforma Kafka + Flink "
Write-Host "==========================================="
Write-Host ""

Write-Host "Construyendo imagen Flink..."
docker build -t flink-kafka:latest .

Write-Host ""
Write-Host "Levantando contenedores..."
docker compose up -d

Write-Host ""
Write-Host "Esperando inicializacion..."
Start-Sleep -Seconds 20

Write-Host ""
Write-Host "Creando topic eventos..."

docker exec kafka /opt/kafka/bin/kafka-topics.sh `
--create `
--if-not-exists `
--topic eventos `
--bootstrap-server kafka:9092 `
--partitions 1 `
--replication-factor 1

Write-Host "Creando topic alertas..."

docker exec kafka /opt/kafka/bin/kafka-topics.sh `
--create `
--if-not-exists `
--topic alertas `
--bootstrap-server kafka:9092 `
--partitions 1 `
--replication-factor 1

Write-Host ""
Write-Host "Creando tablas Flink..."

$SqlScript = @()

$SqlScript += Get-Content .\sql\01_eventos.sql
$SqlScript += ""
$SqlScript += Get-Content .\sql\02_eventos_rt.sql
$SqlScript += ""
$SqlScript += Get-Content .\sql\03_alertas.sql
$SqlScript += ""
$SqlScript += Get-Content .\sql\04_alertas_job.sql

$SqlScript |
docker exec -i jobmanager /opt/flink/bin/sql-client.sh embedded

Write-Host ""
Write-Host "==========================================="
Write-Host " Sistema listo "
Write-Host "==========================================="
Write-Host ""
Write-Host "Ejecutar:"
Write-Host "python eventos.py"
Write-Host "python consumidor.py"
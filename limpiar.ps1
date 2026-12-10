Write-Host "Deteniendo contenedores..."

docker ps > $null 2>&1

if ($LASTEXITCODE -ne 0)
{
    Write-Host "Docker Desktop no está ejecutándose."
    exit
}

docker compose down -v
docker volume prune -f
docker network prune -f

Write-Host "Limpieza completada."
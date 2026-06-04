$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"

if (Test-Path $VenvPython) {
    $Python = $VenvPython
} else {
    $Python = "python"
}

Write-Host "Starting Kafka..."
docker compose up -d

Write-Host "Waiting for Kafka to become ready..."
$KafkaReady = $false
for ($Attempt = 1; $Attempt -le 30; $Attempt++) {
    docker exec kafka-workshop /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list *> $null
    if ($LASTEXITCODE -eq 0) {
        $KafkaReady = $true
        break
    }

    Start-Sleep -Seconds 2
}

if (-not $KafkaReady) {
    Write-Host "Kafka did not become ready in time. Check Docker with: docker compose logs kafka"
    exit 1
}

Write-Host "Creating workshop topics..."
& $Python src\setup_topics.py
if ($LASTEXITCODE -ne 0) {
    Write-Host "Could not create Kafka topics. Check if Kafka is reachable at localhost:9092"
    exit 1
}

Write-Host "Opening workshop windows..."

Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$ProjectRoot'; & '$Python' src\saga_payment_service.py"
)

Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$ProjectRoot'; & '$Python' src\saga_stock_service.py"
)

Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$ProjectRoot'; & '$Python' src\saga_compensation_service.py"
)

Start-Process powershell -ArgumentList @(
    "-Command",
    "cd '$ProjectRoot'; & '$Python' src\kafka_monitor_window.py --latest"
)

Start-Process powershell -ArgumentList @(
    "-Command",
    "cd '$ProjectRoot'; & '$Python' src\cart_window.py"
)

Write-Host "Done. Use the cart window to run the visual demo."

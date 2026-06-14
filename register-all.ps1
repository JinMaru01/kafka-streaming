# Registers every connector in ./connectors with Kafka Connect (source first).
# Run after `docker compose up -d` once the 'connect' service is healthy.

$ErrorActionPreference = "Stop"
$ConnectUrl = "http://localhost:8083"

# Source must be registered before the sinks that read its topics.
$Connectors = @(
    "postgres-source.json",
    "oracle-sink.json",
    "oracle-sink-accounts.json",
    "oracle-sink-transactions.json",
    "oracle-sink-fraud.json",
    "oracle-sink-py.json",
    "oracle-sink-model.json"
)

Write-Host "Waiting for Kafka Connect at $ConnectUrl ..."
for ($i = 0; $i -lt 60; $i++) {
    try { Invoke-RestMethod -Uri "$ConnectUrl/connectors" | Out-Null; break }
    catch { Start-Sleep -Seconds 5 }
}

foreach ($file in $Connectors) {
    $path = Join-Path "$PSScriptRoot\connectors" $file
    $cfg = (Get-Content $path -Raw | ConvertFrom-Json)
    Write-Host "Registering '$($cfg.name)' ..."
    Invoke-RestMethod -Uri "$ConnectUrl/connectors/$($cfg.name)/config" `
        -Method Put -ContentType "application/json" `
        -Body ($cfg.config | ConvertTo-Json -Depth 10) | Out-Null
}

Write-Host "`nAll connectors registered. Status:"
Invoke-RestMethod -Uri "$ConnectUrl/connectors?expand=status" |
    ConvertTo-Json -Depth 10

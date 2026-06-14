# Registers the source and sink connectors with Kafka Connect.
# Run after `docker compose up -d` once the 'connect' service is healthy.

$ErrorActionPreference = "Stop"
$ConnectUrl = "http://localhost:8083"

function Wait-Connect {
    Write-Host "Waiting for Kafka Connect at $ConnectUrl ..."
    for ($i = 0; $i -lt 60; $i++) {
        try {
            Invoke-RestMethod -Uri "$ConnectUrl/connectors" -Method Get | Out-Null
            Write-Host "Kafka Connect is up."
            return
        } catch {
            Start-Sleep -Seconds 5
        }
    }
    throw "Kafka Connect did not become available in time."
}

function Register-Connector($file) {
    $name = (Get-Content $file -Raw | ConvertFrom-Json).name
    Write-Host "Registering connector '$name' from $file ..."
    Invoke-RestMethod -Uri "$ConnectUrl/connectors/$name/config" `
        -Method Put `
        -ContentType "application/json" `
        -Body ((Get-Content $file -Raw | ConvertFrom-Json).config | ConvertTo-Json -Depth 10) | Out-Null
    Write-Host "  -> done."
}

Wait-Connect
Register-Connector "$PSScriptRoot\connectors\postgres-source.json"
Register-Connector "$PSScriptRoot\connectors\oracle-sink.json"

Write-Host "`nConnector status:"
Invoke-RestMethod -Uri "$ConnectUrl/connectors?expand=status" -Method Get |
    ConvertTo-Json -Depth 10

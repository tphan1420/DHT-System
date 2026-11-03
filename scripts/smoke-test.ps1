# Smoke test for Windows hosts. The Bash equivalent remains smoke-test.sh.
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')

$port = 8080
if (Test-Path '.env') {
    foreach ($line in Get-Content '.env') {
        if ($line -match '^\s*KADSHARE_HTTP_HOST_PORT\s*=\s*([^#\s]+)') {
            $port = [int]$matches[1]
            break
        }
    }
}

for ($attempt = 1; $attempt -le 30; $attempt++) {
    $client = [System.Net.Sockets.TcpClient]::new()
    try {
        $client.Connect('127.0.0.1', $port)
        Write-Output "OK: bootstrap node HTTP port is reachable on 127.0.0.1:$port"
        exit 0
    } catch {
        Start-Sleep -Seconds 1
    } finally {
        $client.Dispose()
    }
}

Write-Error "FAIL: nothing accepts connections on 127.0.0.1:$port after 30s"
docker compose ps
docker compose logs --tail=50 bootstrap
exit 1

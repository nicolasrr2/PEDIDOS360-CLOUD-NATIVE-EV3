$ErrorActionPreference = "Stop"
$topic = "ev3-admin-test-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
$group = "ev3-admin-test-group-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
$base = "http://127.0.0.1:8086"

function Invoke-Json([string]$Method, [string]$Uri, [object]$Body) {
    if ($null -eq $Body) {
        return Invoke-RestMethod -Method $Method -Uri $Uri -TimeoutSec 15
    }
    return Invoke-RestMethod -Method $Method -Uri $Uri -ContentType "application/json" `
        -Body (ConvertTo-Json $Body -Compress -Depth 5) -TimeoutSec 15
}

try {
    $cluster = Invoke-Json "GET" "$base/admin/cluster" $null
    Write-Output ("CLUSTER brokerCount=" + @($cluster.brokers).Count)

    $created = Invoke-Json "POST" "$base/admin/topics" @{
        name = $topic
        partitions = 1
        replicationFactor = 3
        config = @{
            "cleanup.policy" = "delete"
            "retention.ms" = "60000"
            "min.insync.replicas" = "2"
        }
    }
    Write-Output ("CREATE " + ($created | ConvertTo-Json -Compress))

    $before = docker exec pedidos360-kafka-1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic $topic
    Write-Output "BEFORE:"
    Write-Output $before

    $configured = Invoke-Json "PUT" "$base/admin/topics/$topic/config" @{
        retentionMs = 120000
        cleanupPolicy = "delete"
        minInSyncReplicas = 2
    }
    Write-Output ("CONFIG " + ($configured | ConvertTo-Json -Compress))

    $partitioned = Invoke-Json "PUT" "$base/admin/topics/$topic/partitions" @{
        partitions = 2
    }
    Write-Output ("PARTITIONS " + ($partitioned | ConvertTo-Json -Compress))

    $after = docker exec pedidos360-kafka-1 kafka-configs --bootstrap-server kafka1:29092 --describe --entity-type topics --entity-name $topic
    $described = docker exec pedidos360-kafka-1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic $topic
    Write-Output "CONFIG EFFECTIVE:"
    Write-Output $after
    Write-Output "AFTER:"
    Write-Output $described

    try {
        Invoke-Json "POST" "$base/admin/topics" @{ name = $topic; partitions = 1; replicationFactor = 3 } | Out-Null
        throw "Duplicate topic unexpectedly accepted"
    } catch {
        Write-Output ("DUPLICATE HTTP=" + $_.Exception.Response.StatusCode.value__)
    }

    try {
        Invoke-Json "DELETE" "$base/admin/topics/pedidos360.solicitudes.events" $null | Out-Null
        throw "Essential topic deletion unexpectedly accepted"
    } catch {
        Write-Output ("PROHIBITED_DELETE HTTP=" + $_.Exception.Response.StatusCode.value__)
    }

    docker exec pedidos360-kafka-1 bash -lc "echo 'ev3-admin-probe' | kafka-console-producer --bootstrap-server kafka1:29092 --topic $topic"
    $consumer = Start-Process -FilePath "docker" -ArgumentList @(
        "exec", "pedidos360-kafka-1", "kafka-console-consumer",
        "--bootstrap-server", "kafka1:29092",
        "--topic", $topic,
        "--group", $group,
        "--from-beginning",
        "--timeout-ms", "30000"
    ) -PassThru
    Start-Sleep -Seconds 5

    $groupInfo = Invoke-Json "GET" "$base/admin/groups/$group" $null
    $offsets = Invoke-Json "GET" "$base/admin/groups/$group/offsets" $null
    Write-Output ("GROUP " + ($groupInfo | ConvertTo-Json -Compress))
    Write-Output ("OFFSETS " + ($offsets | ConvertTo-Json -Compress))

    try {
        Invoke-Json "PUT" "$base/admin/groups/$group/offsets" @{ offsets = @{ $topic = @{ "0" = 0 } } } | Out-Null
        throw "Offset modification unexpectedly accepted while group active"
    } catch {
        Write-Output ("ACTIVE_OFFSET_REJECTED HTTP=" + $_.Exception.Response.StatusCode.value__)
    }
    Stop-Process -Id $consumer.Id -Force
    Start-Sleep -Seconds 70

    $modified = Invoke-Json "PUT" "$base/admin/groups/$group/offsets" @{ offsets = @{ $topic = @{ "0" = 0 } } }
    Write-Output ("INACTIVE_OFFSET_UPDATED " + ($modified | ConvertTo-Json -Compress))

    Invoke-Json "DELETE" "$base/admin/groups/$group" $null | Out-Null
    Invoke-Json "DELETE" "$base/admin/topics/$topic" $null | Out-Null
    Write-Output "CLEANUP_OK"
} catch {
    Write-Error $_
    try { Invoke-Json "DELETE" "$base/admin/topics/$topic" $null | Out-Null } catch {}
    throw
}

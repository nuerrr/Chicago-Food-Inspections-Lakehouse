param(
    [string] $OutputDirectory = (Join-Path (Split-Path -Parent $PSScriptRoot) 'data')
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$sourceUrl = 'https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD'
New-Item -ItemType Directory -Path $OutputDirectory -Force | Out-Null
$target = Join-Path $OutputDirectory 'export.csv'
$metadata = Join-Path $OutputDirectory 'export.snapshot.json'
if ((Test-Path -LiteralPath $target) -or (Test-Path -LiteralPath $metadata)) {
    throw 'This destination already contains a snapshot. Choose a new OutputDirectory.'
}

$partial = Join-Path $OutputDirectory ("export-" + [Guid]::NewGuid().ToString('N') + ".part")
try {
    Invoke-WebRequest -Uri $sourceUrl -OutFile $partial -UseBasicParsing
    $file = Get-Item -LiteralPath $partial
    $header = Get-Content -LiteralPath $partial -TotalCount 1
    if ($file.Length -eq 0 -or $header -notmatch '^(?:"Inspection ID"|Inspection ID|inspection_id),') {
        throw 'The response did not have the expected Chicago Food Inspections CSV header.'
    }
    $completed = [DateTimeOffset]::UtcNow
    $record = [ordered]@{
        source_url = $sourceUrl
        downloaded_at_utc = $completed.ToString('o')
        download_date = $completed.ToString('yyyy-MM-dd')
        file = 'export.csv'
        bytes = $file.Length
        sha256 = (Get-FileHash -LiteralPath $partial -Algorithm SHA256).Hash.ToLowerInvariant()
    }
    Move-Item -LiteralPath $partial -Destination $target
    $record | ConvertTo-Json | Set-Content -LiteralPath $metadata -Encoding UTF8
    Write-Output "CSV location: $target"
    Write-Output "Snapshot metadata: $metadata"
}
finally {
    if (Test-Path -LiteralPath $partial) {
        Remove-Item -LiteralPath $partial
    }
}

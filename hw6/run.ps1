param(
    [string]$Source = (Join-Path $PSScriptRoot "../hw5/vacancies.jsonl"),
    [string]$Lake = (Join-Path $PSScriptRoot "lake"),
    [switch]$VerifyArchive
)

$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if ($VerifyArchive -and !$PSBoundParameters.ContainsKey("Lake")) {
        $Lake = Join-Path $PSScriptRoot ".work/restore"
    }
    if ((Test-Path $Lake) -and (Get-ChildItem -Force -LiteralPath $Lake)) {
        throw "Use a fresh -Lake folder to preserve the existing Iceberg catalog"
    }
    New-Item -ItemType Directory -Force -Path $Lake, "logs", "results" | Out-Null
    $Lake = (Resolve-Path $Lake).Path
    $mounts = @("--rm", "--network", "none", "--hostname", "localhost",
                "-v", "${PSScriptRoot}:/lab", "-v", "${Lake}:/lake")
    if ($VerifyArchive) {
        Expand-Archive -LiteralPath silver-gold.zip -DestinationPath $Lake
        $data = Join-Path $Lake "lake"
        $mounts[-1] = "${data}:/lake"
        docker run @mounts hw6-lake:1 python main.py --verify | Tee-Object logs/restore.log
        if ($LASTEXITCODE) { throw "Archive check failed" }
    } else {
        if ($PSBoundParameters.ContainsKey("Source") -and !(Test-Path -LiteralPath $Source)) {
            throw "Input not found: $Source"
        }
        if (Test-Path $Source) {
            python prepare.py $Source | Tee-Object logs/input.log
            if ($LASTEXITCODE) { throw "CSV preparation failed" }
        } elseif (!(Test-Path "vacancies.csv")) {
            throw "Supply the HW3 hh directory or vacancies.jsonl using -Source"
        }
        $ref = (Resolve-Path ../hw3).Path
        docker run @mounts -v "${ref}:/hw3:ro" hw6-lake:1 python main.py | Tee-Object logs/run.log
        if ($LASTEXITCODE) { throw "Calculation failed" }
        docker run @mounts hw6-lake:1 python archive.py | Tee-Object logs/archive.log
        if ($LASTEXITCODE) { throw "Archive creation failed" }
    }
} finally {
    Pop-Location
}

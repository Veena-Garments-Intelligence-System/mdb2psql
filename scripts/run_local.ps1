# Run Locally
# Cross-platform script to run the sync worker in the current console using .env configuration.

. (Join-Path $PSScriptRoot "common.ps1")

$BASE_DIR = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$ENV_FILE = Get-EnvFilePath -BaseDir $BASE_DIR

if (-not (Test-Path -LiteralPath $ENV_FILE)) {
    Write-Warning "Environment file not found at $ENV_FILE; using existing environment variables and defaults."
}

$dotEnv = Read-DotEnv -EnvFilePath $ENV_FILE

$APP_MODULE = Get-ConfigValue -DotEnv $dotEnv -Name "APP_MODULE" -DefaultValue "src.mdb_sync.main"
$USE_UV = (Get-ConfigValue -DotEnv $dotEnv -Name "USE_UV" -DefaultValue "auto").ToLowerInvariant()
$uvConfig = Get-ConfigValue -DotEnv $dotEnv -Name "UV_PATH" -DefaultValue "uv"
$uvExec = Resolve-ExecutablePath -BaseDir $BASE_DIR -Executable $uvConfig
$PYTHON_PATH = Resolve-PythonPath -BaseDir $BASE_DIR -DotEnv $dotEnv
$hasExplicitPython = Test-HasConfiguredValue -DotEnv $dotEnv -Name "PYTHON_PATH"

$runWithUv = $false
switch ($USE_UV) {
    "true" {
        if (-not (Test-Path -LiteralPath $uvExec)) {
            Write-Error "uv executable not found at '$uvConfig'. Install uv, update UV_PATH, or set USE_UV=false in $ENV_FILE."
            exit 1
        }
        $runWithUv = $true
    }
    "false" {
        $runWithUv = $false
    }
    "auto" {
        if ($hasExplicitPython) {
            $runWithUv = $false
        } elseif (Test-Path -LiteralPath $uvExec) {
            $runWithUv = $true
        } else {
            $runWithUv = $false
        }
    }
    default {
        Write-Error "Invalid USE_UV value '$USE_UV' in $ENV_FILE. Expected 'auto', 'true', or 'false'."
        exit 1
    }
}

if (-not $runWithUv -and -not (Test-Path -LiteralPath $PYTHON_PATH)) {
    Write-Error "Python executable not found at $PYTHON_PATH. Create the virtual environment or update PYTHON_PATH / VENV_DIR in $ENV_FILE."
    exit 1
}

$nodeLabel = Get-ConfigValue -DotEnv $dotEnv -Name "NODE_LABEL" -DefaultValue ""
if (-not [string]::IsNullOrWhiteSpace($nodeLabel)) {
    Write-Host "Starting MDB Sync Worker ($nodeLabel)..." -ForegroundColor Cyan
} else {
    Write-Host "Starting MDB Sync Worker..." -ForegroundColor Cyan
}

$previousEnv = @{}
$exitCode = 0

Push-Location -LiteralPath $BASE_DIR
try {
    foreach ($key in $dotEnv.Keys) {
        $existing = [Environment]::GetEnvironmentVariable($key, "Process")
        $previousEnv[$key] = $existing
        if ([string]::IsNullOrWhiteSpace($existing)) {
            [Environment]::SetEnvironmentVariable($key, [string]$dotEnv[$key], "Process")
        }
    }

    if ($runWithUv) {
        & $uvExec run python -m $APP_MODULE
    } else {
        & $PYTHON_PATH -m $APP_MODULE
    }
    $exitCode = $LASTEXITCODE
} finally {
    foreach ($key in $previousEnv.Keys) {
        [Environment]::SetEnvironmentVariable($key, $previousEnv[$key], "Process")
    }
    Pop-Location
}

exit $exitCode

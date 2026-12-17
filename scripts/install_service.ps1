# Install MDB Sync as a Windows Service
# This script uses NSSM (Non-Sucking Service Manager) to install the worker.
# All environment-specific configuration is loaded from .env.
# RUN THIS SCRIPT AS ADMINISTRATOR.

# --- ADMIN CHECK ---
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin) {
    Write-Error "Administrator privileges are required to install a Windows Service. Please reopen PowerShell as Administrator ('Run as administrator') and rerun this script."
    exit 1
}

. (Join-Path $PSScriptRoot "common.ps1")

# --- LOAD CONFIGURATION FROM .ENV ---
$BASE_DIR = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$ENV_FILE = Get-EnvFilePath -BaseDir $BASE_DIR

if (-not (Test-Path -LiteralPath $ENV_FILE)) {
    Write-Error "Environment file not found at $ENV_FILE. Copy .env.example to .env and configure it first."
    exit 1
}

$dotEnv = Read-DotEnv -EnvFilePath $ENV_FILE

$nssmConfig = Get-ConfigValue -DotEnv $dotEnv -Name "NSSM_PATH" -DefaultValue "C:\tools\nssm.exe"
$NSSM = Resolve-ExecutablePath -BaseDir $BASE_DIR -Executable $nssmConfig
$SERVICE_NAME = Get-ConfigValue -DotEnv $dotEnv -Name "SERVICE_NAME" -DefaultValue "MDBSyncService"
$PYTHON_PATH = Resolve-PythonPath -BaseDir $BASE_DIR -DotEnv $dotEnv
$logFileConfig = Get-ConfigValue -DotEnv $dotEnv -Name "SERVICE_LOG_FILE" -DefaultValue "logs/service.log"
$LOG_FILE = Resolve-RepoPath -BaseDir $BASE_DIR -PathValue $logFileConfig
$APP_MODULE = Get-ConfigValue -DotEnv $dotEnv -Name "APP_MODULE" -DefaultValue "src.mdb_sync.main"
$SERVICE_START_TYPE = Get-ConfigValue -DotEnv $dotEnv -Name "SERVICE_START_TYPE" -DefaultValue "SERVICE_AUTO_START"
$SERVICE_RESET_SECONDS = Get-ConfigValue -DotEnv $dotEnv -Name "SERVICE_RESET_SECONDS" -DefaultValue "86400"
$SERVICE_RESTART_DELAY_MS = Get-ConfigValue -DotEnv $dotEnv -Name "SERVICE_RESTART_DELAY_MS" -DefaultValue "60000"

if (-not (Test-Path -LiteralPath $NSSM)) {
    Write-Error "NSSM not found at $NSSM. Install NSSM or update NSSM_PATH in $ENV_FILE."
    exit 1
}

if (-not (Test-Path -LiteralPath $PYTHON_PATH)) {
    Write-Error "Python executable not found at $PYTHON_PATH. Create the virtual environment or update PYTHON_PATH / VENV_DIR in $ENV_FILE."
    exit 1
}

# Ensure log directory exists
$logDir = Split-Path -Path $LOG_FILE -Parent
if (-not [string]::IsNullOrWhiteSpace($logDir) -and -not (Test-Path -LiteralPath $logDir)) {
    New-Item -ItemType Directory -Path $logDir -Force | Out-Null
}

Write-Host "Installing service $SERVICE_NAME..." -ForegroundColor Cyan

# Remove existing service if it exists
$existingService = Get-Service -Name $SERVICE_NAME -ErrorAction SilentlyContinue
if ($existingService) {
    Write-Host "Removing existing service $SERVICE_NAME..." -ForegroundColor Yellow
    & $NSSM stop $SERVICE_NAME 2>$null | Out-Null
    & $NSSM remove $SERVICE_NAME confirm 2>$null | Out-Null
}

# Install the service
& $NSSM install $SERVICE_NAME $PYTHON_PATH "-m $APP_MODULE"
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to install service $SERVICE_NAME."
    exit 1
}

$nssmSettings = @(
    @("AppDirectory", $BASE_DIR),
    @("AppStdout", $LOG_FILE),
    @("AppStderr", $LOG_FILE),
    @("AppStdoutCreationDisposition", "4"),
    @("AppStderrCreationDisposition", "4"),
    @("AppRotateFiles", "1"),
    @("AppRotateOnline", "1"),
    @("AppRotateBytes", "10485760"),
    @("Start", $SERVICE_START_TYPE)
)
foreach ($pair in $nssmSettings) {
    & $NSSM set $SERVICE_NAME $pair[0] $pair[1]
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Failed to configure service $SERVICE_NAME ($($pair[0]))."
        exit 1
    }
}

# Configure Service Recovery Settings via sc.exe (Requirement 11)
# Restarts service on failure and resets failure count after SERVICE_RESET_SECONDS
$failureActions = "restart/$SERVICE_RESTART_DELAY_MS/restart/$SERVICE_RESTART_DELAY_MS/restart/$SERVICE_RESTART_DELAY_MS"
& sc.exe failure $SERVICE_NAME reset= $SERVICE_RESET_SECONDS actions= $failureActions
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to configure failure recovery settings for $SERVICE_NAME."
    exit 1
}

# Start the service
& $NSSM start $SERVICE_NAME
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to start service $SERVICE_NAME. Please check $LOG_FILE for details."
    exit 1
}

Write-Host "Successfully installed and started $SERVICE_NAME." -ForegroundColor Green
Write-Host "Logs are being written to: $LOG_FILE"

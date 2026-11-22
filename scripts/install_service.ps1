# Install MDB Sync as a Windows Service
# This script uses NSSM (Non-Sucking Service Manager) to install the worker.
# RUN THIS SCRIPT AS ADMINISTRATOR.

# --- ADMIN CHECK ---
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin) {
    Write-Error "Administrator privileges are required to install a Windows Service. Please reopen PowerShell as Administrator ('Run as administrator') and rerun this script."
    exit 1
}

# --- CONFIGURATION ---
$NSSM = "C:\tools\nssm.exe" # Path to nssm.exe (UPDATE THIS IF NEEDED)
$SERVICE_NAME = "MDBSyncService"

# --- AUTOMATIC PATH DETECTION ---
$BASE_DIR = Resolve-Path "$PSScriptRoot\.."
$PYTHON_PATH = "$BASE_DIR\.venv\Scripts\python.exe"
$LOG_FILE = "$BASE_DIR\logs\service.log"

if (-not (Test-Path $NSSM)) {
    Write-Error "NSSM not found at $NSSM. Please install it and update the script."
    exit 1
}

if (-not (Test-Path $PYTHON_PATH)) {
    Write-Error "Virtual environment not found at $PYTHON_PATH. Please run 'python -m venv .venv' first."
    exit 1
}

# Ensure logs directory exists
if (-not (Test-Path "$BASE_DIR\logs")) {
    New-Item -ItemType Directory -Path "$BASE_DIR\logs" | Out-Null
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
& $NSSM install $SERVICE_NAME $PYTHON_PATH "-m src.mdb_sync.main"
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to install service $SERVICE_NAME."
    exit 1
}

& $NSSM set $SERVICE_NAME AppDirectory $BASE_DIR
& $NSSM set $SERVICE_NAME AppStdout $LOG_FILE
& $NSSM set $SERVICE_NAME AppStderr $LOG_FILE
& $NSSM set $SERVICE_NAME Start SERVICE_AUTO_START

# Configure Service Recovery Settings via sc.exe (Requirement 11)
# Restarts service after 60s (60000ms) on 1st, 2nd, and subsequent failures. Reset failure count after 1 day (86400s)
& sc.exe failure $SERVICE_NAME reset= 86400 actions= restart/60000/restart/60000/restart/60000

# Start the service
& $NSSM start $SERVICE_NAME
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to start service $SERVICE_NAME. Please check $LOG_FILE for details."
    exit 1
}

Write-Host "Successfully installed and started $SERVICE_NAME." -ForegroundColor Green
Write-Host "Logs are being written to: $LOG_FILE"

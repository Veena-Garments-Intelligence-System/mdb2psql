# Shared configuration and path helpers for PowerShell scripts.
# Compatible with Windows PowerShell 5.1 and PowerShell 7+ (Windows/Linux/macOS).

function Test-IsWindows {
    return ([System.IO.Path]::DirectorySeparatorChar -eq '\')
}

function Resolve-RepoPath {
    param(
        [Parameter(Mandatory = $true)]
        [string]$BaseDir,
        [Parameter(Mandatory = $true)]
        [string]$PathValue
    )

    $expanded = [Environment]::ExpandEnvironmentVariables($PathValue.Trim())
    if ($expanded.StartsWith("~")) {
        $homeDir = [Environment]::GetFolderPath("UserProfile")
        if ($expanded -eq "~") {
            $expanded = $homeDir
        } elseif ($expanded.StartsWith("~/") -or $expanded.StartsWith("~\")) {
            $expanded = Join-Path $homeDir $expanded.Substring(2)
        }
    }

    if ([System.IO.Path]::IsPathRooted($expanded)) {
        return [System.IO.Path]::GetFullPath($expanded)
    }

    return [System.IO.Path]::GetFullPath((Join-Path $BaseDir $expanded))
}

function Get-EnvFilePath {
    param(
        [Parameter(Mandatory = $true)]
        [string]$BaseDir
    )

    $override = [Environment]::GetEnvironmentVariable("ENV_FILE", "Process")
    if (-not [string]::IsNullOrWhiteSpace($override)) {
        return Resolve-RepoPath -BaseDir $BaseDir -PathValue $override
    }

    return (Join-Path $BaseDir ".env")
}

function Read-DotEnv {
    param(
        [Parameter(Mandatory = $true)]
        [string]$EnvFilePath
    )

    $values = [ordered]@{}
    if (-not (Test-Path -LiteralPath $EnvFilePath)) {
        return $values
    }

    foreach ($rawLine in (Get-Content -LiteralPath $EnvFilePath -Encoding UTF8)) {
        $line = $rawLine.Trim()
        if ([string]::IsNullOrWhiteSpace($line) -or $line.StartsWith("#")) {
            continue
        }

        if ($line -match '^export\s+(.+)$') {
            $line = $Matches[1].Trim()
        }

        $eqIndex = $line.IndexOf("=")
        if ($eqIndex -le 0) {
            continue
        }

        $key = $line.Substring(0, $eqIndex).Trim()
        $val = $line.Substring($eqIndex + 1).Trim()

        if (
            ($val.Length -ge 2) -and (
                ($val.StartsWith('"') -and $val.EndsWith('"')) -or
                ($val.StartsWith("'") -and $val.EndsWith("'"))
            )
        ) {
            $val = $val.Substring(1, $val.Length - 2)
        }

        if (-not [string]::IsNullOrWhiteSpace($key)) {
            $values[$key] = $val
        }
    }

    return $values
}

function Get-ConfigValue {
    param(
        [Parameter(Mandatory = $true)]
        [System.Collections.IDictionary]$DotEnv,
        [Parameter(Mandatory = $true)]
        [string]$Name,
        [string]$DefaultValue = ""
    )

    $processVal = [Environment]::GetEnvironmentVariable($Name, "Process")
    if (-not [string]::IsNullOrWhiteSpace($processVal)) {
        return $processVal.Trim()
    }

    if ($DotEnv.Contains($Name) -and -not [string]::IsNullOrWhiteSpace([string]$DotEnv[$Name])) {
        return ([string]$DotEnv[$Name]).Trim()
    }

    return $DefaultValue
}

function Test-HasConfiguredValue {
    param(
        [Parameter(Mandatory = $true)]
        [System.Collections.IDictionary]$DotEnv,
        [Parameter(Mandatory = $true)]
        [string]$Name
    )

    $processVal = [Environment]::GetEnvironmentVariable($Name, "Process")
    if (-not [string]::IsNullOrWhiteSpace($processVal)) {
        return $true
    }

    return ($DotEnv.Contains($Name) -and -not [string]::IsNullOrWhiteSpace([string]$DotEnv[$Name]))
}

function Resolve-ExecutablePath {
    param(
        [Parameter(Mandatory = $true)]
        [string]$BaseDir,
        [Parameter(Mandatory = $true)]
        [string]$Executable
    )

    $trimmed = $Executable.Trim()
    if ($trimmed -notmatch '[/\\]') {
        $cmd = Get-Command $trimmed -ErrorAction SilentlyContinue
        if ($cmd) {
            return $cmd.Source
        }
    }

    return Resolve-RepoPath -BaseDir $BaseDir -PathValue $trimmed
}

function Resolve-PythonPath {
    param(
        [Parameter(Mandatory = $true)]
        [string]$BaseDir,
        [Parameter(Mandatory = $true)]
        [System.Collections.IDictionary]$DotEnv
    )

    $configuredPython = Get-ConfigValue -DotEnv $DotEnv -Name "PYTHON_PATH" -DefaultValue ""
    if (-not [string]::IsNullOrWhiteSpace($configuredPython)) {
        return Resolve-ExecutablePath -BaseDir $BaseDir -Executable $configuredPython
    }

    $venvDir = Get-ConfigValue -DotEnv $DotEnv -Name "VENV_DIR" -DefaultValue ".venv"
    $resolvedVenv = Resolve-RepoPath -BaseDir $BaseDir -PathValue $venvDir
    if (Test-IsWindows) {
        return (Join-Path $resolvedVenv (Join-Path "Scripts" "python.exe"))
    }

    return (Join-Path $resolvedVenv (Join-Path "bin" "python"))
}

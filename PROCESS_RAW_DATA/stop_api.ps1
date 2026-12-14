param(
    [Parameter(Mandatory=$true)][int]$Port,
    [Parameter(Mandatory=$true)][string]$ScriptName
)

function Get-Chain([int]$ProcId) {
    $chain = @()
    for ($i = 0; $i -lt 5 -and $ProcId; $i++) {
        $p = Get-CimInstance Win32_Process -Filter "ProcessId=$ProcId" -ErrorAction SilentlyContinue
        if (-not $p) { break }
        $chain += $p
        $ProcId = $p.ParentProcessId
    }
    return $chain
}

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
           ).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
Write-Host " -> Running elevated: $isAdmin"

$conns = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
if (-not $conns) {
    Write-Host " -> Nothing is listening on port $Port."
} else {
    foreach ($ownerPid in ($conns | Select-Object -ExpandProperty OwningProcess -Unique)) {
        $chain = Get-Chain $ownerPid
        if (-not $chain -or $chain[0].Name -ne 'python.exe') {
            Write-Host " -> PID $ownerPid is not python.exe. Skipping."
            continue
        }

        # Highest ancestor in the chain whose command line mentions our script
        $root = $chain | Where-Object { $_.CommandLine -like "*$ScriptName*" } | Select-Object -Last 1

        if ($root) {
            Write-Host " -> $ScriptName found in chain; killing tree of PID $($root.ProcessId)"
            taskkill /PID $root.ProcessId /T /F | Out-Null
        }
        elseif (-not $chain[0].CommandLine) {
            # Command line unreadable (permissions). The port is dedicated to this API,
            # and the owner is python.exe, so treat it as ours.
            Write-Host " -> CommandLine unreadable for PID $ownerPid (try running elevated). Killing by port ownership."
            taskkill /PID $ownerPid /T /F | Out-Null
            $parent = $chain | Select-Object -Skip 1 -First 1
            if ($parent -and $parent.Name -eq 'python.exe') {
                taskkill /PID $parent.ProcessId /T /F | Out-Null
            }
        }
        else {
            Write-Host " -> PID $ownerPid is python.exe but runs something else:"
            Write-Host "    $($chain[0].CommandLine)"
            Write-Host "    Skipping for safety."
        }
    }
}

# Port may take a moment to be released
for ($i = 0; $i -lt 10; $i++) {
    if (-not (Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)) {
        Write-Host " -> Port $Port confirmed free."
        exit 0
    }
    Start-Sleep -Milliseconds 500
}
Write-Host "WARNING: Port $Port is STILL in use after cleanup."
exit 1
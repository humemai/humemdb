# Install uv 0.13.4 into Dir, the folder that holds uv.exe and uvx.exe (CI uses "$env:RUNNER_TEMP\uv").
# The Windows twin of scripts/install-uv.sh; the version is pinned in both files, change both.
# Each try downloads the installer to a file and runs that file, so a failed download of the
# installer, or of the uv archive that the installer fetches, is tried again. Five tries, with a
# wait of 5 seconds times the try number between them.
#
#   powershell -ExecutionPolicy ByPass -File scripts/install-uv.ps1 "$env:RUNNER_TEMP\uv"
param([Parameter(Mandatory = $true)][string]$Dir)

$ErrorActionPreference = "Stop"
$uvVersion = "0.13.4"
$url = "https://astral.sh/uv/$uvVersion/install.ps1"
$env:UV_INSTALL_DIR = $Dir
$env:UV_NO_MODIFY_PATH = "1"

for ($try = 1; $try -le 5; $try++) {
    $file = Join-Path ([System.IO.Path]::GetTempPath()) ("uv-install-" + [System.Guid]::NewGuid().ToString() + ".ps1")
    try {
        Invoke-WebRequest -Uri $url -OutFile $file -TimeoutSec 120 -UseBasicParsing
        powershell -ExecutionPolicy ByPass -File $file
        if ($LASTEXITCODE -eq 0) {
            exit 0
        }
        Write-Host "install-uv.ps1: try $try of 5, the installer exited with $LASTEXITCODE"
    } catch {
        Write-Host "install-uv.ps1: try $try of 5 failed: $($_.Exception.Message)"
    } finally {
        Remove-Item -Force -ErrorAction SilentlyContinue $file
    }
    if ($try -lt 5) {
        Start-Sleep -Seconds (5 * $try)
    }
}
Write-Host "install-uv.ps1: uv $uvVersion was not installed after 5 tries"
exit 1

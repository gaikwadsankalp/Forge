$ErrorActionPreference = "Stop"
if (Get-Command py -ErrorAction SilentlyContinue) {
    py -3 (Join-Path $PSScriptRoot "kill-test.py")
} else {
    python (Join-Path $PSScriptRoot "kill-test.py")
}
exit $LASTEXITCODE

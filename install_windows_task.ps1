# Registers a Windows Scheduled Task to run lightbridge_Energy_Meters unattended at startup.
# Run as Administrator in PowerShell.
param(
    [string]$TaskName = "LightbridgeEnergyMeters",
    [string]$AppDir = $PSScriptRoot
)

$Action = New-ScheduledTaskAction -Execute "cmd.exe" -Argument "/c `"$AppDir\run_service.bat`"" -WorkingDirectory $AppDir
$Trigger = New-ScheduledTaskTrigger -AtStartup
$Settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -RestartCount 999 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit (New-TimeSpan -Days 0)

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $Action `
    -Trigger $Trigger `
    -Settings $Settings `
    -User "SYSTEM" `
    -RunLevel Highest `
    -Force

Write-Host "Scheduled Task '$TaskName' registered for unattended startup."

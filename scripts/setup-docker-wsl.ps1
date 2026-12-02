<#
.SYNOPSIS
  Enables WSL2 + Virtual Machine Platform and installs Docker Desktop on Windows.
.DESCRIPTION
  Run this script from an Administrator PowerShell window:
    Right-click PowerShell -> "Run as Administrator" -> .\scripts\setup-docker-wsl.ps1
#>

$ErrorActionPreference = 'Stop'

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin) {
    Write-Error "Please run this script from an Administrator PowerShell window (Right-click PowerShell -> Run as Administrator)."
    exit 1
}

Write-Host "1/3 Enabling Windows Subsystem for Linux & Virtual Machine Platform..." -ForegroundColor Cyan
dism.exe /online /enable-feature /featurename:Microsoft-Windows-Subsystem-Linux /all /norestart
dism.exe /online /enable-feature /featurename:VirtualMachinePlatform /all /norestart
wsl --set-default-version 2

$installer = Join-Path $env:USERPROFILE "Downloads\Docker Desktop Installer.exe"
if (-not (Test-Path $installer)) {
    Write-Host "2/3 Downloading official Docker Desktop Installer..." -ForegroundColor Cyan
    $ProgressPreference = 'SilentlyContinue'
    Invoke-WebRequest -Uri "https://desktop.docker.com/win/main/amd64/Docker%20Desktop%20Installer.exe" -OutFile $installer
} else {
    Write-Host "2/3 Found existing installer at $installer" -ForegroundColor Green
}

Write-Host "3/3 Installing Docker Desktop (WSL 2 backend)..." -ForegroundColor Cyan
Start-Process -FilePath $installer -ArgumentList "install", "--quiet", "--accept-license", "--backend=wsl-2" -Wait

Write-Host "`nDone! Please RESTART your PC so Virtual Machine Platform & WSL 2 take effect, then launch Docker Desktop." -ForegroundColor Green
Write-Host "Note: If WSL 2 reports virtualization is disabled after reboot, enable Intel VT-x / AMD-V in BIOS/UEFI." -ForegroundColor Yellow

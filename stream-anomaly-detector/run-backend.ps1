# Start Spring Boot with your JDK (works even if JAVA_HOME is not set globally).
$ErrorActionPreference = "Stop"
$env:JAVA_HOME = "C:\Users\Shaunak Ghosh\Downloads\OpenJDK17U-jdk_x64_windows_hotspot_17.0.18_8\jdk-17.0.18+8"
$javaExe = Join-Path $env:JAVA_HOME "bin\java.exe"
if (-not (Test-Path -LiteralPath $javaExe)) {
    Write-Error ("JDK not found at JAVA_HOME=" + $env:JAVA_HOME + " - edit run-backend.ps1 with your jdk folder.")
}
$env:Path = $env:JAVA_HOME + "\bin;" + $env:Path
Set-Location -LiteralPath $PSScriptRoot
Write-Host ("Using JAVA_HOME: " + $env:JAVA_HOME)
& .\mvnw.cmd spring-boot:run

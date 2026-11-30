param([string]$Script = 'verify-tests-ran.sh')
$ErrorActionPreference = 'Stop'
try {
  if ($Script -notin @('verify-tests-ran.sh','validate-agent-files.sh')) { throw "unsupported Stop script '$Script'" }
  $psi = [Diagnostics.ProcessStartInfo]::new()
  $psi.FileName = 'C:\Program Files\Git\bin\bash.exe'
  $psi.WorkingDirectory = (Get-Location).Path
  $psi.UseShellExecute = $false
  $psi.RedirectStandardInput = $true
  $psi.RedirectStandardOutput = $true
  $psi.RedirectStandardError = $true
  $psi.Arguments = ".claude/hooks/$Script"
  $p = [Diagnostics.Process]::Start($psi)
  $p.StandardInput.Write([Console]::In.ReadToEnd())
  $p.StandardInput.Close()
  $stdout = $p.StandardOutput.ReadToEnd()
  $stderr = $p.StandardError.ReadToEnd()
  $p.WaitForExit()
  if ($p.ExitCode -eq 0) {
    if ($stdout) { [Console]::Error.Write($stdout) }
    if ($stderr) { [Console]::Error.Write($stderr) }
    [Console]::Out.Write('{}')
    exit 0
  }
  if ($stdout) { [Console]::Error.Write($stdout) }
  if ($stderr) { [Console]::Error.Write($stderr) }
  if ($p.ExitCode -eq 2) { exit 2 }
  throw "underlying hook exited with unexpected code $($p.ExitCode)"
}
catch {
  [Console]::Error.Write("stop-hook-windows.ps1: $($_.Exception.Message)")
  exit 2
}

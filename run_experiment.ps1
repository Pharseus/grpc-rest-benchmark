# PowerShell quick-start runner for local experiment with Run Isolation
param(
    [int]$Requests = 10,
    [int]$Cooldown = 30,
    [switch]$Resume,
    [string]$OutputDir = "",
    [string]$RunId = ""
)

$params = @("--requests", $Requests, "--cooldown", $Cooldown)
if ($Resume) {
    $params += "--resume"
}
if ($OutputDir) {
    $params += @("--output-dir", $OutputDir)
}
if ($RunId) {
    $params += @("--run-id", $RunId)
}

python run_experiment.py @params

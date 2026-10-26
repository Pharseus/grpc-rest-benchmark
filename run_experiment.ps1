# PowerShell quick-start runner for local experiment
param(
    [int]$Requests = 10,
    [int]$Cooldown = 30,
    [switch]$Resume
)

$params = @("--requests", $Requests, "--cooldown", $Cooldown)
if ($Resume) {
    $params += "--resume"
}

python run_experiment.py @params

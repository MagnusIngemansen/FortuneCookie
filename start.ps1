# Start projektet fra PowerShell. Docker Desktop skal køre først.
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
$toolsFolder = Join-Path (Split-Path $PSScriptRoot -Parent) 'tools'
$dockerFolder = Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin'
$env:Path = "$toolsFolder;$dockerFolder;$env:Path"

docker info --format 'Docker: {{.OSType}}'
if ($LASTEXITCODE -ne 0) { throw 'Start Docker Desktop og vent på Engine running.' }

$clusterStatus = minikube status --output=json 2>$null | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or $clusterStatus.APIServer -ne 'Running' -or $clusterStatus.Kubelet -ne 'Running') {
    minikube start --driver=docker --preload-source=gcs
    if ($LASTEXITCODE -ne 0) { throw 'Minikube kunne ikke starte.' }
}

minikube image build -t fortune-bully:v1 .
if ($LASTEXITCODE -ne 0) { throw 'Docker-imaget kunne ikke bygges.' }

kubectl --context=minikube apply -f k8s/namespace.yaml
if ($LASTEXITCODE -ne 0) { throw 'Namespace kunne ikke oprettes.' }
kubectl --context=minikube apply -n fortune-demo -f k8s/
if ($LASTEXITCODE -ne 0) { throw 'Appen kunne ikke oprettes.' }

kubectl --context=minikube rollout status -n fortune-demo deployment/fortune --timeout=120s
if ($LASTEXITCODE -ne 0) { throw 'Pods blev ikke klar. Se kubectl get pods -n fortune-demo.' }

Write-Host 'Aabn HTTP-adressen nedenfor i browseren. Lad denne terminal staa aaben.'
minikube service fortune-web -n fortune-demo --url

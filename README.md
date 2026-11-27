# Fortune Cookie Service

Three Kubernetes pods run the same Python server. The Bully algorithm elects a coordinator that serves the website. The other pods forward requests to it.

## Run the application

Requirements: Docker Desktop, Minikube, kubectl and PowerShell. Start Docker Desktop and run:

```powershell
.\start.ps1
```

Open the URL printed by Minikube. Keep the terminal open.

## Run the experiments

Open another terminal in the project directory and install the Python dependency:

```powershell
python -m pip install -r requirements.txt
```

Replace `URL` with the address printed by Minikube:

```powershell
python scripts/load_test.py --url URL --requests 500 --concurrency 20 --out results/new-load
python scripts/failure_test.py --url URL --seconds 20 --out results/new-failure
```

The failure test deletes the current coordinator pod in the `fortune-demo` namespace. Use the Minikube kubectl context.

For the local load test, start one server in a separate PowerShell terminal:

```powershell
$env:WEB_PORT = '18080'
$env:PEER_URLS = 'http://127.0.0.1:18080'
python app.py
```

Once the server has elected itself, run the load test from another terminal:

```powershell
python scripts/load_test.py --url http://127.0.0.1:18080 --out results/new-local-load
```

## Integration tests

```powershell
python -m unittest discover -s tests -v
```

These tests run separate Python processes locally, not in Kubernetes. Running them writes new logs and a summary to `results/local/`.

## Results

The included measurements were recorded on 17 November 2026 on Windows, using Python 3.14.6 locally, Python 3.12 in the container, aiohttp 3.14.1, Docker engine 29.9.3, Minikube 1.39.0 and Kubernetes 1.37.0.

- `results/kubernetes-load/`: load test (Section 4.1).
- `results/local-load/`: single-process comparison (Section 4.1).
- `results/kubernetes-failure/`: coordinator deletion (Section 4.2).
- `results/local/`: integration test logs, summary and website screenshot.

The recovery measurement starts when the delete command is issued and ends when the client receives its first successful cookie from a different coordinator. It does not measure election time separately. The failure test records HTTP responses, not manual browser clicks.

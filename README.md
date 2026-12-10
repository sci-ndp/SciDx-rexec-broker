# SciDx Remote Execution Broker

[![Docker Hub version](https://img.shields.io/docker/v/yutianqin/scidx-rexec-broker?sort=semver&label=docker%20hub)](https://hub.docker.com/r/yutianqin/scidx-rexec-broker)

This repository contains the implementation of remote execution broker in [SciDx software stack](https://scidx.sci.utah.edu/) with the support to [DataSpaces](https://dataspaces.sci.utah.edu/) Data Staging framework. It routes the client requests to the horizontally-scaled backend servers and allows both the user client and backend server to connect to a fixed ip address.

## Requirements
* Python __>=3.9__
* [PyZMQ](https://pypi.org/project/pyzmq/)

## Usage
```Bash
python3 run_broker.py [-h] [--client_port CLIENT_PORT] [--server_port SERVER_PORT] [--control_port CONTROL_PORT] [--control_host CONTROL_HOST]

optional arguments:
  -h, --help            show this help message and exit
  --client_port CLIENT_PORT
                        The port for listening the clients' requests. [0-65535]
  --server_port SERVER_PORT
                        The port for listening the servers' requests. [0-65535]
  --control_port CONTROL_PORT
                        The port for listening the termination signal. [0-65535]
  --control_host CONTROL_HOST
                        The interface the control port binds to. Defaults to 127.0.0.1.
```

The control port is unauthenticated: a `TERMINATE` message on it shuts the broker down.
It therefore binds to `127.0.0.1` by default and is not exposed by the k8s Service.
To use it in a cluster, run a client from inside the broker pod (`kubectl exec`).

## Docker Image

When a push to `master` carries a `VERSION` that isn't published yet, the workflow builds `linux/amd64` and `linux/arm64` images tagged with that version and `latest`, pushes them to both registries, and creates a `v<VERSION>` GitHub release. Published versions are never overwritten: a push that doesn't bump `VERSION` publishes no images, so bump it to ship a change.

```Bash
docker pull yutianqin/scidx-rexec-broker:latest          # Docker Hub
docker pull ghcr.io/sci-ndp/scidx-rexec-broker:latest    # GitHub Container Registry
```

## K8s Deployment
1. make sure the auth API URL in `k8s/kustomization.yaml` is set correctly.

2. One command:
   ```Bash
   kubectl apply -k k8s
   ```
2. Or:<br>
   Create a Deployment
   ```Bash
   kubectl apply -f k8s/rexec-broker-deployment.yaml -n [namespace]
   ```   
   Expose the broker IP to external client and internal server via Service
   ```Bash
   kubectl apply -f k8s/rexec-broker-service.yaml -n [namespace]
   ```   

## License
This project is licensed under the [Apache License 2.0](LICENSE).
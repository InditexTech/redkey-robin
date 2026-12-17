<!--
SPDX-FileCopyrightText: 2025 INDUSTRIA DE DISEÑO TEXTIL S.A. (INDITEX S.A.)

SPDX-License-Identifier: Apache-2.0
-->

# Redkey Robin

![Redkey Robin](docs/images/redkey-horizontal-color-2000.png)

Redis-side orchestration runtime for Redkey instances on Kubernetes.

Redkey Robin is the runtime component used by the [Redkey Operator](https://github.com/InditexTech/redkey-operator) to execute Redis-side orchestration, health supervision, and metrics collection. It is deployed by the operator as a `Deployment` and works as the in-cluster companion for each managed Redkey instance, whether it runs in cluster or standalone mode.

[![GitHub License](https://img.shields.io/github/license/InditexTech/redkey-robin)](LICENSE)
[![GitHub Release](https://img.shields.io/github/v/release/InditexTech/redkey-robin)](https://github.com/InditexTech/redkey-robin/releases)
[![Go Version](https://img.shields.io/github/go-mod/go-version/InditexTech/redkey-robin)](go.mod)

[![Kubernetes](https://img.shields.io/badge/Kubernetes-326CE5?style=flat&logo=kubernetes&logoColor=white)](https://kubernetes.io/)
[![Operator SDK](https://img.shields.io/badge/Operator%20SDK-326CE5?style=flat&logo=kubernetes&logoColor=white)](https://sdk.operatorframework.io/)
[![Go](https://img.shields.io/badge/Go-00ADD8?style=flat&logo=go&logoColor=white)](https://golang.org/)
[![REUSE Compliance](https://img.shields.io/badge/REUSE-compliant-green)](https://reuse.software/)

[![GitHub Issues](https://img.shields.io/github/issues/InditexTech/redkey-robin)](https://github.com/InditexTech/redkey-robin/issues)
[![GitHub Pull Requests](https://img.shields.io/github/issues-pr/InditexTech/redkey-robin)](https://github.com/InditexTech/redkey-robin/pulls)
[![GitHub Stars](https://img.shields.io/github/stars/InditexTech/redkey-robin?style=social)](https://github.com/InditexTech/redkey-robin/stargazers)
[![GitHub Forks](https://img.shields.io/github/forks/InditexTech/redkey-robin?style=social)](https://github.com/InditexTech/redkey-robin/network/members)

[📖 Redkey Documentation](https://github.com/InditexTech/redkey-operator/tree/main/docs) • [🛠 Developer Guide](https://github.com/InditexTech/redkey-operator/blob/main/docs/developer-guide/development-guide.md) • [🤝 Contributing](./CONTRIBUTING.md) • [📝 License](./LICENSE)

---

## Key Features

- Reconciles bootstrap and configuration from Kubernetes and Redis state, covering cluster formation and topology validation in cluster mode and single-node setup in standalone mode
- Performs automated health checks and remediation, including cluster-mode concerns such as membership drift, uncovered slots, replica spread issues, cluster check findings, and slot imbalance
- Exposes Prometheus metrics for Redkey and Redis/Valkey state, together with runtime metrics used by Redkey Operator and observability tooling
- Reports its build version through the `redkey_robin_build_info` metric, the `--version` flag and the Kubernetes client `User-Agent` (`redkey-robin/<version>`)
- Contains a panic in its reconcile loop or in a background goroutine instead of crashing: it is logged at error level with its stack, counted in `redkey_robin_panics_total{component}`, the cycle fails and the loop goes on, so the metrics endpoint stays up when it is needed to diagnose it
- Says when the configuration it is applying has made no progress (an upgrade whose new pods cannot pull their image, for instance): the `Progressing` condition of the `RedkeyConfig` is `False` with the reason `NoProgress` and a message naming the pods that are not Ready and why, and the gauges `redkey_robin_config_progressing` and `redkey_robin_config_no_progress_seconds` follow it. It never abandons an operation by itself (`--no-progress-threshold`, one hour by default, is the threshold of the Redkeys that do not set `spec.robin.config.reconciler.noProgressThresholdSeconds`; `0` turns the report off)
- Recovers a cluster whose upgrade cannot start (a bad image) when its owner forces the corrective change: a `RedkeyConfig` marked `redkey.inditex.dev/config-forced` replaces the `InProgress` one only when it is a Rolling N+1 upgrade that has not moved any data, and Robin undoes what the upgrade left (ConfigMap, pod template, Service, PodDisruptionBudget, extra pods) before applying it
- Hot-reloads operational settings from `RedkeyConfig` without restarting the Robin Pod, including reconciliation cadence, metrics collection, auth secret reference, and profiling state
- Provides a metrics HTTP endpoint plus optional `pprof` endpoints for diagnostics and performance analysis
- Works as the Redis-side runtime companion for Redkey Operator during normal operation, maintenance, and recovery flows

## Getting Started

Redkey Robin is intended to be deployed and configured through [Redkey Operator](https://github.com/InditexTech/redkey-operator), not as a standalone component.

For development, build, deployment, and debugging workflows, follow the [Redkey Operator developer guide](https://github.com/InditexTech/redkey-operator/blob/main/docs/developer-guide/development-guide.md) in the operator repository.

## Documentation

The canonical documentation for both Redkey Operator and Redkey Robin lives in the `redkey-operator` repository:

- [Documentation index](https://github.com/InditexTech/redkey-operator/blob/main/docs/README.md)
- [Redkey Robin guide](https://github.com/InditexTech/redkey-operator/blob/main/docs/operator-guide/robin.md)
- [Cluster health checks and remediation](https://github.com/InditexTech/redkey-operator/blob/main/docs/cluster-health-checks.md)
- [Dynamic configuration and hot reload](https://github.com/InditexTech/redkey-operator/blob/main/docs/operator-guide/dynamic-configuration.md)
- [Metrics reference](https://github.com/InditexTech/redkey-operator/blob/main/docs/metrics.md)
- [Observability guide](https://github.com/InditexTech/redkey-operator/blob/main/docs/observability.md)

## Contributing

We welcome contributions. Please read [CONTRIBUTING.md](./CONTRIBUTING.md) and follow the [Code of Conduct](./CODE_OF_CONDUCT.md).

## License

This project is licensed under the [Apache-2.0 License](./LICENSE).

© 2025 INDUSTRIA DE DISEÑO TEXTIL S.A. (INDITEX S.A.)

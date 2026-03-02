# 🛡️ Kubernetes Guard

Production-grade Kubernetes monitoring agent with HA leader election
and namespace-scoped RBAC.

---

## Architecture

```
         Node A                      Node B
  ┌─────────────────────┐    ┌─────────────────────┐
  │  k8s-guard-abc      │    │  k8s-guard-xyz      │
  │  [LEADER ✅]        │    │  [STANDBY 💤]       │
  │  running checks     │    │  watching lease     │
  └─────────────────────┘    └─────────────────────┘
           │  node dies
           ▼
     k8s-guard-xyz wins election → LEADER in ~15s
```

- 2 replicas on **different nodes** (podAntiAffinity)
- Only **1 pod runs checks** at a time (Kubernetes Lease leader election)
- Standby takes over in **~15 seconds** if leader's node dies
- Watches: `app-ns`, `db-ns`
- Node-level checks are cluster-wide (nodes have no namespace)

---

## File Structure

```
k8s-guard/
├── guard.py          # Main agent
├── Dockerfile        # Container image
├── requirements.txt  # Python deps (kubernetes>=28.1.0, requests)
├── rbac-v2.yaml      # All RBAC — namespace, SA, roles, bindings
├── deploy-v2.yaml    # Deployment + all env vars (source of truth)
└── secret.yaml       # Slack webhook secret template
```

---

## What Gets Monitored

### Core Checks

| Check | Scope | What it detects | Auto-Action |
|---|---|---|---|
| Nodes | Cluster-wide | NotReady, DiskPressure, MemoryPressure, PIDPressure | Alert only |
| Node Metrics | Cluster-wide | CPU > threshold, Memory > threshold | Alert only |
| Pods | `WATCH_NAMESPACES` | CrashLoopBackOff, ImagePullBackOff, OOMKilled, high restarts | Alert + logs |
| Terminating Pods | `WATCH_NAMESPACES` | Stuck >2min, non-StatefulSet pods | **Force-delete** |
| Deployments | `WATCH_NAMESPACES` | available < desired | Alert only |
| StatefulSets | `WATCH_NAMESPACES` | ready < desired | Alert only |
| PVCs | `WATCH_NAMESPACES` | Pending >2min, or Lost | Alert only |
| Jobs | `WATCH_NAMESPACES` | Failed condition or failed pod count > 0 | Alert + logs |
| CronJobs | `WATCH_NAMESPACES` | Suspended, or spawned a failed job | Alert + logs |

### HPA Checks

| What it detects | Alert |
|---|---|
| AbleToScale or ScalingActive condition = False | Scaling failure with reason + message |
| Current replicas at max replicas ceiling | Suggest increasing maxReplicas |
| CPU above threshold but replicas not increasing | HPA stuck alert |

### Event Monitoring

Watches Warning events in `WATCH_NAMESPACES` for these reasons:

`FailedMount` · `FailedScheduling` · `FailedCreate` · `BackOff` · `NodeNotReady` · `OOMKilling` · `Evicted` · `FailedAttachVolume`

Only fires on events newer than `EVENT_LOOKBACK_SEC` (default 5 min) to avoid
alerting on stale events every cycle.

### API Server Health

| What it checks | How |
|---|---|
| API server up + latency | GET /healthz, measures response time |
| etcd health | GET /healthz/etcd |
| Controller-manager + scheduler | ComponentStatus API |

### Security Checks

Runs against all Running pods in `WATCH_NAMESPACES`. Completed/Failed pods skipped.

| What it detects |
|---|
| Containers running as root (UID 0 or runAsNonRoot: false) |
| Privileged containers (privileged: true) |
| Containers missing CPU or memory limits |
| Images from unapproved registries (when `APPROVED_REGISTRIES` is set) |
| Volumes using hostPath mounts |

### Safety Guards

| Situation | Behaviour |
|---|---|
| StatefulSet pod stuck Terminating | Alert only — never auto-deleted. Includes exact `kubectl` command to run manually |
| Pod has label `guard-skip: "true"` | Skipped from all force-delete logic |
| Namespace in `TERMINATING_SKIP_NAMESPACES` | Never force-deleted even if also in `WATCH_NAMESPACES` |

---

## Deployment Steps

### 1. Prerequisites
```bash
kubectl cluster-info
kubectl get nodes    # need 2+ nodes for podAntiAffinity
kubectl get namespace app-ns db-ns
```

### 2. Apply RBAC
```bash
kubectl apply -f rbac-v2.yaml
```

Verify:
```bash
kubectl get namespace monitoring
kubectl get role guard-role -n app-ns
kubectl get role guard-role -n db-ns
kubectl get role guard-leader-election-role -n monitoring
```

### 3. Create Slack secret
```bash
kubectl create secret generic k8s-guard-secret \
  --namespace=monitoring \
  --from-literal=slack-webhook='https://hooks.slack.com/services/XXX/YYY/ZZZ'
```

### 4. Create ECR pull secret
```bash
aws ecr get-login-password --region ap-south-1 | \
kubectl create secret docker-registry ecr-secret \
  --namespace=monitoring \
  --docker-server=<yourdockerregistry> \
  --docker-username=AWS \
  --docker-password=$(aws ecr get-login-password --region ap-south-1)
```

### 5. Build & push
```bash
docker build -t <yourdockerregistry>/guard:v1.0 .
docker push <yourdockerregistry>/guard:v1.0
```

### 6. Deploy
```bash
kubectl apply -f deploy-v2.yaml
```

### 7. Verify
```bash
# Pods on different nodes
kubectl get pods -n monitoring -o wide

# Who is leader right now
kubectl get lease k8s-guard-leader -n monitoring \
  -o jsonpath='{.spec.holderIdentity}'; echo

# Live logs
kubectl logs -n monitoring -l app=k8s-guard -f
```

---

## Adding a New Namespace to Monitor

Example: adding `staging-ns`

**Step 1 — Add Role + RoleBinding in `rbac-v2.yaml`**

Copy any existing namespace block and change the name:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: guard-role
  namespace: staging-ns
rules:
  - apiGroups: [""]
    resources: ["pods", "pods/log"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["delete"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims", "events"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["apps"]
    resources: ["deployments", "statefulsets"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["batch"]
    resources: ["jobs", "cronjobs"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["autoscaling"]
    resources: ["horizontalpodautoscalers"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: guard-role-binding
  namespace: staging-ns
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: guard-role
subjects:
  - kind: ServiceAccount
    name: guard-sa
    namespace: monitoring
```

**Step 2 — Update `WATCH_NAMESPACES` in `deploy-v2.yaml`:**
```yaml
- name: WATCH_NAMESPACES
  value: "app-ns,db-ns,staging-ns"
```

**Step 3 — Apply both:**
```bash
kubectl apply -f rbac-v2.yaml
kubectl apply -f deploy-v2.yaml
```

---

## Protecting a Pod from Force-Delete

Add this label to any pod or deployment you never want auto-deleted:
```yaml
metadata:
  labels:
    guard-skip: "true"
```

StatefulSet pods are **always** protected regardless of labels. Guard will alert
and include the exact command to run manually:
```
kubectl delete pod <name> -n <namespace> --grace-period=0 --force
```

---

## Runtime Feature Flags

Every check can be turned on or off live via env vars — **no rebuild needed**.
Env var changes trigger a rolling restart automatically.

### ⚠️ Settings Reset on Redeploy

`kubectl set env` is **temporary**. On the next `kubectl apply -f deploy-v2.yaml`
all settings revert to whatever is written in the file.

**Golden Rule:**
```
Test a change    →  kubectl set env deployment/k8s-guard -n monitoring VAR=value
Happy with it    →  update deploy-v2.yaml to match
Next deploy      →  kubectl apply -f deploy-v2.yaml  ← always the correct state
```

Commit `deploy-v2.yaml` to Git so config is version-controlled and never lost.

### View currently active settings
```bash
kubectl set env deployment/k8s-guard -n monitoring --list
```

---

### Disable / Enable Entire Checks

```bash
# Core checks
kubectl set env deployment/k8s-guard -n monitoring CHECK_NODES_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_PODS_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_TERMINATING_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_DEPLOYMENTS_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_STATEFULSETS_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_PVCS_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_JOBS_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_CRONJOBS_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring CHECK_METRICS_ENABLED=false

# New checks
kubectl set env deployment/k8s-guard -n monitoring HPA_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring EVENTS_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring APISERVER_ENABLED=false
kubectl set env deployment/k8s-guard -n monitoring SECURITY_ENABLED=false
```

Re-enable any by setting back to `true`.

---

### HPA Sub-Controls

```bash
kubectl set env deployment/k8s-guard -n monitoring HPA_CHECK_SCALE_FAILURE=false
kubectl set env deployment/k8s-guard -n monitoring HPA_CHECK_MAX_REPLICAS=false
kubectl set env deployment/k8s-guard -n monitoring HPA_CHECK_STUCK=false
```

---

### API Server Sub-Controls

```bash
kubectl set env deployment/k8s-guard -n monitoring APISERVER_CHECK_LATENCY=false
kubectl set env deployment/k8s-guard -n monitoring APISERVER_CHECK_ETCD=false
kubectl set env deployment/k8s-guard -n monitoring APISERVER_CHECK_COMPONENTS=false
```

---

### Security Sub-Controls

```bash
kubectl set env deployment/k8s-guard -n monitoring SECURITY_CHECK_ROOT=false
kubectl set env deployment/k8s-guard -n monitoring SECURITY_CHECK_PRIVILEGED=false
kubectl set env deployment/k8s-guard -n monitoring SECURITY_CHECK_LIMITS=false
kubectl set env deployment/k8s-guard -n monitoring SECURITY_CHECK_REGISTRY=false
kubectl set env deployment/k8s-guard -n monitoring SECURITY_CHECK_HOSTPATH=false
```

---

### Tune Thresholds Live

```bash
kubectl set env deployment/k8s-guard -n monitoring CPU_THRESHOLD=90
kubectl set env deployment/k8s-guard -n monitoring MEM_THRESHOLD_MI=5000
kubectl set env deployment/k8s-guard -n monitoring POD_RESTART_THRESHOLD=5
kubectl set env deployment/k8s-guard -n monitoring ALERT_TTL_SEC=7200
kubectl set env deployment/k8s-guard -n monitoring TERMINATING_GRACE_SEC=180
kubectl set env deployment/k8s-guard -n monitoring HPA_CPU_STUCK_THRESHOLD=75
kubectl set env deployment/k8s-guard -n monitoring APISERVER_LATENCY_WARN_MS=3000
kubectl set env deployment/k8s-guard -n monitoring EVENT_LOOKBACK_SEC=600
```

---

## Full Environment Variable Reference

### Core

| Variable | Default | Description |
|---|---|---|
| `SLACK_WEBHOOK` | — | Slack incoming webhook URL (from secret) |
| `CLUSTER_NAME` | `unknown-cluster` | Shown at top of every Slack alert |
| `WATCH_NAMESPACES` | `app-ns,db-ns` | Namespaces to monitor |
| `TERMINATING_SKIP_NAMESPACES` | `kube-system,kube-public,monitoring` | Never force-delete pods from these |
| `GUARD_NAMESPACE` | `monitoring` | Namespace guard itself runs in |
| `LOG_LEVEL` | `INFO` | `DEBUG` for verbose output |
| `LOOP_INTERVAL_SEC` | `60` | Seconds between full check cycles |
| `ALERT_TTL_SEC` | `3600` | Seconds before re-alerting the same issue |

### Thresholds

| Variable | Default | Description |
|---|---|---|
| `CPU_THRESHOLD` | `85` | Node CPU % alert threshold |
| `MEM_THRESHOLD_MI` | `3000` | Node memory MiB alert threshold |
| `POD_RESTART_THRESHOLD` | `3` | Restart count before pod alert |
| `TERMINATING_GRACE_SEC` | `120` | Seconds stuck Terminating before force-delete |
| `PVC_PENDING_THRESHOLD_SEC` | `120` | Seconds Pending before PVC alert |

### Leader Election

| Variable | Default | Description |
|---|---|---|
| `LEASE_NAME` | `k8s-guard-leader` | Kubernetes Lease object name |
| `LEASE_DURATION` | `15` | Lease TTL in seconds |
| `LEASE_RENEW_DEADLINE` | `10` | Leader must renew within this window |
| `LEASE_RETRY_PERIOD` | `2` | How often standby checks for leadership |

### Check Toggles

| Variable | Default | Description |
|---|---|---|
| `CHECK_NODES_ENABLED` | `true` | Node health and pressure checks |
| `CHECK_PODS_ENABLED` | `true` | CrashLoop, OOMKilled, restart alerts |
| `CHECK_TERMINATING_ENABLED` | `true` | Force-delete stuck terminating pods |
| `CHECK_DEPLOYMENTS_ENABLED` | `true` | Degraded deployment alerts |
| `CHECK_STATEFULSETS_ENABLED` | `true` | Degraded StatefulSet alerts |
| `CHECK_PVCS_ENABLED` | `true` | Stuck / Lost PVC alerts |
| `CHECK_JOBS_ENABLED` | `true` | Failed job alerts |
| `CHECK_CRONJOBS_ENABLED` | `true` | Suspended / failed CronJob alerts |
| `CHECK_METRICS_ENABLED` | `true` | Node CPU / memory metric alerts |
| `HPA_ENABLED` | `true` | All HPA checks |
| `HPA_CHECK_SCALE_FAILURE` | `true` | AbleToScale / ScalingActive = False |
| `HPA_CHECK_MAX_REPLICAS` | `true` | HPA at max replicas ceiling |
| `HPA_CHECK_STUCK` | `true` | High CPU but replicas not increasing |
| `HPA_CPU_STUCK_THRESHOLD` | `80` | CPU % above which HPA should be scaling |
| `EVENTS_ENABLED` | `true` | Kubernetes Warning event monitoring |
| `EVENT_WATCH_REASONS` | `FailedMount,FailedScheduling,...` | Comma-separated event reasons to watch |
| `EVENT_LOOKBACK_SEC` | `300` | Only alert on events newer than this |
| `APISERVER_ENABLED` | `true` | All API server health checks |
| `APISERVER_CHECK_LATENCY` | `true` | /healthz latency check |
| `APISERVER_CHECK_ETCD` | `true` | /healthz/etcd health check |
| `APISERVER_CHECK_COMPONENTS` | `true` | Controller-manager, scheduler health |
| `APISERVER_LATENCY_WARN_MS` | `2000` | Latency threshold in milliseconds |
| `SECURITY_ENABLED` | `true` | All security checks |
| `SECURITY_CHECK_ROOT` | `true` | Containers running as root |
| `SECURITY_CHECK_PRIVILEGED` | `true` | Privileged containers |
| `SECURITY_CHECK_LIMITS` | `true` | Containers missing CPU or memory limits |
| `SECURITY_CHECK_REGISTRY` | `true` | Images from unapproved registries |
| `SECURITY_CHECK_HOSTPATH` | `true` | Volumes using hostPath mounts |
| `APPROVED_REGISTRIES` | `` | Comma-separated approved registry prefixes. Empty = skip check |

---

## Day-to-Day Operations

### Check who is leader
```bash
kubectl get lease k8s-guard-leader -n monitoring \
  -o jsonpath='{.spec.holderIdentity}'; echo
```

### Scale down for maintenance
```bash
kubectl scale deployment k8s-guard -n monitoring --replicas=0
```

### Scale back up
```bash
kubectl scale deployment k8s-guard -n monitoring --replicas=2
```

### Enable debug logging temporarily
```bash
kubectl set env deployment/k8s-guard -n monitoring LOG_LEVEL=DEBUG
# set back when done
kubectl set env deployment/k8s-guard -n monitoring LOG_LEVEL=INFO
```

### Update the image
```bash
docker build -t <yourdockerregistry>/guard:v2.1 .
docker push <yourdockerregistry>/guard:v2.1

# Update image tag in deploy-v2.yaml then apply
kubectl apply -f deploy-v2.yaml
kubectl rollout status deployment/k8s-guard -n monitoring
```

### Verify permissions
```bash
# Must return yes
kubectl auth can-i list nodes \
  --as=system:serviceaccount:monitoring:guard-sa
kubectl auth can-i list pods -n app-ns \
  --as=system:serviceaccount:monitoring:guard-sa
kubectl auth can-i list horizontalpodautoscalers -n app-ns \
  --as=system:serviceaccount:monitoring:guard-sa
kubectl auth can-i list events -n app-ns \
  --as=system:serviceaccount:monitoring:guard-sa

# Must return no (correctly blocked)
kubectl auth can-i list pods -n kube-system \
  --as=system:serviceaccount:monitoring:guard-sa
kubectl auth can-i delete nodes \
  --as=system:serviceaccount:monitoring:guard-sa
```

---

## Troubleshooting

### Pod stuck in CrashLoopBackOff
```bash
kubectl logs -n monitoring <pod-name> --previous
```

Common causes:
- `k8s-guard-secret` missing → `kubectl get secret k8s-guard-secret -n monitoring`
- `ecr-secret` missing → `kubectl get secret ecr-secret -n monitoring`
- Permission denied on startup → Dockerfile must have `chown -R guarduser:guarduser /app` before `USER guarduser`

### Second pod stuck Pending
podAntiAffinity requires 2 different nodes. On a single-node cluster change
`requiredDuringSchedulingIgnoredDuringExecution` to
`preferredDuringSchedulingIgnoredDuringExecution` in `deploy-v2.yaml`.

### No Slack alerts arriving
```bash
# Check webhook is set inside pod
kubectl exec -n monitoring <pod-name> -- \
  python3 -c "import os; print(os.getenv('SLACK_WEBHOOK', 'NOT SET'))"

# Look for dry-run in logs (fires when webhook is unset)
kubectl logs -n monitoring <pod-name> | grep "dry-run"
```

### Metrics warnings in logs
```
Metrics API unavailable (is metrics-server installed?)
```
Install metrics-server or disable the check:
```bash
kubectl set env deployment/k8s-guard -n monitoring CHECK_METRICS_ENABLED=false
```

### Too many security alerts on first deploy
Disable noisy checks while remediating, then re-enable:
```bash
kubectl set env deployment/k8s-guard -n monitoring SECURITY_CHECK_LIMITS=false
kubectl set env deployment/k8s-guard -n monitoring SECURITY_CHECK_REGISTRY=false
```

### HPA errors on clusters without HPAs
```bash
kubectl set env deployment/k8s-guard -n monitoring HPA_ENABLED=false
```

### API server component check warnings
```
ComponentStatus check skipped
```
Normal on Kubernetes 1.19+. ComponentStatus API is deprecated. Disable it:
```bash
kubectl set env deployment/k8s-guard -n monitoring APISERVER_CHECK_COMPONENTS=false
```

### Alert storms for a known ongoing issue
```bash
# Silence for 24 hours
kubectl set env deployment/k8s-guard -n monitoring ALERT_TTL_SEC=86400
```
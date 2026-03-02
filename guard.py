import os
import time
import logging
import datetime
import socket
import threading
import requests
from kubernetes import client, config
from kubernetes.client.rest import ApiException

# ─────────────────────────────────────────────
# LOGGING SETUP
# ─────────────────────────────────────────────
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(funcName)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("k8s-guard")


# ─────────────────────────────────────────────
# KUBERNETES CLIENT INIT
# ─────────────────────────────────────────────
def init_k8s():
    try:
        config.load_incluster_config()
        logger.info("Loaded in-cluster Kubernetes config.")
    except config.ConfigException:
        logger.warning("In-cluster config not found. Falling back to kubeconfig.")
        config.load_kube_config()

    return (
        client.CoreV1Api(),
        client.AppsV1Api(),
        client.CustomObjectsApi(),
        client.BatchV1Api(),
        client.CoordinationV1Api(),
        client.AutoscalingV2Api(),
    )


v1, apps_v1, custom_api, batch_v1, coordination_v1, autoscaling_v2 = init_k8s()


# ─────────────────────────────────────────────
# CONFIG — core
# ─────────────────────────────────────────────
SLACK_WEBHOOK          = os.getenv("SLACK_WEBHOOK")
CPU_THRESHOLD          = float(os.getenv("CPU_THRESHOLD", 85))
MEM_THRESHOLD_MI       = float(os.getenv("MEM_THRESHOLD_MI", 3000))
POD_RESTART_THRESHOLD  = int(os.getenv("POD_RESTART_THRESHOLD", 3))
TERMINATING_GRACE_SEC  = int(os.getenv("TERMINATING_GRACE_SEC", 120))
ALERT_TTL_SEC          = int(os.getenv("ALERT_TTL_SEC", 3600))
LOOP_INTERVAL_SEC      = int(os.getenv("LOOP_INTERVAL_SEC", 60))
PVC_PENDING_THRESHOLD  = int(os.getenv("PVC_PENDING_THRESHOLD_SEC", 120))
GUARD_NAMESPACE        = os.getenv("GUARD_NAMESPACE", "monitoring")
LEASE_NAME             = os.getenv("LEASE_NAME", "k8s-guard-leader")
LEASE_DURATION         = int(os.getenv("LEASE_DURATION", 15))
LEASE_RENEW_DEADLINE   = int(os.getenv("LEASE_RENEW_DEADLINE", 10))
LEASE_RETRY_PERIOD     = int(os.getenv("LEASE_RETRY_PERIOD", 2))

WATCH_NAMESPACES = [
    ns.strip()
    for ns in os.getenv("WATCH_NAMESPACES", "app-ns,db-ns").split(",")
    if ns.strip()
]
CLUSTER_NAME = os.getenv("CLUSTER_NAME", "unknown-cluster")
TERMINATING_SKIP_NAMESPACES = set(
    os.getenv("TERMINATING_SKIP_NAMESPACES", "kube-system,kube-public,monitoring").split(",")
)

# ─────────────────────────────────────────────
# CONFIG — feature toggles
# Every single check can be turned on/off via
# env var without rebuilding the image.
# Use: kubectl set env deployment/k8s-guard -n monitoring <VAR>=false
# ─────────────────────────────────────────────

# ── v1 check toggles ──────────────────────────────────────────────────────
CHECK_NODES_ENABLED        = os.getenv("CHECK_NODES_ENABLED",        "true").lower() == "true"
CHECK_PODS_ENABLED         = os.getenv("CHECK_PODS_ENABLED",         "true").lower() == "true"
CHECK_TERMINATING_ENABLED  = os.getenv("CHECK_TERMINATING_ENABLED",  "true").lower() == "true"
CHECK_DEPLOYMENTS_ENABLED  = os.getenv("CHECK_DEPLOYMENTS_ENABLED",  "true").lower() == "true"
CHECK_STATEFULSETS_ENABLED = os.getenv("CHECK_STATEFULSETS_ENABLED", "true").lower() == "true"
CHECK_PVCS_ENABLED         = os.getenv("CHECK_PVCS_ENABLED",         "true").lower() == "true"
CHECK_JOBS_ENABLED         = os.getenv("CHECK_JOBS_ENABLED",         "true").lower() == "true"
CHECK_CRONJOBS_ENABLED     = os.getenv("CHECK_CRONJOBS_ENABLED",     "true").lower() == "true"
CHECK_METRICS_ENABLED      = os.getenv("CHECK_METRICS_ENABLED",      "true").lower() == "true"

# ── v2 check toggles ──────────────────────────────────────────────────────
HPA_ENABLED                = os.getenv("HPA_ENABLED",                "true").lower() == "true"
EVENTS_ENABLED             = os.getenv("EVENTS_ENABLED",             "true").lower() == "true"
APISERVER_ENABLED          = os.getenv("APISERVER_ENABLED",          "true").lower() == "true"
SECURITY_ENABLED           = os.getenv("SECURITY_ENABLED",           "true").lower() == "true"

# ── HPA sub-toggles ───────────────────────────────────────────────────────
HPA_CHECK_SCALE_FAILURE    = os.getenv("HPA_CHECK_SCALE_FAILURE",    "true").lower() == "true"
HPA_CHECK_MAX_REPLICAS     = os.getenv("HPA_CHECK_MAX_REPLICAS",     "true").lower() == "true"
HPA_CHECK_STUCK            = os.getenv("HPA_CHECK_STUCK",            "true").lower() == "true"
HPA_CPU_STUCK_THRESHOLD    = float(os.getenv("HPA_CPU_STUCK_THRESHOLD", 80))

# ── Event sub-toggles ─────────────────────────────────────────────────────
EVENT_WATCH_REASONS        = set(os.getenv(
    "EVENT_WATCH_REASONS",
    "FailedMount,FailedScheduling,FailedCreate,BackOff,NodeNotReady,OOMKilling,Evicted,FailedAttachVolume"
).split(","))
EVENT_LOOKBACK_SEC         = int(os.getenv("EVENT_LOOKBACK_SEC", 300))

# ── API server sub-toggles ────────────────────────────────────────────────
APISERVER_CHECK_LATENCY    = os.getenv("APISERVER_CHECK_LATENCY",    "true").lower() == "true"
APISERVER_CHECK_ETCD       = os.getenv("APISERVER_CHECK_ETCD",       "true").lower() == "true"
APISERVER_CHECK_COMPONENTS = os.getenv("APISERVER_CHECK_COMPONENTS", "true").lower() == "true"
APISERVER_LATENCY_WARN_MS  = float(os.getenv("APISERVER_LATENCY_WARN_MS", 2000))

# ── Security sub-toggles ──────────────────────────────────────────────────
SECURITY_CHECK_ROOT        = os.getenv("SECURITY_CHECK_ROOT",        "true").lower() == "true"
SECURITY_CHECK_PRIVILEGED  = os.getenv("SECURITY_CHECK_PRIVILEGED",  "true").lower() == "true"
SECURITY_CHECK_LIMITS      = os.getenv("SECURITY_CHECK_LIMITS",      "true").lower() == "true"
SECURITY_CHECK_REGISTRY    = os.getenv("SECURITY_CHECK_REGISTRY",    "true").lower() == "true"
SECURITY_CHECK_HOSTPATH    = os.getenv("SECURITY_CHECK_HOSTPATH",    "true").lower() == "true"
APPROVED_REGISTRIES        = [
    r.strip()
    for r in os.getenv("APPROVED_REGISTRIES", "").split(",")
    if r.strip()
]

# Pod identity for leader election
POD_NAME = socket.gethostname()

# Alert dedup store {key: last_alerted_timestamp}
ALERTED: dict[str, float] = {}


# ─────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────
def should_alert(key: str) -> bool:
    last = ALERTED.get(key)
    if last is None or (time.time() - last) > ALERT_TTL_SEC:
        ALERTED[key] = time.time()
        return True
    return False


def send_slack(message: str):
    full_message = f"🌐 *Cluster: {CLUSTER_NAME}*\n{message}"
    if not SLACK_WEBHOOK:
        logger.warning("SLACK_WEBHOOK not set. Skipping Slack notification.")
        logger.info("ALERT (dry-run): %s", full_message)
        return
    try:
        resp = requests.post(SLACK_WEBHOOK, json={"text": full_message}, timeout=10)
        resp.raise_for_status()
        logger.debug("Slack alert sent successfully.")
    except requests.RequestException as e:
        logger.error("Failed to send Slack alert: %s", e)


def get_pod_logs(namespace: str, pod_name: str, tail: int = 50) -> str:
    try:
        logs = v1.read_namespaced_pod_log(
            name=pod_name, namespace=namespace, tail_lines=tail,
        )
        logger.debug("Fetched logs for pod %s/%s", namespace, pod_name)
        return logs or "(empty logs)"
    except ApiException as e:
        logger.warning("Could not fetch logs for pod %s/%s: %s", namespace, pod_name, e.reason)
        return f"Unable to fetch logs: {e.reason}"


def utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


# ══════════════════════════════════════════════
# V1 CHECKS
# ══════════════════════════════════════════════

# ─────────────────────────────────────────────
# CHECK: NODES
# ─────────────────────────────────────────────
def check_nodes():
    if not CHECK_NODES_ENABLED:
        logger.debug("check_nodes disabled — skipping.")
        return
    logger.debug("Checking nodes...")
    try:
        nodes = v1.list_node()
    except ApiException as e:
        logger.error("Failed to list nodes: %s", e.reason)
        return

    for node in nodes.items:
        name = node.metadata.name
        for condition in node.status.conditions:

            if condition.type == "Ready" and condition.status != "True":
                key = f"node-notready-{name}"
                if should_alert(key):
                    logger.warning("Node %s is NOT Ready.", name)
                    send_slack(f"🚨 *Node Not Ready*\nNode: `{name}`")

            if condition.type in ("DiskPressure", "MemoryPressure", "PIDPressure") \
                    and condition.status == "True":
                key = f"node-{condition.type.lower()}-{name}"
                if should_alert(key):
                    logger.warning("Node %s has condition %s.", name, condition.type)
                    send_slack(
                        f"🚨 *{condition.type} Detected*\n"
                        f"Node: `{name}`"
                    )


# ─────────────────────────────────────────────
# CHECK: PODS
# ─────────────────────────────────────────────
def check_pods():
    if not CHECK_PODS_ENABLED:
        logger.debug("check_pods disabled — skipping.")
        return
    logger.debug("Checking pods in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            pods = v1.list_namespaced_pod(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list pods in namespace %s: %s", ns, e.reason)
            continue

        for pod in pods.items:
            name = pod.metadata.name
            for cs in pod.status.container_statuses or []:
                key_base = f"{ns}-{name}"

                if cs.restart_count > POD_RESTART_THRESHOLD:
                    key = f"pod-restart-{key_base}"
                    if should_alert(key):
                        logger.warning("Pod %s/%s has %d restarts.", ns, name, cs.restart_count)
                        logs = get_pod_logs(ns, name)
                        send_slack(
                            f"🚨 *Pod Restarting*\n"
                            f"Namespace: `{ns}` | Pod: `{name}`\n"
                            f"Restarts: *{cs.restart_count}*\n"
                            f"Recent Logs:\n```{logs}```"
                        )

                if cs.state.waiting and cs.state.waiting.reason in (
                    "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "OOMKilled"
                ):
                    reason = cs.state.waiting.reason
                    key = f"pod-{reason.lower()}-{key_base}"
                    if should_alert(key):
                        logger.warning("Pod %s/%s is in state %s.", ns, name, reason)
                        logs = get_pod_logs(ns, name)
                        send_slack(
                            f"🚨 *{reason}*\n"
                            f"Namespace: `{ns}` | Pod: `{name}`\n"
                            f"Logs:\n```{logs}```"
                        )


# ─────────────────────────────────────────────
# CHECK: TERMINATING PODS
# ─────────────────────────────────────────────
def check_terminating_pods():
    if not CHECK_TERMINATING_ENABLED:
        logger.debug("check_terminating_pods disabled — skipping.")
        return
    logger.debug("Checking stuck terminating pods in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        if ns in TERMINATING_SKIP_NAMESPACES:
            logger.debug("Skipping termination check — %s is a protected namespace.", ns)
            continue

        try:
            pods = v1.list_namespaced_pod(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list pods in namespace %s: %s", ns, e.reason)
            continue

        for pod in pods.items:
            name        = pod.metadata.name
            deletion_ts = pod.metadata.deletion_timestamp
            if deletion_ts is None:
                continue

            stuck_sec = (utc_now() - deletion_ts).total_seconds()
            if stuck_sec <= TERMINATING_GRACE_SEC:
                continue

            labels = pod.metadata.labels or {}
            if labels.get("guard-skip") == "true":
                logger.debug("Skipping force-delete of %s/%s — guard-skip label present.", ns, name)
                continue

            owner_refs = pod.metadata.owner_references or []
            if any(ref.kind == "StatefulSet" for ref in owner_refs):
                key = f"pod-sts-terminating-{ns}-{name}"
                if should_alert(key):
                    logger.warning("StatefulSet pod %s/%s stuck Terminating — skipping auto-delete.", ns, name)
                    send_slack(
                        f"⚠️ *StatefulSet Pod Stuck Terminating — Manual Action Needed*\n"
                        f"Namespace: `{ns}` | Pod: `{name}`\n"
                        f"Stuck for: *{int(stuck_sec)}s*\n"
                        f"Run: `kubectl delete pod {name} -n {ns} --grace-period=0 --force`"
                    )
                continue

            key = f"pod-terminating-{ns}-{name}"
            if should_alert(key):
                logger.warning("Pod %s/%s stuck Terminating for %.0fs. Force-deleting...", ns, name, stuck_sec)
                try:
                    v1.delete_namespaced_pod(
                        name=name, namespace=ns,
                        body=client.V1DeleteOptions(
                            grace_period_seconds=0,
                            propagation_policy="Background",
                        ),
                    )
                    logger.info("Force-deleted stuck terminating pod %s/%s.", ns, name)
                    send_slack(
                        f"🗑️ *Stuck Terminating Pod Force-Deleted*\n"
                        f"Namespace: `{ns}` | Pod: `{name}`\n"
                        f"Stuck for: *{int(stuck_sec)}s*"
                    )
                except ApiException as e:
                    logger.error("Failed to force-delete pod %s/%s: %s", ns, name, e.reason)
                    send_slack(
                        f"❌ *Failed to Force-Delete Stuck Pod*\n"
                        f"Namespace: `{ns}` | Pod: `{name}`\n"
                        f"Error: `{e.reason}`"
                    )


# ─────────────────────────────────────────────
# CHECK: DEPLOYMENTS
# ─────────────────────────────────────────────
def check_deployments():
    if not CHECK_DEPLOYMENTS_ENABLED:
        logger.debug("check_deployments disabled — skipping.")
        return
    logger.debug("Checking deployments in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            deployments = apps_v1.list_namespaced_deployment(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list deployments in namespace %s: %s", ns, e.reason)
            continue

        for d in deployments.items:
            name      = d.metadata.name
            desired   = d.spec.replicas or 0
            available = d.status.available_replicas or 0
            if available < desired:
                key = f"deploy-{ns}-{name}"
                if should_alert(key):
                    logger.warning("Deployment %s/%s degraded: %d/%d available.", ns, name, available, desired)
                    send_slack(
                        f"⚠️ *Deployment Degraded*\n"
                        f"Namespace: `{ns}` | Deployment: `{name}`\n"
                        f"Desired: *{desired}* | Available: *{available}*"
                    )


# ─────────────────────────────────────────────
# CHECK: STATEFULSETS
# ─────────────────────────────────────────────
def check_statefulsets():
    if not CHECK_STATEFULSETS_ENABLED:
        logger.debug("check_statefulsets disabled — skipping.")
        return
    logger.debug("Checking statefulsets in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            sts_list = apps_v1.list_namespaced_stateful_set(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list statefulsets in namespace %s: %s", ns, e.reason)
            continue

        for sts in sts_list.items:
            name    = sts.metadata.name
            desired = sts.spec.replicas or 0
            ready   = sts.status.ready_replicas or 0
            if ready < desired:
                key = f"sts-{ns}-{name}"
                if should_alert(key):
                    logger.warning("StatefulSet %s/%s degraded: %d/%d ready.", ns, name, ready, desired)
                    send_slack(
                        f"⚠️ *StatefulSet Degraded*\n"
                        f"Namespace: `{ns}` | StatefulSet: `{name}`\n"
                        f"Desired: *{desired}* | Ready: *{ready}*"
                    )


# ─────────────────────────────────────────────
# CHECK: PVCs
# ─────────────────────────────────────────────
def check_pvcs():
    if not CHECK_PVCS_ENABLED:
        logger.debug("check_pvcs disabled — skipping.")
        return
    logger.debug("Checking PVCs in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            pvcs = v1.list_namespaced_persistent_volume_claim(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list PVCs in namespace %s: %s", ns, e.reason)
            continue

        for pvc in pvcs.items:
            name  = pvc.metadata.name
            phase = pvc.status.phase
            if phase not in ("Pending", "Lost"):
                continue

            creation_ts = pvc.metadata.creation_timestamp
            age_sec     = (utc_now() - creation_ts).total_seconds() if creation_ts else 0
            if phase == "Pending" and age_sec < PVC_PENDING_THRESHOLD:
                continue

            key = f"pvc-{phase.lower()}-{ns}-{name}"
            if should_alert(key):
                logger.warning("PVC %s/%s is in phase %s (age: %.0fs).", ns, name, phase, age_sec)
                storage = ""
                if pvc.spec.resources and pvc.spec.resources.requests:
                    storage = pvc.spec.resources.requests.get("storage", "unknown")
                send_slack(
                    f"💾 *PVC {phase}*\n"
                    f"Namespace: `{ns}` | PVC: `{name}`\n"
                    f"Storage Class: `{pvc.spec.storage_class_name or 'default'}`\n"
                    f"Requested: *{storage}* | Age: *{int(age_sec)}s*"
                )


# ─────────────────────────────────────────────
# CHECK: JOBS
# ─────────────────────────────────────────────
def check_jobs():
    if not CHECK_JOBS_ENABLED:
        logger.debug("check_jobs disabled — skipping.")
        return
    logger.debug("Checking Jobs in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            jobs = batch_v1.list_namespaced_job(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list jobs in namespace %s: %s", ns, e.reason)
            continue

        for job in jobs.items:
            name       = job.metadata.name
            failed     = job.status.failed or 0
            conditions = job.status.conditions or []
            is_failed  = any(c.type == "Failed" and c.status == "True" for c in conditions)
            if is_failed or failed > 0:
                key = f"job-failed-{ns}-{name}"
                if should_alert(key):
                    logger.warning("Job %s/%s has failed (%d failures).", ns, name, failed)
                    failed_pod_logs = _get_job_pod_logs(ns, name)
                    send_slack(
                        f"❌ *Job Failed*\n"
                        f"Namespace: `{ns}` | Job: `{name}`\n"
                        f"Failed Pods: *{failed}*\n"
                        f"Recent Logs:\n```{failed_pod_logs}```"
                    )


# ─────────────────────────────────────────────
# CHECK: CRONJOBS
# ─────────────────────────────────────────────
def check_cronjobs():
    if not CHECK_CRONJOBS_ENABLED:
        logger.debug("check_cronjobs disabled — skipping.")
        return
    logger.debug("Checking CronJobs in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            cronjobs = batch_v1.list_namespaced_cron_job(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list cronjobs in namespace %s: %s", ns, e.reason)
            continue

        for cj in cronjobs.items:
            name          = cj.metadata.name
            schedule      = cj.spec.schedule
            suspended     = cj.spec.suspend or False
            last_schedule = cj.status.last_schedule_time

            if suspended:
                key = f"cronjob-suspended-{ns}-{name}"
                if should_alert(key):
                    logger.warning("CronJob %s/%s is suspended.", ns, name)
                    send_slack(
                        f"⏸️ *CronJob Suspended*\n"
                        f"Namespace: `{ns}` | CronJob: `{name}`\n"
                        f"Schedule: `{schedule}`"
                    )
                continue

            logger.debug("CronJob %s/%s — schedule: %s | last: %s", ns, name, schedule, last_schedule)

            try:
                jobs = batch_v1.list_namespaced_job(namespace=ns)
            except ApiException as e:
                logger.error("Failed to list jobs for CronJob check in %s: %s", ns, e.reason)
                continue

            for job in jobs.items:
                owner_refs  = job.metadata.owner_references or []
                owned_by_cj = any(ref.kind == "CronJob" and ref.name == name for ref in owner_refs)
                if not owned_by_cj:
                    continue

                failed     = job.status.failed or 0
                conditions = job.status.conditions or []
                is_failed  = any(c.type == "Failed" and c.status == "True" for c in conditions)
                if is_failed or failed > 0:
                    key = f"cronjob-job-failed-{ns}-{name}-{job.metadata.name}"
                    if should_alert(key):
                        logger.warning("CronJob %s/%s spawned failed job %s.", ns, name, job.metadata.name)
                        failed_logs = _get_job_pod_logs(ns, job.metadata.name)
                        send_slack(
                            f"❌ *CronJob Execution Failed*\n"
                            f"Namespace: `{ns}` | CronJob: `{name}`\n"
                            f"Schedule: `{schedule}` | Job: `{job.metadata.name}`\n"
                            f"Failed Pods: *{failed}*\n"
                            f"Recent Logs:\n```{failed_logs}```"
                        )


def _get_job_pod_logs(namespace: str, job_name: str) -> str:
    try:
        pods = v1.list_namespaced_pod(namespace=namespace, label_selector=f"job-name={job_name}")
        if not pods.items:
            return "(no pods found for job)"
        pod = sorted(pods.items, key=lambda p: p.metadata.creation_timestamp or utc_now(), reverse=True)[0]
        logger.debug("Fetching logs from job pod %s/%s", namespace, pod.metadata.name)
        return get_pod_logs(namespace, pod.metadata.name)
    except ApiException as e:
        logger.warning("Could not fetch job pod logs: %s", e.reason)
        return f"Unable to fetch logs: {e.reason}"


# ─────────────────────────────────────────────
# CHECK: NODE METRICS
# ─────────────────────────────────────────────
def check_metrics():
    if not CHECK_METRICS_ENABLED:
        logger.debug("check_metrics disabled — skipping.")
        return
    logger.debug("Checking node metrics...")

    try:
        metrics = custom_api.list_cluster_custom_object(
            group="metrics.k8s.io", version="v1beta1", plural="nodes",
        )
    except Exception as e:
        logger.warning("Metrics API unavailable (is metrics-server installed?): %s", e)
        return

    for node in metrics.get("items", []):
        name = node["metadata"]["name"]
        try:
            cpu_nano = int(node["usage"]["cpu"].rstrip("n"))
            cpu_pct  = cpu_nano / 10_000_000

            mem_raw = node["usage"]["memory"]
            if mem_raw.endswith("Ki"):
                mem_mi = int(mem_raw[:-2]) / 1024
            elif mem_raw.endswith("Mi"):
                mem_mi = float(mem_raw[:-2])
            else:
                mem_mi = 0

            logger.debug("Node %s — CPU: %.1f%% | Memory: %.0f MiB", name, cpu_pct, mem_mi)

            if cpu_pct > CPU_THRESHOLD:
                key = f"node-cpu-{name}"
                if should_alert(key):
                    logger.warning("Node %s CPU high: %.1f%%", name, cpu_pct)
                    send_slack(
                        f"🔥 *High CPU*\n"
                        f"Node: `{name}` | CPU: *{cpu_pct:.1f}%* (threshold: {CPU_THRESHOLD}%)"
                    )

            if mem_mi > MEM_THRESHOLD_MI:
                key = f"node-mem-{name}"
                if should_alert(key):
                    logger.warning("Node %s Memory high: %.0f MiB", name, mem_mi)
                    send_slack(
                        f"💾 *High Memory*\n"
                        f"Node: `{name}` | Memory: *{mem_mi:.0f} MiB* (threshold: {MEM_THRESHOLD_MI} MiB)"
                    )

        except (KeyError, ValueError) as e:
            logger.error("Failed to parse metrics for node %s: %s", name, e)


# ══════════════════════════════════════════════
# V2 NEW CHECKS
# ══════════════════════════════════════════════

# ─────────────────────────────────────────────
# CHECK: HPA
# ─────────────────────────────────────────────
def check_hpa():
    if not HPA_ENABLED:
        logger.debug("check_hpa disabled — skipping.")
        return
    logger.debug("Checking HPAs in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            hpas = autoscaling_v2.list_namespaced_horizontal_pod_autoscaler(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list HPAs in namespace %s: %s", ns, e.reason)
            continue

        for hpa in hpas.items:
            name        = hpa.metadata.name
            max_rep     = hpa.spec.max_replicas
            current_rep = hpa.status.current_replicas or 0
            desired_rep = hpa.status.desired_replicas or 0
            conditions  = hpa.status.conditions or []

            # ── Scaling failure ────────────────────────────────────────────
            if HPA_CHECK_SCALE_FAILURE:
                for cond in conditions:
                    if cond.type in ("AbleToScale", "ScalingActive") and cond.status == "False":
                        key = f"hpa-scalefail-{ns}-{name}-{cond.type}"
                        if should_alert(key):
                            logger.warning("HPA %s/%s scaling issue: %s", ns, name, cond.type)
                            send_slack(
                                f"📈 *HPA Scaling Failure*\n"
                                f"Namespace: `{ns}` | HPA: `{name}`\n"
                                f"Condition: *{cond.type}* = False\n"
                                f"Reason: `{cond.reason}`\n"
                                f"Message: _{cond.message}_"
                            )

            # ── At max replicas ────────────────────────────────────────────
            if HPA_CHECK_MAX_REPLICAS:
                if current_rep >= max_rep:
                    key = f"hpa-maxrep-{ns}-{name}"
                    if should_alert(key):
                        logger.warning("HPA %s/%s is at max replicas (%d).", ns, name, max_rep)
                        send_slack(
                            f"📈 *HPA At Maximum Replicas*\n"
                            f"Namespace: `{ns}` | HPA: `{name}`\n"
                            f"Current: *{current_rep}* | Max: *{max_rep}*\n"
                            f"Consider increasing `maxReplicas` if load is sustained."
                        )

            # ── Stuck despite high CPU ─────────────────────────────────────
            if HPA_CHECK_STUCK:
                for metric in hpa.status.current_metrics or []:
                    if metric.type == "Resource" and metric.resource and metric.resource.name == "cpu":
                        current_util = None
                        if metric.resource.current and metric.resource.current.average_utilization:
                            current_util = metric.resource.current.average_utilization
                        if (
                            current_util
                            and current_util > HPA_CPU_STUCK_THRESHOLD
                            and current_rep < max_rep
                            and current_rep == desired_rep
                        ):
                            key = f"hpa-stuck-{ns}-{name}"
                            if should_alert(key):
                                logger.warning(
                                    "HPA %s/%s not scaling despite CPU at %d%%.",
                                    ns, name, current_util
                                )
                                send_slack(
                                    f"⚠️ *HPA Not Scaling Despite High CPU*\n"
                                    f"Namespace: `{ns}` | HPA: `{name}`\n"
                                    f"CPU Utilization: *{current_util}%* | Threshold: *{HPA_CPU_STUCK_THRESHOLD}%*\n"
                                    f"Current Replicas: *{current_rep}* | Desired: *{desired_rep}* | Max: *{max_rep}*"
                                )


# ─────────────────────────────────────────────
# CHECK: EVENTS
# ─────────────────────────────────────────────
def check_events():
    if not EVENTS_ENABLED:
        logger.debug("check_events disabled — skipping.")
        return
    logger.debug("Checking events in: %s", WATCH_NAMESPACES)

    cutoff = utc_now() - datetime.timedelta(seconds=EVENT_LOOKBACK_SEC)

    for ns in WATCH_NAMESPACES:
        try:
            events = v1.list_namespaced_event(
                namespace=ns,
                field_selector="type=Warning",
            )
        except ApiException as e:
            logger.error("Failed to list events in namespace %s: %s", ns, e.reason)
            continue

        for event in events.items:
            reason = event.reason or ""
            if reason not in EVENT_WATCH_REASONS:
                continue

            event_time = event.last_timestamp or event.event_time or event.first_timestamp
            if event_time and event_time < cutoff:
                continue

            obj_name = event.involved_object.name or "unknown"
            obj_kind = event.involved_object.kind or "unknown"
            message  = event.message or ""
            count    = event.count or 1

            key = f"event-{ns}-{reason}-{obj_name}"
            if should_alert(key):
                logger.warning("Event %s on %s/%s in %s: %s", reason, obj_kind, obj_name, ns, message)

                emoji = {
                    "FailedMount":        "🔴",
                    "FailedScheduling":   "🔴",
                    "FailedCreate":       "🔴",
                    "BackOff":            "🔁",
                    "NodeNotReady":       "🚨",
                    "OOMKilling":         "💀",
                    "Evicted":            "⚠️",
                    "FailedAttachVolume": "💾",
                }.get(reason, "⚠️")

                send_slack(
                    f"{emoji} *K8s Event: {reason}*\n"
                    f"Namespace: `{ns}` | {obj_kind}: `{obj_name}`\n"
                    f"Count: *{count}* | Message: _{message}_"
                )


# ─────────────────────────────────────────────
# CHECK: API SERVER HEALTH
# ─────────────────────────────────────────────
def check_apiserver_health():
    if not APISERVER_ENABLED:
        logger.debug("check_apiserver_health disabled — skipping.")
        return
    logger.debug("Checking API server health...")

    token_path = "/var/run/secrets/kubernetes.io/serviceaccount/token"
    ca_path    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
    api_host   = "https://kubernetes.default.svc"

    try:
        with open(token_path) as f:
            token = f.read().strip()
    except FileNotFoundError:
        logger.warning("SA token not found — skipping API server health check (local dev?)")
        return

    headers = {"Authorization": f"Bearer {token}"}

    # ── Latency + health ──────────────────────────────────────────────────
    if APISERVER_CHECK_LATENCY:
        try:
            start      = time.time()
            resp       = requests.get(f"{api_host}/healthz", headers=headers, verify=ca_path, timeout=10)
            latency_ms = (time.time() - start) * 1000

            if resp.status_code != 200:
                key = "apiserver-unhealthy"
                if should_alert(key):
                    logger.error("API server /healthz returned %d", resp.status_code)
                    send_slack(
                        f"🚨 *API Server Unhealthy*\n"
                        f"/healthz returned: *{resp.status_code}*\n"
                        f"Response: `{resp.text[:200]}`"
                    )
            elif latency_ms > APISERVER_LATENCY_WARN_MS:
                key = "apiserver-latency"
                if should_alert(key):
                    logger.warning("API server latency high: %.0fms", latency_ms)
                    send_slack(
                        f"⚠️ *API Server High Latency*\n"
                        f"Latency: *{latency_ms:.0f}ms* (threshold: {APISERVER_LATENCY_WARN_MS:.0f}ms)\n"
                        f"This may indicate etcd or control plane pressure."
                    )
            else:
                logger.debug("API server healthy — latency: %.0fms", latency_ms)

        except requests.RequestException as e:
            key = "apiserver-unreachable"
            if should_alert(key):
                logger.error("API server unreachable: %s", e)
                send_slack(f"🚨 *API Server Unreachable*\nError: `{e}`")

    # ── etcd ─────────────────────────────────────────────────────────────
    if APISERVER_CHECK_ETCD:
        try:
            resp = requests.get(
                f"{api_host}/healthz/etcd", headers=headers, verify=ca_path, timeout=10
            )
            if resp.status_code != 200 or resp.text.strip() != "ok":
                key = "etcd-unhealthy"
                if should_alert(key):
                    logger.error("etcd health check failed: %s", resp.text)
                    send_slack(
                        f"🚨 *etcd Unhealthy*\n"
                        f"Status: *{resp.status_code}*\n"
                        f"Response: `{resp.text[:200]}`"
                    )
            else:
                logger.debug("etcd healthy.")
        except requests.RequestException as e:
            logger.warning("etcd health check error: %s", e)

    # ── Component statuses ────────────────────────────────────────────────
    if APISERVER_CHECK_COMPONENTS:
        try:
            components = v1.list_component_status()
            for comp in components.items:
                comp_name  = comp.metadata.name
                conditions = comp.conditions or []
                for cond in conditions:
                    if cond.type == "Healthy" and cond.status != "True":
                        key = f"component-{comp_name}"
                        if should_alert(key):
                            logger.error("Component %s is unhealthy: %s", comp_name, cond.message)
                            send_slack(
                                f"🚨 *Control Plane Component Unhealthy*\n"
                                f"Component: `{comp_name}`\n"
                                f"Message: _{cond.message}_"
                            )
        except ApiException as e:
            logger.debug("ComponentStatus check skipped: %s", e.reason)


# ─────────────────────────────────────────────
# CHECK: SECURITY
# ─────────────────────────────────────────────
def check_security():
    if not SECURITY_ENABLED:
        logger.debug("check_security disabled — skipping.")
        return
    logger.debug("Running security checks in: %s", WATCH_NAMESPACES)

    for ns in WATCH_NAMESPACES:
        try:
            pods = v1.list_namespaced_pod(namespace=ns)
        except ApiException as e:
            logger.error("Failed to list pods for security check in %s: %s", ns, e.reason)
            continue

        for pod in pods.items:
            pod_name = pod.metadata.name
            pod_spec = pod.spec

            # Skip completed/failed pods — only check running ones
            phase = pod.status.phase or ""
            if phase in ("Succeeded", "Failed", "Unknown"):
                continue

            for container in (pod_spec.containers or []) + (pod_spec.init_containers or []):
                cname   = container.name
                sec_ctx = container.security_context
                key_pfx = f"sec-{ns}-{pod_name}-{cname}"

                # ── Running as root ────────────────────────────────────────
                if SECURITY_CHECK_ROOT:
                    runs_as_root = False
                    if sec_ctx:
                        if sec_ctx.run_as_user == 0:
                            runs_as_root = True
                        if sec_ctx.run_as_non_root is False:
                            runs_as_root = True
                    pod_sec = pod_spec.security_context
                    if pod_sec and pod_sec.run_as_user == 0:
                        runs_as_root = True

                    if runs_as_root:
                        key = f"{key_pfx}-root"
                        if should_alert(key):
                            logger.warning("Container %s in pod %s/%s running as root.", cname, ns, pod_name)
                            send_slack(
                                f"🔐 *Security: Container Running as Root*\n"
                                f"Namespace: `{ns}` | Pod: `{pod_name}` | Container: `{cname}`\n"
                                f"Risk: Root inside container = root on node if container escapes."
                            )

                # ── Privileged container ───────────────────────────────────
                if SECURITY_CHECK_PRIVILEGED:
                    if sec_ctx and sec_ctx.privileged is True:
                        key = f"{key_pfx}-privileged"
                        if should_alert(key):
                            logger.warning("Privileged container %s in pod %s/%s.", cname, ns, pod_name)
                            send_slack(
                                f"🔐 *Security: Privileged Container Detected*\n"
                                f"Namespace: `{ns}` | Pod: `{pod_name}` | Container: `{cname}`\n"
                                f"Risk: Privileged containers have full host access."
                            )

                # ── No resource limits ─────────────────────────────────────
                if SECURITY_CHECK_LIMITS:
                    has_cpu_limit = (
                        container.resources and
                        container.resources.limits and
                        "cpu" in container.resources.limits
                    )
                    has_mem_limit = (
                        container.resources and
                        container.resources.limits and
                        "memory" in container.resources.limits
                    )
                    if not has_cpu_limit or not has_mem_limit:
                        key = f"{key_pfx}-nolimits"
                        if should_alert(key):
                            missing = []
                            if not has_cpu_limit: missing.append("CPU")
                            if not has_mem_limit: missing.append("Memory")
                            logger.warning(
                                "Container %s in pod %s/%s missing resource limits: %s",
                                cname, ns, pod_name, missing
                            )
                            send_slack(
                                f"⚠️ *Security: Missing Resource Limits*\n"
                                f"Namespace: `{ns}` | Pod: `{pod_name}` | Container: `{cname}`\n"
                                f"Missing limits: *{', '.join(missing)}*\n"
                                f"Risk: Can consume unlimited node resources."
                            )

                # ── Unapproved registry ────────────────────────────────────
                if SECURITY_CHECK_REGISTRY and APPROVED_REGISTRIES:
                    image    = container.image or ""
                    approved = any(image.startswith(reg) for reg in APPROVED_REGISTRIES)
                    if not approved:
                        key = f"{key_pfx}-registry"
                        if should_alert(key):
                            logger.warning(
                                "Container %s in pod %s/%s using unapproved image: %s",
                                cname, ns, pod_name, image
                            )
                            send_slack(
                                f"🔐 *Security: Unapproved Image Registry*\n"
                                f"Namespace: `{ns}` | Pod: `{pod_name}` | Container: `{cname}`\n"
                                f"Image: `{image}`\n"
                                f"Approved registries: `{', '.join(APPROVED_REGISTRIES)}`"
                            )

            # ── HostPath mounts — pod level ────────────────────────────────
            if SECURITY_CHECK_HOSTPATH:
                for volume in pod_spec.volumes or []:
                    if volume.host_path:
                        key = f"sec-{ns}-{pod_name}-hostpath-{volume.name}"
                        if should_alert(key):
                            logger.warning(
                                "Pod %s/%s mounts HostPath: %s", ns, pod_name, volume.host_path.path
                            )
                            send_slack(
                                f"🔐 *Security: HostPath Mount Detected*\n"
                                f"Namespace: `{ns}` | Pod: `{pod_name}`\n"
                                f"Volume: `{volume.name}` → HostPath: `{volume.host_path.path}`\n"
                                f"Risk: Direct access to node filesystem."
                            )


# ─────────────────────────────────────────────
# MAIN CHECK LOOP
# ─────────────────────────────────────────────
def run_all_checks():
    checks = [
        ("Nodes",             check_nodes),
        ("Pods",              check_pods),
        ("Terminating Pods",  check_terminating_pods),
        ("Deployments",       check_deployments),
        ("StatefulSets",      check_statefulsets),
        ("PVCs",              check_pvcs),
        ("Jobs",              check_jobs),
        ("CronJobs",          check_cronjobs),
        ("Metrics",           check_metrics),
        ("HPA",               check_hpa),
        ("Events",            check_events),
        ("API Server Health", check_apiserver_health),
        ("Security",          check_security),
    ]
    for label, fn in checks:
        try:
            logger.debug("Running check: %s", label)
            fn()
        except Exception as e:
            logger.exception("Unexpected error in check [%s]: %s", label, e)


# ─────────────────────────────────────────────
# LEADER ELECTION
# ─────────────────────────────────────────────
def _get_or_create_lease() -> client.V1Lease:
    try:
        return coordination_v1.read_namespaced_lease(name=LEASE_NAME, namespace=GUARD_NAMESPACE)
    except ApiException as e:
        if e.status == 404:
            lease = client.V1Lease(
                metadata=client.V1ObjectMeta(name=LEASE_NAME, namespace=GUARD_NAMESPACE),
                spec=client.V1LeaseSpec(
                    holder_identity=None,
                    lease_duration_seconds=LEASE_DURATION,
                    acquire_time=None,
                    renew_time=None,
                ),
            )
            return coordination_v1.create_namespaced_lease(namespace=GUARD_NAMESPACE, body=lease)
        raise


def _try_acquire_lease() -> bool:
    try:
        lease  = _get_or_create_lease()
        now    = utc_now()
        holder = lease.spec.holder_identity
        renew  = lease.spec.renew_time
        lease_expired = (
            holder is None or renew is None or
            (now - renew).total_seconds() > LEASE_DURATION
        )
        if lease_expired or holder == POD_NAME:
            lease.spec.holder_identity        = POD_NAME
            lease.spec.acquire_time           = now
            lease.spec.renew_time             = now
            lease.spec.lease_duration_seconds = LEASE_DURATION
            coordination_v1.replace_namespaced_lease(
                name=LEASE_NAME, namespace=GUARD_NAMESPACE, body=lease
            )
            logger.debug("Lease acquired/renewed by %s.", POD_NAME)
            return True
        logger.info("👀 STANDBY — current leader: %s (renew: %s)", holder, renew)
        return False
    except ApiException as e:
        logger.warning("Leader election API error: %s", e.reason)
        return False


def _renew_lease():
    try:
        lease = coordination_v1.read_namespaced_lease(name=LEASE_NAME, namespace=GUARD_NAMESPACE)
        if lease.spec.holder_identity == POD_NAME:
            lease.spec.renew_time = utc_now()
            coordination_v1.replace_namespaced_lease(
                name=LEASE_NAME, namespace=GUARD_NAMESPACE, body=lease
            )
            logger.debug("Lease renewed by %s.", POD_NAME)
            return True
        else:
            logger.warning("Lost lease to %s — stopping leader loop.", lease.spec.holder_identity)
            return False
    except ApiException as e:
        logger.error("Failed to renew lease: %s", e.reason)
        return False


def run_leader_loop():
    logger.info("👑 Pod [%s] is now the LEADER. Starting guard loop.", POD_NAME)
    logger.info("Watching namespaces: %s", WATCH_NAMESPACES)

    # Log active vs disabled checks on startup
    status = {
        "Nodes":       CHECK_NODES_ENABLED,
        "Pods":        CHECK_PODS_ENABLED,
        "Terminating": CHECK_TERMINATING_ENABLED,
        "Deployments": CHECK_DEPLOYMENTS_ENABLED,
        "StatefulSets":CHECK_STATEFULSETS_ENABLED,
        "PVCs":        CHECK_PVCS_ENABLED,
        "Jobs":        CHECK_JOBS_ENABLED,
        "CronJobs":    CHECK_CRONJOBS_ENABLED,
        "Metrics":     CHECK_METRICS_ENABLED,
        "HPA":         HPA_ENABLED,
        "Events":      EVENTS_ENABLED,
        "APIServer":   APISERVER_ENABLED,
        "Security":    SECURITY_ENABLED,
    }
    active   = [k for k, v in status.items() if v]
    inactive = [k for k, v in status.items() if not v]

    send_slack(
        f"✅ *K8s Guard v2 Leader Elected*\n"
        f"Pod: `{POD_NAME}` is now active.\n"
        f"Watching: `{'`, `'.join(WATCH_NAMESPACES)}`\n"
        f"Active: {', '.join(active)}\n"
        + (f"Disabled: {', '.join(inactive)}" if inactive else "All checks enabled ✓")
    )

    stop_event = threading.Event()

    def renew_loop():
        while not stop_event.is_set():
            time.sleep(LEASE_RETRY_PERIOD)
            if not _renew_lease():
                stop_event.set()

    renewer = threading.Thread(target=renew_loop, daemon=True)
    renewer.start()

    while not stop_event.is_set():
        logger.info("--- Guard cycle start (leader: %s) ---", POD_NAME)
        run_all_checks()
        logger.info("--- Guard cycle complete. Sleeping %ds ---", LOOP_INTERVAL_SEC)
        for _ in range(LOOP_INTERVAL_SEC):
            if stop_event.is_set():
                break
            time.sleep(1)

    logger.warning("💤 Pod [%s] lost leadership. Restarting election loop.", POD_NAME)


# ─────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────
if __name__ == "__main__":
    logger.info(
        "🛡️  Kubernetes Guard v2 starting | pod=%s | namespace=%s | watching=%s",
        POD_NAME, GUARD_NAMESPACE, WATCH_NAMESPACES,
    )
    while True:
        logger.info("Attempting to acquire leadership lease...")
        if _try_acquire_lease():
            run_leader_loop()
        else:
            logger.info("Standby mode. Retrying in %ds...", LEASE_RETRY_PERIOD)
            time.sleep(LEASE_RETRY_PERIOD)

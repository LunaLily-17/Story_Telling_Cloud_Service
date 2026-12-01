import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BASE = Path("evidence/azure")
OUT = BASE / "graphs"
OUT.mkdir(parents=True, exist_ok=True)

single = json.loads((BASE / "load-test.json").read_text())
double = json.loads((BASE / "load-test-replicas.json").read_text())

datasets = [
    ("Single replica", single, "#2563eb"),
    ("Two replicas", double, "#ea580c"),
]

def plot_metric(filename, title, ylabel, metric):
    fig, axes = plt.subplots(1, 2, figsize=(12, 5))

    for ax, workload in zip(axes, ["independent", "hotspot"]):
        for label, data, color in datasets:
            cases = sorted(
                [c for c in data["cases"]
                 if c["workload"] == workload],
                key=lambda c: c["users"]
            )

            ax.plot(
                [c["users"] for c in cases],
                [metric(c) for c in cases],
                marker="o",
                linewidth=2,
                label=label,
                color=color
            )

        ax.set_title(workload.capitalize() + " workload")
        ax.set_xlabel("Concurrent users")
        ax.set_ylabel(ylabel)
        ax.set_xticks([1, 5, 10, 20])
        ax.set_ylim(bottom=0)
        ax.grid(alpha=0.25)
        ax.legend()

    fig.suptitle(title, fontsize=14, fontweight="bold")
    fig.tight_layout()
    fig.savefig(OUT / filename, dpi=300, bbox_inches="tight")
    plt.close(fig)

plot_metric(
    "throughput.png",
    "Completed Chapter Throughput",
    "Completed chapters / second",
    lambda c: c["completed_chapters_per_s"]
)

plot_metric(
    "latency_p50.png",
    "Median Completion Latency",
    "P50 latency (ms)",
    lambda c: c["completed_ms"]["p50"]
)

plot_metric(
    "latency_p95.png",
    "95th Percentile Completion Latency",
    "P95 latency (ms)",
    lambda c: c["completed_ms"]["p95"]
)

plot_metric(
    "completion_rate.png",
    "Job Completion Rate",
    "Completion (%)",
    lambda c: c["completion_pct"]
)

plot_metric(
    "conflict_rate.png",
    "Concurrent Update Conflict Rate",
    "Conflicts (%)",
    lambda c: c["conflict_pct"]
)

plot_metric(
    "http_throughput.png",
    "HTTP Request Throughput",
    "HTTP requests / second",
    lambda c: c["http_requests_per_s"]
)

balance = json.loads(
    (BASE / "load-balancing.json").read_text()
)

backends = balance["requests_by_backend"]

fig, ax = plt.subplots(figsize=(7, 5))
bars = ax.bar(
    list(backends.keys()),
    list(backends.values()),
    color=["#2563eb", "#ea580c"],
    width=0.5
)
ax.bar_label(bars, padding=4)
ax.set_title("HAProxy Request Distribution")
ax.set_ylabel("HTTP requests")
ax.set_ylim(0, max(backends.values()) * 1.25)
ax.grid(axis="y", alpha=0.25)
fig.tight_layout()
fig.savefig(OUT / "load_balancing.png", dpi=300)
plt.close(fig)

recovery = json.loads(
    (BASE / "crash-recovery.json").read_text()
)
scaling = json.loads(
    (BASE / "scaling.json").read_text()
)

fig, ax = plt.subplots(figsize=(8, 5))
bars = ax.bar(
    ["Worker recovery", "Horizontal scaling"],
    [
        recovery["kill_to_completion_s"],
        scaling["scale_ready_s"]
    ],
    color=["#2563eb", "#ea580c"],
    width=0.5
)
ax.bar_label(bars, fmt="%.3f s", padding=4)
ax.set_ylabel("Time (seconds)")
ax.set_title("Recovery and Scaling Duration")
ax.set_ylim(0, 20)
ax.grid(axis="y", alpha=0.25)
fig.tight_layout()
fig.savefig(OUT / "recovery_scaling.png", dpi=300)
plt.close(fig)

for path in sorted(OUT.glob("*.png")):
    print("Generated:", path)

print("All performance graphs generated successfully.")

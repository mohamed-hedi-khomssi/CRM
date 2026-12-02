import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

errors = []

# 1. Validate all JSON files (package.json, Grafana dashboards)
for json_path in ROOT.rglob("*.json"):
    if "node_modules" in json_path.parts:
        continue
    try:
        data = json.loads(json_path.read_text(encoding="utf-8"))
        if "dashboards" in json_path.parts:
            assert "panels" in data and len(data["panels"]) >= 4, f"Dashboard {json_path} missing panels"
    except Exception as exc:
        errors.append(f"JSON error in {json_path.relative_to(ROOT)}: {exc}")

# 2. Validate YAML files if PyYAML is installed, plus structural checks
try:
    import yaml  # type: ignore
except ImportError:
    yaml = None

yaml_files = list(ROOT.rglob("*.yml")) + list(ROOT.rglob("*.yaml"))
for ypath in yaml_files:
    if "node_modules" in ypath.parts:
        continue
    content = ypath.read_text(encoding="utf-8")
    if yaml is not None:
        try:
            docs = list(yaml.safe_load_all(content))
            if not docs:
                errors.append(f"Empty YAML file: {ypath.relative_to(ROOT)}")
        except Exception as exc:
            errors.append(f"YAML syntax error in {ypath.relative_to(ROOT)}: {exc}")

# 3. Validate all 6 microservices have Dockerfile, package.json, src/app.js, src/server.js
expected_services = [
    "api-gateway",
    "auth-service",
    "customer-service",
    "lead-service",
    "deal-service",
    "notification-analytics-service",
]
for svc in expected_services:
    svc_dir = ROOT / "services" / svc
    for rel in ["Dockerfile", "package.json", "src/app.js", "src/server.js"]:
        if not (svc_dir / rel).is_file():
            errors.append(f"Missing {svc}/{rel}")
    if not (ROOT / "k8s" / "services" / f"{svc}.yaml").is_file():
        errors.append(f"Missing k8s/services/{svc}.yaml")

# 4. Validate Kustomization resource references exist
kust_path = ROOT / "k8s" / "kustomization.yaml"
if kust_path.is_file():
    for line in kust_path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped.startswith("- ") and stripped.endswith(".yaml"):
            ref = stripped[2:].strip()
            if not (ROOT / "k8s" / ref).is_file():
                errors.append(f"k8s/kustomization.yaml references missing file: {ref}")

if errors:
    print("Infrastructure validation FAILED:")
    for err in errors:
        print(f"  - {err}")
    sys.exit(1)

print(
    f"Infrastructure validation PASSED "
    f"({len(expected_services)} microservices, {len(yaml_files)} YAML manifests, "
    f"PyYAML={'enabled' if yaml else 'skipped'})."
)

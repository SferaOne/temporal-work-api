"""Package the policy scenarios for local fixtures, existing services or Python Activity queues."""

import argparse
import hashlib
import shutil
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SCENARIOS = ("create", "payment", "print")
HTTP_CONNECTIONS = {
    "GetDraft": "draft",
    "CreatePolicy": "policy-writer",
    "SendObligationData": "obligation",
    "GetPaymentLink": "payment-gateway",
    "GetObligation": "obligation",
    "GetPayment": "payment-intake",
}
RESULT_FIELDS = {
    "SendObligationData": "resolved_obligation",
    "GetPaymentLink": "resolved_payment_link",
    "GetObligation": "obligation",
    "GetPayment": "payment",
}


def stage_plugin(output: Path, name: str):
    candidates = sorted((ROOT / name / "build" / "libs").glob(f"{name}-*.jar"))
    if len(candidates) != 1:
        raise ValueError(f"Expected one built JAR for {name}, found {len(candidates)}. Run ./gradlew build.")
    source_jar = candidates[0]
    plugins = output / "plugins"
    plugins.mkdir(parents=True, exist_ok=True)
    artifact = plugins / source_jar.name
    shutil.copyfile(source_jar, artifact)
    return {
        "id": name,
        "version": source_jar.stem.removeprefix(f"{name}-"),
        "jar": artifact.relative_to(output).as_posix(),
        "sha256": hashlib.sha256(artifact.read_bytes()).hexdigest(),
    }


def stage_scenarios(output: Path):
    folder = output / "scenarios"
    folder.mkdir(parents=True, exist_ok=True)
    scenarios = {}
    for name in SCENARIOS:
        filename = f"{name}-policy.yaml"
        source = HERE / filename
        scenarios[name] = yaml.safe_load(source.read_text(encoding="utf-8"))
        shutil.copyfile(source, folder / filename)
    return scenarios


def write_manifest(output, name, release):
    path = output / f"{name}.yaml"
    path.write_text(yaml.safe_dump(release, sort_keys=False), encoding="utf-8")
    return path


def package_services(output: Path, connections: dict, prefix: str, template: Path):
    output = output.resolve()
    if not template.is_file():
        raise ValueError(f"Policy template not found: {template}")
    catalog = yaml.safe_load((HERE / "java-catalog.yaml").read_text(encoding="utf-8"))
    schemas = yaml.safe_load((HERE / "java-schemas.yaml").read_text(encoding="utf-8"))
    required_connections = {operation["connection"] for operation in catalog.values() if "connection" in operation}
    missing = sorted(required_connections - connections.keys())
    if missing:
        raise ValueError(f"Missing service connections: {', '.join(missing)}")
    scenarios = stage_scenarios(output)
    (output / "resources").mkdir(exist_ok=True)
    shutil.copyfile(template, output / "resources" / "osago_policy.docx")
    shutil.copytree(HERE / "mappings", output / "mappings", dirs_exist_ok=True)
    plugins = {
        name: stage_plugin(output, name)
        for name in sorted({operation["plugin"] for operation in catalog.values()})
    }
    queues = {f"{name}-policy-queue": f"{prefix}-{name}" for name in SCENARIOS}
    releases = {}
    for name, scenario in scenarios.items():
        bindings = {alias: f"{alias}@1" for alias in scenario["activities"]}
        operations = {ref: catalog[ref] for ref in bindings.values()}
        release = {
            "task-queue": queues[f"{name}-policy-queue"],
            "scenario": f"scenarios/{name}-policy.yaml",
            "queue-overrides": queues,
            "plugins": [plugins[key] for key in sorted({operation["plugin"] for operation in operations.values()})],
            "bindings": bindings,
            "catalog": operations,
            "connections": {key: connections[key] for key in sorted({
                operation["connection"] for operation in operations.values() if "connection" in operation
            })},
            "schemas": schemas,
        }
        if name == "create":
            release["start-context-schema"] = "CreatePolicyInput@1"
        releases[name] = write_manifest(output, name, release)
    return releases


def package(
    output: Path, base_url: str, prefix: str, *, separate_draft_activity: bool = False,
    legacy_connections: dict | None = None,
):
    fixture = legacy_connections is None
    if fixture:
        connections = {"fixture": {"base-url": base_url}}
    else:
        if separate_draft_activity:
            raise ValueError("the separate draft Activity is for the fixture profile")
        missing = set(HTTP_CONNECTIONS.values()) - legacy_connections.keys()
        if missing:
            raise ValueError(f"Missing HTTP connections: {', '.join(sorted(missing))}")
        connections = legacy_connections
    output = output.resolve()
    plugin = stage_plugin(output, "activity-http")
    queues = {f"{name}-policy-queue": f"{prefix}-{name}" for name in SCENARIOS}
    scenarios = stage_scenarios(output)
    activity_queues = {}
    if not fixture:
        activity_queues = {
            alias: f"{name}-policy-queue"
            for name, scenario in scenarios.items()
            for alias in scenario["activities"]
            if alias not in HTTP_CONNECTIONS
        }

    releases = {}
    for name, scenario in scenarios.items():
        scenario_name = f"{name}-policy.yaml"
        bindings = {}
        catalog = {}
        for alias, activity in scenario["activities"].items():
            if alias in activity_queues:
                continue
            operation = f"{alias}@1"
            bindings[alias] = operation
            definition = {
                "plugin": "activity-http",
                "kind": "http",
                "connection": "fixture" if fixture else HTTP_CONNECTIONS[alias],
            }
            if not fixture:
                definition["request-timeout-seconds"] = 30
            if alias in RESULT_FIELDS:
                definition["result-key"] = RESULT_FIELDS[alias]
            if "config" not in activity:
                definition.update({
                    "method": "POST",
                    "url": f"/fixture/{alias}",
                    "data": {"policy_id": "ctx.policy_id", "data": "ctx.data"},
                })
            catalog[operation] = definition
        release = {
            "task-queue": queues[f"{name}-policy-queue"],
            "scenario": f"scenarios/{scenario_name}",
            "queue-overrides": queues,
            "plugins": [plugin] if bindings else [],
            "bindings": bindings,
            "catalog": catalog,
            "connections": connections,
        }
        if activity_queues:
            release["activity-queue-overrides"] = activity_queues
        if separate_draft_activity and name == "create":
            queue = f"{prefix}-draft-activity"
            operation = bindings.pop("GetDraft")
            draft = {
                "task-queue": queue,
                "plugins": [plugin],
                "bindings": {"GetDraft": operation},
                "catalog": {operation: catalog.pop(operation)},
                "connections": connections,
            }
            release["activity-queue-overrides"] = {"GetDraft": queue}
            releases["draft-activity"] = write_manifest(output, "draft-activity", draft)

        releases[name] = write_manifest(output, name, release)

    return releases


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--base-url", default="http://127.0.0.1:8091")
    parser.add_argument("--queue-prefix")
    profiles = parser.add_mutually_exclusive_group()
    profiles.add_argument(
        "--legacy-connections", type=Path,
        help="use the existing Python queues for domain Activities",
    )
    profiles.add_argument(
        "--service-connections", type=Path,
        help="execute all Activities in Java using the supplied services",
    )
    parser.add_argument("--template", type=Path, help="DOCX template used with --service-connections")
    options = parser.parse_args()
    connection_path = options.service_connections or options.legacy_connections
    connections = None
    if connection_path is not None:
        connections = yaml.safe_load(connection_path.read_text(encoding="utf-8"))
        if not isinstance(connections, dict):
            parser.error("connections YAML must contain a mapping")
    if options.service_connections:
        if not options.template:
            parser.error("--service-connections requires --template")
        releases = package_services(
            options.output or ROOT / "build" / "policy-services",
            connections, options.queue_prefix or "policy-services", options.template,
        )
    else:
        releases = package(
            options.output or ROOT / "build" / "policy-release",
            options.base_url, options.queue_prefix or "policy-demo", legacy_connections=connections,
        )
    for path in releases.values():
        print(path)

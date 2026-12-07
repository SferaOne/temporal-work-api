"""Verify the same policy YAML on Java, Python and mixed worker releases."""

import argparse
import asyncio
import json
import os
import shutil
import sys
import tempfile
import threading
from contextlib import AsyncExitStack
from dataclasses import asdict
from datetime import timedelta
from email.parser import BytesParser
from email.policy import default
from http.server import ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

import yaml
from temporalio.client import Client
from temporalio.service import RPCError

from fixture_service import FixtureHandler, REJECTED_SIGNAL, SIGNAL
from package_release import HERE, ROOT, package, package_services
from services_fixture import FILE_STORAGE_KEY, PDF, ServiceFixtureHandler


CONTEXT = {"draft_id": "draft /1", "policy_id": "policy-1"}
JAVA_JAR = ROOT / "worker" / "build" / "libs"
WORKFLOW_TYPE = "YamlConfiguredWorkflow"


def read_yaml(path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


async def command(args, **kwargs):
    process = await asyncio.create_subprocess_exec(
        *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, **kwargs
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    if process.returncode:
        raise RuntimeError(f"{args} exited with {process.returncode}:\n{stderr.decode()}\n{stdout.decode()}")
    return stdout


async def stop(process):
    if process.returncode is None:
        process.terminate()
        try:
            await asyncio.wait_for(process.wait(), timeout=8)
        except TimeoutError:
            process.kill()
            await process.wait()


async def query_until(handle, step, workers):
    deadline = asyncio.get_running_loop().time() + 20
    while asyncio.get_running_loop().time() < deadline:
        for process, log in workers:
            if process.returncode is not None:
                raise RuntimeError(f"Worker exited ({process.returncode}):\n{log.read_text()}")
        try:
            progress = await handle.query("get_progress", rpc_timeout=timedelta(seconds=2))
            if progress["current_step"] == step:
                return progress
        except RPCError:
            pass
        await asyncio.sleep(0.1)
    desc = await handle.describe()
    raise TimeoutError(f"{handle.id} did not reach {step}: {desc.status}")


def prepare(worker_config, release_path, context):
    from shared.libs.mitemporalapp import MiTemporalWorkflow

    return MiTemporalWorkflow(worker_config)._prepare_input(context, str(release_path.parent / worker_config["scenario"]))


async def start(client, path, workflow_id, context, *, fast_timeout=False):
    manifest = read_yaml(path)
    workflow_input = prepare(manifest, path, context)
    if fast_timeout:
        child = workflow_input.subflows["PaymentPolicyWorkflow"]
        wait = next(step for step in child["steps"] if step.get("type") == "wait")
        assert wait["timeout"] == "360h"
        wait["timeout"] = "1s"
    return await client.start_workflow(
        WORKFLOW_TYPE, workflow_input, id=workflow_id, task_queue=manifest["task-queue"]
    )


async def result(handle):
    return await asyncio.wait_for(handle.result(), timeout=20)


def captured_mail(workflow_result, activity, directory):
    outcome = workflow_result["results"][activity]
    reference = outcome["message_file"]
    path = directory / workflow_result["context"]["run_id"] / reference["id"]
    return BytesParser(policy=default).parsebytes(path.read_bytes())


async def check_policy(client, releases, prefix, workers, java, env, use_java_client, happy_only, artifacts):
    execution = f"{prefix}-paid"
    root = releases["create"]
    if use_java_client:
        payload = root.parent / "context.json"
        payload.write_text(json.dumps(CONTEXT))
        acknowledgement = json.loads(await command([*java, "start", str(root), execution, str(payload)], env=env))
        assert acknowledgement["workflow_id"] == execution and acknowledgement["run_id"]
        parent = client.get_workflow_handle(execution, run_id=acknowledgement["run_id"])
    else:
        parent = await start(client, root, execution, CONTEXT)

    payment_id = f"{execution}_subflow_payment_policy_workflow"
    payment = client.get_workflow_handle(payment_id)
    progress = await query_until(payment, "await_payment_status", workers)
    assert progress["is_waiting"] and progress["active_waiter_signals"] == [["payment_received"]], progress
    assert (await parent.query("get_progress", rpc_timeout=timedelta(seconds=2)))["current_step"] == "payment_policy_workflow"
    await payment.signal("payment_received", SIGNAL)
    paid = await result(parent)
    assert paid["success"] and paid["data"]["payment_workflow_id"] == payment_id, paid
    payment_result = paid["results"]["PaymentPolicyWorkflow"]
    assert payment_result["data"]["result_status"] == "received", payment_result
    assert payment_result["data"]["payment_source"] == "payment_received", payment_result
    assert payment_result["data"]["payment_payload"] == SIGNAL, payment_result
    assert payment_result["wait_results"]["await_payment_status"]["payload"] == SIGNAL, payment_result
    assert paid["results"]["CreatePolicy"] == {"created": True}, paid
    printed = paid["results"]["PrintPolicyWorkflow"]
    assert printed["success"] and printed["data"]["converted_file_name"] == "policy-1.pdf", printed
    assert printed["data"]["checksum"] == "fixture-checksum", printed
    if artifacts:
        mail = captured_mail(payment_result, "SendToEmail", artifacts)
        assert payment_id in mail.get_body().get_content()
        assert "https://pay.example.invalid/link-1" in mail.get_body().get_content()
        mail = captured_mail(printed, "SendEmailNotification", artifacts)
        attachment, = mail.iter_attachments()
        assert attachment.get_filename() == "policy-1.pdf" and attachment.get_payload(decode=True) == PDF
    else:
        assert printed["data"]["message_id"] == "email-policy-1.pdf"
    assert paid["data"]["print_workflow_id"] == f"{execution}_subflow_print_policy_workflow"
    if "draft-activity" in releases:
        expected_queue = read_yaml(releases["draft-activity"])["task-queue"]
        scheduled = [
            event.activity_task_scheduled_event_attributes for event in (await parent.fetch_history()).events
            if event.HasField("activity_task_scheduled_event_attributes")
        ]
        assert scheduled[0].activity_type.name == "GetDraft" and scheduled[0].task_queue.name == expected_queue
    print(f"{prefix}: creation, child signal, payment, and printing", flush=True)

    if happy_only:
        return
    execution = f"{prefix}-rejected"
    parent = await start(client, root, execution, CONTEXT)
    payment = client.get_workflow_handle(f"{execution}_subflow_payment_policy_workflow")
    await query_until(payment, "await_payment_status", workers)
    await payment.signal("payment_received", REJECTED_SIGNAL)
    rejected = await result(parent)
    assert rejected["results"]["PaymentPolicyWorkflow"]["data"]["result_status"] == "rejected", rejected
    assert "CreatePolicy" not in rejected["results"] and "PrintPolicyWorkflow" not in rejected["results"], rejected

    parent = await start(client, root, f"{prefix}-timeout", CONTEXT, fast_timeout=True)
    expired = await result(parent)
    child = expired["results"]["PaymentPolicyWorkflow"]
    assert child["data"]["result_status"] == "timeout", child
    assert child["wait_results"]["await_payment_status"]["source"] == "__timeout__", child
    assert "CreatePolicy" not in expired["results"] and "PrintPolicyWorkflow" not in expired["results"], expired

    bad_print = await start(client, releases["print"], f"{prefix}-print-error", {"policy_id": "bad-upload"})
    failed = await result(bad_print)
    assert not failed["success"], failed
    if artifacts:
        error_mail = captured_mail(failed, "SendErrorEmailNotification", artifacts)
        assert "Error on create invoice" in error_mail.get_body().get_content()
    else:
        assert failed["results"]["SendErrorEmailNotification"]["message_id"] == "email-print-error", failed
    print(f"{prefix}: rejected payment, timer, and print error branch", flush=True)


def add_probes(path):
    release = read_yaml(path)
    release["bindings"].update({"ReadProbe": "ReadProbe@1", "Echo": "Echo@1"})
    for alias in ("ReadProbe", "Echo"):
        release["catalog"][f"{alias}@1"] = {
            "plugin": "activity-http", "kind": "http", "connection": "fixture",
        }
    release["catalog"]["Echo@1"].update({"method": "POST", "url": "/fixture/Echo"})
    path.write_text(yaml.safe_dump(release, sort_keys=False))
    for filename in ("dsl-probe.yaml", "timer-probe.yaml"):
        shutil.copyfile(HERE / filename, path.parent / "scenarios" / filename)
    release["scenario"] = "scenarios/dsl-probe.yaml"
    probe = path.parent / "probe.yaml"
    probe.write_text(yaml.safe_dump(release, sort_keys=False))
    return probe


async def check_extension(client, probe, prefix):
    handle = await start(client, probe, f"{prefix}-extension", {
        **CONTEXT, "channel_id": "vip", "fraud_score": 90, "condition_bits": "1110", "payment_type": "other",
    })
    extension = await result(handle)
    assert not extension["success"], extension  # The child Execution timed out and its on_error ran.
    assert extension["data"] == {
        "file_size": 20_000_000,
        "size_route": "large",
        "vip_route": "vip",
        "mask_route": "fulfilled",
        "fallback_route": "manual",
        "timeout_route": "expired",
    }, extension
    print(f"{prefix}: DSL branches, children, output mapping and HTTP parameter overrides", flush=True)


async def check_profile(client, workdir, base_url, profile, java, python_project, env):
    prefix = f"policy-{profile}-{uuid4().hex[:8]}"
    artifacts = None
    if profile == "services":
        connections = read_yaml(HERE / "service-connections.yaml")
        for connection in connections.values():
            if "base-url" in connection:
                connection["base-url"] = base_url
        connections["file-storage"]["headers-env"] = {"X-API-Key": "POLICY_FILE_STORAGE_API_KEY"}
        template = python_project / "service/template/osago_policy.docx"
        releases = package_services(workdir, connections, prefix, template)
        artifacts = workdir / "artifacts"
        env = {**env, "TEMPORAL_ARTIFACT_DIR": str(artifacts), "POLICY_FILE_STORAGE_API_KEY": FILE_STORAGE_KEY}
        try:
            await command([*java, "start", str(releases["create"]), prefix + "-missing-input"], env=env)
        except RuntimeError as error:
            assert "CreatePolicyInput@1" in str(error) and "policy_id" in str(error), error
        else:
            raise AssertionError("start accepted an empty policy context")
    else:
        releases = package(workdir, base_url, prefix, separate_draft_activity=profile == "mixed")
    probe = add_probes(releases["create"]) if profile in {"java", "python"} else None
    workers = []
    async with AsyncExitStack() as cleanup:
        for name, path in releases.items():
            is_python = profile == "python" or (profile == "mixed" and name in {"payment", "draft-activity"})
            if is_python:
                args = [sys.executable, "-m", "shared.libs.mitemporalapp.miportableworker", str(path)]
                if name == "draft-activity":
                    args.append("--activities-only")
            else:
                args = [*java, "worker", str(path)]
            log_path = workdir / f"{name}.log"
            log = cleanup.enter_context(log_path.open("w"))
            process = await asyncio.create_subprocess_exec(
                *args, env=env, cwd=python_project if is_python else ROOT, stdout=log, stderr=log
            )
            workers.append((process, log_path))
            cleanup.push_async_callback(stop, process)
        try:
            await check_policy(client, releases, prefix, workers, java, env,
                               profile != "python", profile == "mixed", artifacts)
            if probe is not None:
                await check_extension(client, probe, prefix)
        except Exception:
            for _, path in workers:
                if path.stat().st_size:
                    print(f"--- {path.name} ---\n{path.read_text()[-8000:]}", file=sys.stderr)
            raise


async def verify(options, workdir):
    sys.path.insert(0, str(options.python_project))
    jar, = sorted(path for path in JAVA_JAR.glob("worker-*.jar")
                  if not path.name.startswith("worker-service-") and not path.name.endswith("-plain.jar"))
    java = [options.java, "-jar", str(jar)]
    env = {**os.environ, "TEMPORAL_ADDRESS": options.address, "TEMPORAL_NAMESPACE": options.namespace}
    client = await Client.connect(options.address, namespace=options.namespace)
    for name in ("create", "payment", "print"):
        filename = f"{name}-policy.yaml"
        scenario = HERE / filename
        py_input = prepare({"scenario": filename}, scenario, {})
        java_input = json.loads(await command([*java, "compile", str(scenario)], env=env))
        assert asdict(py_input) == java_input, name
    print("Java and Python compiled all three YAML files to equal WorkflowInput objects", flush=True)

    for profile in options.profile or ["java", "python", "mixed", "services"]:
        handler = ServiceFixtureHandler if profile == "services" else FixtureHandler
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base_url = f"http://127.0.0.1:{server.server_port}"
                await check_profile(client, workdir / profile, base_url, profile, java, options.python_project, env)
            finally:
                server.shutdown()
                thread.join()



if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python-project", required=True, type=lambda value: Path(value).resolve())
    parser.add_argument("--address", default=os.getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233"))
    parser.add_argument("--namespace", default=os.getenv("TEMPORAL_NAMESPACE", "default"))
    parser.add_argument("--java", default="java")
    parser.add_argument("--profile", choices=("java", "python", "mixed", "services"), action="append")
    options = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="policy-workflow-") as directory:
        asyncio.run(verify(options, Path(directory)))

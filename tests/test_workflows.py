import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

from aiohttp import FormData, web
import pytest

import api
from api import (
    SIMPLE_API_JOB_KEY,
    WORKFLOW_JOB_EVENTS_PATH,
    WORKFLOW_LIST_PATH,
    WORKFLOW_QUEUE_JOB_PATH,
    WORKFLOW_QUEUE_PATH,
    WORKFLOW_QUEUE_PAUSE_PATH,
    WORKFLOW_QUEUE_RESUME_PATH,
    WORKFLOW_QUEUE_RUN_PATH,
    WORKFLOW_RUN_PATH,
    load_workflow_catalog,
    register_routes,
)


class FakeNodeReplaceManager:
    def __init__(self) -> None:
        self.prompts = []

    def apply_replacements(self, prompt) -> None:
        self.prompts.append(prompt)


class FakePromptQueue:
    def __init__(self) -> None:
        self.items = []
        self.running = []
        self.history = {}

    def put(self, item) -> None:
        self.items.append(item)

    def get_current_queue_volatile(self):
        return self.running, list(self.items)

    def get_history(self, prompt_id=None):
        if prompt_id is None:
            return dict(self.history)
        if prompt_id in self.history:
            return {prompt_id: self.history[prompt_id]}
        return {}


class FakePromptServer:
    def __init__(self) -> None:
        self.number = 7
        self.node_replace_manager = FakeNodeReplaceManager()
        self.prompt_queue = FakePromptQueue()
        self.prompt_handler = lambda data: data
        self.sent = []

    def trigger_on_prompt(self, data):
        return self.prompt_handler(data)

    async def send(self, event, data, sid=None):
        self.sent.append((event, data, sid))


def write_workflow(
    directory: Path,
    name: str = "example",
    *,
    prompt=None,
    metadata=None,
) -> Path:
    prompt = prompt or {
        "1": {
            "inputs": {"value": "default"},
            "class_type": "PrimitiveString",
            "_meta": {"title": "[API]Prompt"},
        },
        "2": {
            "inputs": {"value": "output"},
            "class_type": "PrimitiveString",
            "_meta": {"title": "[API]FilePath"},
        },
    }
    metadata = metadata or {
        "description": f"Description for {name}",
        "parameters": {
            "Prompt": "Generation prompt",
            "FilePath": "Output prefix",
        },
    }
    path = directory / f"{name}.json"
    path.write_text(json.dumps(prompt), encoding="utf-8")
    (directory / f"{name}.metadata.json").write_text(
        json.dumps(metadata), encoding="utf-8"
    )
    return path


def create_app(
    workflow_directory: Path,
    server=None,
    validator=None,
    *,
    client_max_size: int = 1024**2,
) -> web.Application:
    routes = web.RouteTableDef()
    register_routes(
        routes,
        lambda: "/unused-input",
        lambda: "/unused-output",
        lambda directory, target: True,
        server,
        workflow_directory,
        validator,
    )
    application = web.Application(client_max_size=client_max_size)
    application.add_routes(routes)
    return application


def workflow_form(body: dict, *files: tuple[str, bytes]) -> FormData:
    form = FormData()
    form.add_field("request", json.dumps(body), content_type="application/json")
    for filename, contents in files:
        form.add_field("file", contents, filename=filename)
    return form


async def queue_example(client) -> dict:
    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": "hello", "FilePath": "output"},
        },
    )
    assert response.status == 200
    return await response.json()


async def enqueue_example(client, prompt: str = "hello") -> dict:
    response = await client.post(
        WORKFLOW_QUEUE_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": prompt, "FilePath": "output"},
        },
    )
    assert response.status == 201
    return await response.json()


async def wait_until(predicate) -> None:
    for _ in range(100):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("Condition was not met")


async def read_sse_record(response) -> tuple[str, dict | str]:
    lines = []
    while True:
        line = await response.content.readline()
        if line in (b"", b"\n"):
            break
        lines.append(line.decode().rstrip("\n"))

    if lines and lines[0].startswith(":"):
        return "comment", lines[0][1:].strip()

    event = next(
        line.removeprefix("event: ")
        for line in lines
        if line.startswith("event: ")
    )
    data = next(
        line.removeprefix("data: ")
        for line in lines
        if line.startswith("data: ")
    )
    return event, json.loads(data)


async def successful_validator(prompt_id, prompt, partial_execution_targets):
    return True, None, ["2"], {}


async def test_list_workflows_returns_sorted_described_catalog(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path, "zeta")
    write_workflow(tmp_path, "alpha")
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.get(WORKFLOW_LIST_PATH)

    assert response.status == 200
    payload = await response.json()
    assert [workflow["name"] for workflow in payload["workflows"]] == [
        "alpha",
        "zeta",
    ]
    assert payload["workflows"][0] == {
        "name": "alpha",
        "description": "Description for alpha",
        "parameters": [
            {
                "name": "Prompt",
                "description": "Generation prompt",
                "required": True,
            },
            {
                "name": "FilePath",
                "description": "Output prefix",
                "required": True,
            },
        ],
    }


async def test_list_workflows_accepts_empty_directory(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.get(WORKFLOW_LIST_PATH)

    assert response.status == 200
    assert await response.json() == {"workflows": []}


async def test_run_injects_parameters_and_queues_fresh_prompt(
    aiohttp_client, tmp_path: Path
) -> None:
    workflow_path = write_workflow(tmp_path)
    original_contents = workflow_path.read_text(encoding="utf-8")
    server = FakePromptServer()
    validated = []

    async def validator(prompt_id, prompt, partial_execution_targets):
        validated.append((prompt_id, prompt, partial_execution_targets))
        return True, None, ["2"], {"1": {"warning": "example"}}

    client = await aiohttp_client(create_app(tmp_path, server, validator))

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": "new prompt", "FilePath": "album/image"},
        },
        headers={"Comfy-Usage-Source": "simple-api-test"},
    )

    assert response.status == 200
    receipt = await response.json()
    assert receipt["number"] == 7
    assert receipt["node_errors"] == {"1": {"warning": "example"}}
    assert isinstance(receipt["prompt_id"], str)
    assert receipt["urls"] == {
        "status": f"/api/jobs/{receipt['prompt_id']}",
        "events": (
            f"/simple-api/workflow/jobs/{receipt['prompt_id']}/events"
        ),
    }
    assert server.number == 8
    assert len(server.prompt_queue.items) == 1
    queued = server.prompt_queue.items[0]
    assert queued[0] == 7
    assert queued[1] == receipt["prompt_id"]
    assert queued[2]["1"]["inputs"]["value"] == "new prompt"
    assert queued[2]["2"]["inputs"]["value"] == "album/image"
    assert queued[3]["comfy_usage_source"] == "simple-api-test"
    assert isinstance(queued[3]["client_id"], str)
    assert queued[3]["client_id"]
    assert queued[3][SIMPLE_API_JOB_KEY] is True
    assert isinstance(queued[3]["create_time"], int)
    assert queued[4] == ["2"]
    assert queued[5] == {}
    assert validated[0][2] is None
    assert server.node_replace_manager.prompts == [queued[2]]
    assert workflow_path.read_text(encoding="utf-8") == original_contents


async def test_enqueue_prepares_workflow_without_submitting_to_comfyui(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    validated = []

    async def validator(prompt_id, prompt, partial_execution_targets):
        validated.append((prompt_id, prompt, partial_execution_targets))
        return True, None, ["2"], {}

    client = await aiohttp_client(create_app(tmp_path, server, validator))

    receipt = await enqueue_example(client, "prepared prompt")

    assert receipt == {
        "job_id": receipt["job_id"],
        "workflow": "example",
        "status": "queued",
        "urls": {
            "status": f"/api/jobs/{receipt['job_id']}",
            "events": WORKFLOW_JOB_EVENTS_PATH.format(
                prompt_id=receipt["job_id"]
            ),
        },
    }
    assert server.prompt_queue.items == []
    assert validated == []
    assert server.number == 8

    response = await client.get(WORKFLOW_QUEUE_PATH)
    assert await response.json() == {
        "dispatcher_status": "stopped",
        "jobs": [
            {
                **receipt,
                "queue_position": 1,
            }
        ],
    }

    events = await client.get(receipt["urls"]["events"])
    assert await read_sse_record(events) == (
        "status",
        {
            "prompt_id": receipt["job_id"],
            "status": "queued",
            "queue_position": 1,
        },
    )
    events.close()


async def test_dispatcher_validates_dependent_job_after_predecessor_finishes(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    asset_created = False
    validated_prompts = []

    async def validator(prompt_id, prompt, partial_execution_targets):
        value = prompt["1"]["inputs"]["value"]
        validated_prompts.append(value)
        if value == "consumer" and not asset_created:
            return False, {"type": "missing_asset"}, [], {"1": {"errors": []}}
        return True, None, ["2"], {}

    client = await aiohttp_client(create_app(tmp_path, server, validator))
    producer = await enqueue_example(client, "producer")
    consumer = await enqueue_example(client, "consumer")

    assert validated_prompts == []
    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)
    assert server.prompt_queue.items[0][1] == producer["job_id"]
    assert validated_prompts == ["producer"]

    asset_created = True
    await server.send("execution_success", {"prompt_id": producer["job_id"]})
    await wait_until(lambda: len(server.prompt_queue.items) == 2)
    assert server.prompt_queue.items[1][1] == consumer["job_id"]
    assert validated_prompts == ["producer", "consumer"]
    await server.send("execution_success", {"prompt_id": consumer["job_id"]})


async def test_dispatcher_records_validation_failure_and_continues(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    validation_error = {"type": "prompt_outputs_failed_validation"}
    node_errors = {"1": {"errors": [{"type": "custom_validation_failed"}]}}

    async def validator(prompt_id, prompt, partial_execution_targets):
        if prompt["1"]["inputs"]["value"] == "invalid":
            return False, validation_error, [], node_errors
        return True, None, ["2"], {}

    client = await aiohttp_client(create_app(tmp_path, server, validator))
    failed = await enqueue_example(client, "invalid")
    submitted = await enqueue_example(client, "valid")

    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)
    assert server.prompt_queue.items[0][1] == submitted["job_id"]

    response = await client.get(WORKFLOW_QUEUE_PATH)
    jobs = (await response.json())["jobs"]
    assert jobs[0]["job_id"] == failed["job_id"]
    assert jobs[0]["status"] == "failed"
    assert jobs[0]["error"] == validation_error
    assert jobs[0]["node_errors"] == node_errors
    assert jobs[1]["status"] == "submitted"
    await server.send("execution_success", {"prompt_id": submitted["job_id"]})


async def test_dispatcher_submits_fifo_one_at_a_time_and_stays_active(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    first = await enqueue_example(client, "first")
    second = await enqueue_example(client, "second")

    response = await client.post(WORKFLOW_QUEUE_RUN_PATH)
    assert await response.json() == {"dispatcher_status": "running"}
    await wait_until(lambda: len(server.prompt_queue.items) == 1)
    assert server.prompt_queue.items[0][1] == first["job_id"]

    await server.send("execution_success", {"prompt_id": first["job_id"]})
    await wait_until(lambda: len(server.prompt_queue.items) == 2)
    assert server.prompt_queue.items[1][1] == second["job_id"]
    await server.send("execution_success", {"prompt_id": second["job_id"]})
    await wait_until(
        lambda: server._simple_api_event_broker.states[second["job_id"]].status
        == "succeeded"
    )

    third = await enqueue_example(client, "third")
    await wait_until(lambda: len(server.prompt_queue.items) == 3)
    assert server.prompt_queue.items[2][1] == third["job_id"]

    listing = await client.get(WORKFLOW_QUEUE_PATH)
    payload = await listing.json()
    assert payload["dispatcher_status"] == "running"
    assert [job["status"] for job in payload["jobs"]] == [
        "submitted",
        "submitted",
        "submitted",
    ]
    await server.send("execution_success", {"prompt_id": third["job_id"]})


@pytest.mark.parametrize(
    "terminal_event", ["execution_error", "execution_interrupted"]
)
async def test_dispatcher_continues_after_terminal_failure(
    aiohttp_client, tmp_path: Path, terminal_event: str
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    first = await enqueue_example(client, "first")
    second = await enqueue_example(client, "second")
    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)

    await server.send(terminal_event, {"prompt_id": first["job_id"]})

    await wait_until(lambda: len(server.prompt_queue.items) == 2)
    assert server.prompt_queue.items[1][1] == second["job_id"]
    await server.send("execution_success", {"prompt_id": second["job_id"]})


async def test_dispatcher_continues_when_native_pending_job_is_removed(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    first = await enqueue_example(client, "first")
    second = await enqueue_example(client, "second")
    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)

    server.prompt_queue.items.pop()
    await server.send("status", {})

    await wait_until(lambda: len(server.prompt_queue.items) == 1)
    assert server.prompt_queue.items[0][1] == second["job_id"]
    assert (
        server._simple_api_event_broker.states[first["job_id"]].status
        == "canceled"
    )
    await server.send("execution_success", {"prompt_id": second["job_id"]})


async def test_dispatcher_pause_and_resume_do_not_interrupt_submitted_job(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    first = await enqueue_example(client, "first")
    second = await enqueue_example(client, "second")
    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)

    response = await client.post(WORKFLOW_QUEUE_PAUSE_PATH)
    assert await response.json() == {"dispatcher_status": "paused"}
    await server.send("execution_success", {"prompt_id": first["job_id"]})
    await asyncio.sleep(0.02)
    assert len(server.prompt_queue.items) == 1

    response = await client.post(WORKFLOW_QUEUE_RESUME_PATH)
    assert await response.json() == {"dispatcher_status": "running"}
    await wait_until(lambda: len(server.prompt_queue.items) == 2)
    assert server.prompt_queue.items[1][1] == second["job_id"]
    await server.send("execution_success", {"prompt_id": second["job_id"]})


async def test_delete_only_removes_locally_queued_workflows(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    first = await enqueue_example(client, "first")
    second = await enqueue_example(client, "second")

    response = await client.delete(
        WORKFLOW_QUEUE_JOB_PATH.format(job_id=first["job_id"])
    )
    assert response.status == 204
    listing = await client.get(WORKFLOW_QUEUE_PATH)
    assert (await listing.json())["jobs"][0]["queue_position"] == 1

    events = await client.get(first["urls"]["events"])
    assert await read_sse_record(events) == (
        "status",
        {
            "prompt_id": first["job_id"],
            "status": "canceled",
            "queue_position": None,
        },
    )
    assert await events.content.read() == b""

    missing = await client.delete(
        WORKFLOW_QUEUE_JOB_PATH.format(job_id="unknown")
    )
    assert missing.status == 404

    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)
    conflict = await client.delete(
        WORKFLOW_QUEUE_JOB_PATH.format(job_id=second["job_id"])
    )
    assert conflict.status == 409
    assert await conflict.json() == {"error": "Workflow is no longer removable"}
    await server.send("execution_success", {"prompt_id": second["job_id"]})


async def test_delete_queue_clears_all_records_and_stops_dispatcher(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()

    async def validator(prompt_id, prompt, partial_execution_targets):
        if prompt["1"]["inputs"]["value"] == "invalid":
            return False, {"type": "invalid_prompt"}, [], {}
        return True, None, ["2"], {}

    client = await aiohttp_client(create_app(tmp_path, server, validator))
    await enqueue_example(client, "invalid")
    submitted = await enqueue_example(client, "submitted")
    pending = await enqueue_example(client, "pending")
    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)

    response = await client.delete(WORKFLOW_QUEUE_PATH)

    assert response.status == 204
    assert len(server.prompt_queue.items) == 1
    assert server.prompt_queue.items[0][1] == submitted["job_id"]
    listing = await client.get(WORKFLOW_QUEUE_PATH)
    assert await listing.json() == {
        "dispatcher_status": "stopped",
        "jobs": [],
    }

    events = await client.get(pending["urls"]["events"])
    assert await read_sse_record(events) == (
        "status",
        {
            "prompt_id": pending["job_id"],
            "status": "canceled",
            "queue_position": None,
        },
    )
    assert await events.content.read() == b""

    repeated = await client.delete(WORKFLOW_QUEUE_PATH)
    assert repeated.status == 204
    await server.send("execution_success", {"prompt_id": submitted["job_id"]})


async def test_delete_queue_prevents_submission_after_validation_started(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    validation_started = asyncio.Event()
    release_validation = asyncio.Event()

    async def validator(prompt_id, prompt, partial_execution_targets):
        validation_started.set()
        await release_validation.wait()
        return True, None, ["2"], {}

    client = await aiohttp_client(create_app(tmp_path, server, validator))
    pending = await enqueue_example(client)
    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await asyncio.wait_for(validation_started.wait(), timeout=1)

    response = await client.delete(WORKFLOW_QUEUE_PATH)
    release_validation.set()
    await asyncio.sleep(0.02)

    assert response.status == 204
    assert server.prompt_queue.items == []
    assert (
        server._simple_api_event_broker.states[pending["job_id"]].status
        == "canceled"
    )


async def test_dispatcher_retains_failure_and_continues(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    original_put = server.prompt_queue.put
    attempts = 0

    def fail_once(item):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("private submission failure")
        original_put(item)

    server.prompt_queue.put = fail_once
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    first = await enqueue_example(client, "first")
    second = await enqueue_example(client, "second")

    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)
    assert server.prompt_queue.items[0][1] == second["job_id"]

    listing = await client.get(WORKFLOW_QUEUE_PATH)
    jobs = (await listing.json())["jobs"]
    assert jobs[0]["job_id"] == first["job_id"]
    assert jobs[0]["status"] == "failed"
    assert jobs[0]["error"] == "Failed to submit workflow"
    assert jobs[1]["status"] == "submitted"
    await server.send("execution_success", {"prompt_id": second["job_id"]})


async def test_optional_parameter_is_listed_and_removed_when_omitted(
    aiohttp_client, tmp_path: Path
) -> None:
    prompt = {
        "1": {
            "inputs": {"image": "default.png"},
            "class_type": "LoadImage",
            "_meta": {"title": "[API]ImageRef"},
        },
        "2": {
            "inputs": {"value": "output"},
            "class_type": "PrimitiveString",
            "_meta": {"title": "[API]FilePath"},
        },
        "3": {
            "inputs": {
                "text": ["1", 0],
                "filename_prefix": ["2", 0],
                "literal": "preserved",
            },
            "class_type": "Consumer",
        },
        "4": {
            "inputs": {"other_prompt_link": ["1", 1]},
            "class_type": "OtherConsumer",
        },
    }
    metadata = {
        "description": "Optional reference image example",
        "parameters": {
            "ImageRef": {
                "description": "Reference image",
                "optional": True,
            },
            "FilePath": "Output prefix",
        },
    }
    workflow_path = write_workflow(
        tmp_path, prompt=prompt, metadata=metadata
    )
    original_contents = workflow_path.read_text(encoding="utf-8")
    server = FakePromptServer()
    validated = []

    async def validator(prompt_id, queued_prompt, partial_execution_targets):
        validated.append(queued_prompt)
        return True, None, ["3"], {}

    client = await aiohttp_client(create_app(tmp_path, server, validator))

    list_response = await client.get(WORKFLOW_LIST_PATH)
    assert list_response.status == 200
    listed_parameters = (await list_response.json())["workflows"][0]["parameters"]
    assert listed_parameters == [
        {
            "name": "ImageRef",
            "description": "Reference image",
            "required": False,
        },
        {
            "name": "FilePath",
            "description": "Output prefix",
            "required": True,
        },
    ]

    invalid_response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Extra": True},
        },
    )
    assert invalid_response.status == 400
    assert await invalid_response.json() == {
        "error": "Workflow parameters do not match",
        "missing_parameters": ["FilePath"],
        "unknown_parameters": ["Extra"],
    }

    omitted_response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"FilePath": "without-prompt"},
        },
    )
    assert omitted_response.status == 200
    omitted_prompt = validated[0]
    assert "1" not in omitted_prompt
    assert omitted_prompt["2"]["inputs"]["value"] == "without-prompt"
    assert omitted_prompt["3"]["inputs"] == {
        "filename_prefix": ["2", 0],
        "literal": "preserved",
    }
    assert omitted_prompt["4"]["inputs"] == {}

    supplied_response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"ImageRef": None, "FilePath": "with-prompt"},
        },
    )
    assert supplied_response.status == 200
    supplied_prompt = validated[1]
    assert supplied_prompt["1"]["inputs"]["image"] is None
    assert supplied_prompt["3"]["inputs"]["text"] == ["1", 0]
    assert supplied_prompt["4"]["inputs"]["other_prompt_link"] == ["1", 1]
    assert workflow_path.read_text(encoding="utf-8") == original_contents


async def test_optional_parameters_resolve_random_and_default_values(
    aiohttp_client, tmp_path: Path, monkeypatch
) -> None:
    prompt = {
        "1": {
            "inputs": {"value": 1},
            "class_type": "PrimitiveInt",
            "_meta": {"title": "[API]Seed"},
        },
        "2": {
            "inputs": {"value": "original"},
            "class_type": "PrimitiveString",
            "_meta": {"title": "[API]Style"},
        },
        "3": {
            "inputs": {"image": "default.png"},
            "class_type": "LoadImage",
            "_meta": {"title": "[API]ImageRef"},
        },
        "4": {
            "inputs": {"value": "output"},
            "class_type": "PrimitiveString",
            "_meta": {"title": "[API]FilePath"},
        },
        "5": {
            "inputs": {
                "seed": ["1", 0],
                "style": ["2", 0],
                "image": ["3", 0],
                "output": ["4", 0],
            },
            "class_type": "Consumer",
        },
    }
    metadata = {
        "description": "Optional value resolution",
        "parameters": {
            "Seed": {
                "description": "Generation seed",
                "optional": True,
                "random": True,
            },
            "Style": {
                "description": "Generation style",
                "optional": True,
                "default": "cinematic",
            },
            "ImageRef": {
                "description": "Reference image",
                "optional": True,
            },
            "FilePath": "Output prefix",
        },
    }
    workflow_path = write_workflow(tmp_path, prompt=prompt, metadata=metadata)
    original_contents = workflow_path.read_text(encoding="utf-8")
    server = FakePromptServer()
    generated_bits = []

    def random_bits(bits):
        generated_bits.append(bits)
        return 123456789

    monkeypatch.setattr(api.secrets, "randbits", random_bits)
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )

    list_response = await client.get(WORKFLOW_LIST_PATH)
    assert list_response.status == 200
    parameters = (await list_response.json())["workflows"][0]["parameters"]
    assert parameters[:3] == [
        {
            "name": "Seed",
            "description": "Generation seed",
            "required": False,
            "random": True,
        },
        {
            "name": "Style",
            "description": "Generation style",
            "required": False,
            "default": "cinematic",
        },
        {
            "name": "ImageRef",
            "description": "Reference image",
            "required": False,
        },
    ]

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={"workflow": "example", "parameters": {"FilePath": "result"}},
    )

    assert response.status == 200
    queued_prompt = server.prompt_queue.items[0][2]
    assert generated_bits == [63]
    assert queued_prompt["1"]["inputs"]["value"] == 123456789
    assert queued_prompt["2"]["inputs"]["value"] == "cinematic"
    assert "3" not in queued_prompt
    assert queued_prompt["5"]["inputs"] == {
        "seed": ["1", 0],
        "style": ["2", 0],
        "output": ["4", 0],
    }
    assert workflow_path.read_text(encoding="utf-8") == original_contents


async def test_supplied_value_bypasses_random_and_default(
    aiohttp_client, tmp_path: Path, monkeypatch
) -> None:
    prompt = {
        "1": {
            "inputs": {"value": 1},
            "class_type": "PrimitiveInt",
            "_meta": {"title": "[API]Seed"},
        },
        "2": {
            "inputs": {"value": "original"},
            "class_type": "PrimitiveString",
            "_meta": {"title": "[API]Style"},
        },
    }
    metadata = {
        "description": "Submitted value precedence",
        "parameters": {
            "Seed": {
                "description": "Generation seed",
                "optional": True,
                "random": True,
                "default": 7,
            },
            "Style": {
                "description": "Generation style",
                "optional": True,
                "default": "cinematic",
            },
        },
    }
    write_workflow(tmp_path, prompt=prompt, metadata=metadata)
    server = FakePromptServer()

    def fail_random_bits(bits):
        raise AssertionError(f"randbits unexpectedly called with {bits}")

    monkeypatch.setattr(api.secrets, "randbits", fail_random_bits)
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Seed": 42, "Style": None},
        },
    )

    assert response.status == 200
    queued_prompt = server.prompt_queue.items[0][2]
    assert queued_prompt["1"]["inputs"]["value"] == 42
    assert queued_prompt["2"]["inputs"]["value"] is None


@pytest.mark.parametrize(
    ("body", "expected_error"),
    [
        ([], "JSON request must be an object"),
        ({"parameters": {}}, "Workflow name is required"),
        ({"workflow": 3, "parameters": {}}, "Workflow name is required"),
        ({"workflow": "example"}, "Workflow parameters must be an object"),
        (
            {"workflow": "example", "parameters": []},
            "Workflow parameters must be an object",
        ),
    ],
)
async def test_run_rejects_invalid_request_shapes(
    aiohttp_client, tmp_path: Path, body, expected_error: str
) -> None:
    write_workflow(tmp_path)
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.post(WORKFLOW_RUN_PATH, json=body)

    assert response.status == 400
    assert await response.json() == {"error": expected_error}


async def test_run_rejects_malformed_json(aiohttp_client, tmp_path: Path) -> None:
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.post(
        WORKFLOW_RUN_PATH,
        data=b"not json",
        headers={"Content-Type": "application/json"},
    )

    assert response.status == 400
    assert await response.json() == {"error": "Invalid JSON request"}


async def test_run_resolves_multiple_attached_text_files(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    form = workflow_form(
        {
            "workflow": "example",
            "parameters": {
                "Prompt": {"$text_file": "prompt.MD"},
                "FilePath": {"$text_file": "path.txt"},
            },
        },
        ("prompt.MD", "A long prompt\nwith two lines".encode()),
        ("path.txt", b"outputs/result"),
    )

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 200
    queued_prompt = server.prompt_queue.items[0][2]
    assert queued_prompt["1"]["inputs"]["value"] == "A long prompt\nwith two lines"
    assert queued_prompt["2"]["inputs"]["value"] == "outputs/result"


async def test_queue_keeps_resolved_attachment_after_request(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    form = workflow_form(
        {
            "workflow": "example",
            "parameters": {
                "Prompt": {"$text_file": "prompt.txt"},
                "FilePath": "output",
            },
        },
        ("prompt.txt", b"queued attachment contents"),
    )

    response = await client.post(WORKFLOW_QUEUE_PATH, data=form)
    await client.post(WORKFLOW_QUEUE_RUN_PATH)
    await wait_until(lambda: len(server.prompt_queue.items) == 1)

    assert response.status == 201
    assert (
        server.prompt_queue.items[0][2]["1"]["inputs"]["value"]
        == "queued attachment contents"
    )


async def test_json_filename_string_remains_literal(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": "prompt.md", "FilePath": "output"},
        },
    )

    assert response.status == 200
    assert server.prompt_queue.items[0][2]["1"]["inputs"]["value"] == "prompt.md"


async def test_nested_text_file_marker_remains_unchanged(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    value = {"nested": {"$text_file": "prompt.md"}}

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": value, "FilePath": "output"},
        },
    )

    assert response.status == 200
    assert server.prompt_queue.items[0][2]["1"]["inputs"]["value"] == value


async def test_run_rejects_malformed_multipart_request(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.post(
        WORKFLOW_RUN_PATH,
        data=b"not multipart",
        headers={"Content-Type": "multipart/form-data"},
    )

    assert response.status == 400
    assert await response.json() == {"error": "Invalid multipart request"}


async def test_run_rejects_invalid_multipart_request_json(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("request", "not json", content_type="application/json")
    form.add_field("file", b"prompt", filename="prompt.txt")

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {"error": "Invalid JSON request"}


async def test_run_requires_multipart_request_field(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("file", b"prompt", filename="prompt.txt")

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {
        "error": "Multipart request field 'request' is required"
    }


async def test_run_rejects_repeated_multipart_request_field(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("request", "{}", content_type="application/json")
    form.add_field("request", "{}", content_type="application/json")
    form.add_field("file", b"prompt", filename="prompt.txt")

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {
        "error": "Multipart request field 'request' must not be repeated"
    }


async def test_run_requires_multipart_file_field(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("request", "{}", content_type="application/json")

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {
        "error": "Multipart file field 'file' is required"
    }


@pytest.mark.parametrize(
    ("filename", "contents", "expected_error"),
    [
        ("prompt.json", b"text", "Unsupported attached text file: prompt.json"),
        (
            "prompt.txt",
            b"\xff",
            "Attached text file is not valid UTF-8: prompt.txt",
        ),
    ],
)
async def test_run_rejects_invalid_text_attachment(
    aiohttp_client,
    tmp_path: Path,
    filename: str,
    contents: bytes,
    expected_error: str,
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = workflow_form({}, (filename, contents))

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {"error": expected_error}


async def test_run_rejects_duplicate_attached_text_filename(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = workflow_form({}, ("prompt.md", b"first"), ("prompt.md", b"second"))

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {
        "error": "Duplicate attached text filename: prompt.md"
    }


async def test_run_rejects_missing_attached_text_reference(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    client = await aiohttp_client(create_app(tmp_path))
    form = workflow_form(
        {
            "workflow": "example",
            "parameters": {
                "Prompt": {"$text_file": "missing.md"},
                "FilePath": "output",
            },
        },
        ("other.md", b"other"),
    )

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {
        "error": "Attached text file not found: missing.md"
    }


async def test_run_rejects_invalid_attached_text_reference(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    client = await aiohttp_client(create_app(tmp_path))
    form = workflow_form(
        {
            "workflow": "example",
            "parameters": {
                "Prompt": {"$text_file": 3},
                "FilePath": "output",
            },
        },
        ("prompt.md", b"prompt"),
    )

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {
        "error": "Text file reference must contain a filename"
    }


async def test_run_honors_size_limit_for_multipart_request(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path, client_max_size=5))
    form = workflow_form({}, ("prompt.txt", b"123456"))

    response = await client.post(WORKFLOW_RUN_PATH, data=form)

    assert response.status == 413


async def test_run_rejects_unknown_workflow(aiohttp_client, tmp_path: Path) -> None:
    write_workflow(tmp_path)
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={"workflow": "../example", "parameters": {}},
    )

    assert response.status == 404
    assert await response.json() == {"error": "Workflow not found"}


async def test_run_requires_exact_parameter_set(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": "hello", "Extra": True},
        },
    )

    assert response.status == 400
    assert await response.json() == {
        "error": "Workflow parameters do not match",
        "missing_parameters": ["FilePath"],
        "unknown_parameters": ["Extra"],
    }


async def test_run_preserves_comfyui_validation_failure(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()

    async def invalid_validator(prompt_id, prompt, partial_execution_targets):
        return False, {"type": "invalid_prompt"}, [], {"1": {"errors": []}}

    client = await aiohttp_client(create_app(tmp_path, server, invalid_validator))

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": "hello", "FilePath": "output"},
        },
    )

    assert response.status == 400
    assert await response.json() == {
        "error": {"type": "invalid_prompt"},
        "node_errors": {"1": {"errors": []}},
    }
    assert server.prompt_queue.items == []
    queue_response = await client.get(WORKFLOW_QUEUE_PATH)
    assert (await queue_response.json())["jobs"] == []


async def test_run_applies_prompt_hook_queue_options(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()

    def prompt_handler(data):
        return {
            **data,
            "number": 2.5,
            "client_id": "client-1",
            "extra_data": {"source": "hook"},
        }

    server.prompt_handler = prompt_handler
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )

    response = await client.post(
        WORKFLOW_RUN_PATH,
        json={
            "workflow": "example",
            "parameters": {"Prompt": "hello", "FilePath": "output"},
        },
    )

    assert response.status == 200
    queued = server.prompt_queue.items[0]
    assert queued[0] == 2.5
    assert queued[3]["source"] == "hook"
    assert queued[3]["client_id"] == "client-1"
    assert queued[3][SIMPLE_API_JOB_KEY] is True
    assert server.number == 7


async def test_job_events_rejects_unknown_and_non_simple_api_jobs(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    server.prompt_queue.items.append((0, "other-job", {}, {}, [], {}))
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )

    unknown = await client.get(
        WORKFLOW_JOB_EVENTS_PATH.format(prompt_id="unknown-job")
    )
    non_simple = await client.get(
        WORKFLOW_JOB_EVENTS_PATH.format(prompt_id="other-job")
    )

    assert unknown.status == 404
    assert await unknown.json() == {"error": "Workflow job not found"}
    assert non_simple.status == 404
    assert await non_simple.json() == {"error": "Workflow job not found"}


async def test_job_events_streams_status_progress_and_success(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    receipt = await queue_example(client)
    prompt_id = receipt["prompt_id"]

    response = await client.get(receipt["urls"]["events"])

    assert response.status == 200
    assert response.headers["Content-Type"].startswith("text/event-stream")
    assert response.headers["Cache-Control"] == "no-cache"
    assert response.headers["Connection"] == "keep-alive"
    assert response.headers["X-Accel-Buffering"] == "no"
    assert await read_sse_record(response) == (
        "status",
        {"prompt_id": prompt_id, "status": "queued", "queue_position": 1},
    )

    server.prompt_queue.running.append(server.prompt_queue.items.pop())
    await server.send("execution_start", {"prompt_id": prompt_id}, "client")
    assert await read_sse_record(response) == (
        "status",
        {"prompt_id": prompt_id, "status": "running", "queue_position": None},
    )

    await server.send(
        "progress",
        {"prompt_id": prompt_id, "node": "12", "value": 21, "max": 50},
        "client",
    )
    assert await read_sse_record(response) == (
        "progress",
        {
            "prompt_id": prompt_id,
            "node_id": "12",
            "value": 21,
            "max": 50,
        },
    )

    await server.send("execution_success", {"prompt_id": prompt_id}, "client")
    assert await read_sse_record(response) == (
        "status",
        {"prompt_id": prompt_id, "status": "succeeded", "queue_position": None},
    )
    assert await response.content.read() == b""
    assert [event for event, _, _ in server.sent] == [
        "execution_start",
        "progress",
        "execution_success",
    ]


@pytest.mark.parametrize(
    ("comfy_event", "expected_status"),
    [
        ("execution_error", "failed"),
        ("execution_interrupted", "canceled"),
    ],
)
async def test_job_events_maps_terminal_failures(
    aiohttp_client,
    tmp_path: Path,
    comfy_event: str,
    expected_status: str,
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    receipt = await queue_example(client)
    response = await client.get(receipt["urls"]["events"])
    await read_sse_record(response)

    server.prompt_queue.running.append(server.prompt_queue.items.pop())
    await server.send("execution_start", {"prompt_id": receipt["prompt_id"]})
    await read_sse_record(response)
    await server.send(comfy_event, {"prompt_id": receipt["prompt_id"]})

    assert await read_sse_record(response) == (
        "status",
        {
            "prompt_id": receipt["prompt_id"],
            "status": expected_status,
            "queue_position": None,
        },
    )
    assert await response.content.read() == b""


async def test_job_events_detects_pending_job_removal(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    receipt = await queue_example(client)
    response = await client.get(receipt["urls"]["events"])
    await read_sse_record(response)

    server.prompt_queue.items.clear()
    await server.send("status", {"status": {}})

    assert await read_sse_record(response) == (
        "status",
        {
            "prompt_id": receipt["prompt_id"],
            "status": "canceled",
            "queue_position": None,
        },
    )


async def test_job_events_reconnects_from_latest_snapshot_and_multicasts(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    receipt = await queue_example(client)
    prompt_id = receipt["prompt_id"]
    first = await client.get(receipt["urls"]["events"])
    await read_sse_record(first)

    server.prompt_queue.running.append(server.prompt_queue.items.pop())
    await server.send("execution_start", {"prompt_id": prompt_id})
    await read_sse_record(first)
    await server.send(
        "progress",
        {"prompt_id": prompt_id, "node": "3", "value": 4, "max": 10},
    )
    await read_sse_record(first)

    second = await client.get(receipt["urls"]["events"])
    assert await read_sse_record(second) == (
        "status",
        {"prompt_id": prompt_id, "status": "running", "queue_position": None},
    )
    assert await read_sse_record(second) == (
        "progress",
        {"prompt_id": prompt_id, "node_id": "3", "value": 4, "max": 10},
    )

    await server.send(
        "progress",
        {"prompt_id": prompt_id, "node": "3", "value": 5, "max": 10},
    )
    expected_progress = (
        "progress",
        {"prompt_id": prompt_id, "node_id": "3", "value": 5, "max": 10},
    )
    assert await read_sse_record(first) == expected_progress
    assert await read_sse_record(second) == expected_progress

    first.close()
    await server.send("execution_success", {"prompt_id": prompt_id})
    assert await read_sse_record(second) == (
        "status",
        {"prompt_id": prompt_id, "status": "succeeded", "queue_position": None},
    )
    assert server._simple_api_event_broker.states[prompt_id].status == "succeeded"


async def test_job_events_sends_heartbeat_comments(
    aiohttp_client, tmp_path: Path, monkeypatch
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    receipt = await queue_example(client)
    monkeypatch.setattr(api, "SSE_HEARTBEAT_SECONDS", 0.01)
    response = await client.get(receipt["urls"]["events"])
    await read_sse_record(response)

    assert await read_sse_record(response) == ("comment", "keep-alive")
    response.close()


async def test_job_events_reconstructs_terminal_simple_api_history(
    aiohttp_client, tmp_path: Path
) -> None:
    write_workflow(tmp_path)
    server = FakePromptServer()
    client = await aiohttp_client(
        create_app(tmp_path, server, successful_validator)
    )
    receipt = await queue_example(client)
    queued = server.prompt_queue.items.pop()
    server.prompt_queue.history[receipt["prompt_id"]] = {
        "prompt": queued,
        "status": {
            "status_str": "error",
            "messages": [
                ["execution_interrupted", {"prompt_id": receipt["prompt_id"]}]
            ],
        },
    }
    server._simple_api_event_broker.states.clear()

    response = await client.get(receipt["urls"]["events"])

    assert await read_sse_record(response) == (
        "status",
        {
            "prompt_id": receipt["prompt_id"],
            "status": "canceled",
            "queue_position": None,
        },
    )
    assert await response.content.read() == b""


@pytest.mark.parametrize(
    ("prompt", "metadata"),
    [
        (
            {
                "1": {"inputs": {"value": ""}, "_meta": {"title": "[API]"}}
            },
            {"description": "Invalid", "parameters": {}},
        ),
        (
            {
                "1": {"inputs": {"value": ""}, "_meta": {"title": "[API]Name"}},
                "2": {"inputs": {"value": ""}, "_meta": {"title": "[API]Name"}},
            },
            {"description": "Invalid", "parameters": {"Name": "Description"}},
        ),
        (
            {"1": {"inputs": {}, "_meta": {"title": "[API]Name"}}},
            {"description": "Invalid", "parameters": {"Name": "Description"}},
        ),
        (
            {
                "1": {"inputs": {"value": ""}, "_meta": {"title": "[API]Name"}}
            },
            {"description": "Invalid", "parameters": {}},
        ),
        (
            {
                "1": {"inputs": {"value": ""}, "_meta": {"title": "[API]Name"}}
            },
            {
                "description": "Invalid",
                "parameters": {"Name": "Description", "Extra": "Unknown"},
            },
        ),
        (
            {
                "1": {"inputs": {"value": ""}, "_meta": {"title": "[API]Name"}}
            },
            {
                "description": "Invalid",
                "parameters": {"Name": {"optional": True}},
            },
        ),
        (
            {
                "1": {"inputs": {"value": ""}, "_meta": {"title": "[API]Name"}}
            },
            {
                "description": "Invalid",
                "parameters": {
                    "Name": {"description": "Description", "optional": "yes"}
                },
            },
        ),
        (
            {
                "1": {"inputs": {"value": ""}, "_meta": {"title": "[API]Name"}}
            },
            {
                "description": "Invalid",
                "parameters": {
                    "Name": {"description": "Description", "unknown": True}
                },
            },
        ),
        (
            {
                "1": {
                    "inputs": {"value": ""},
                    "class_type": "PrimitiveString",
                    "_meta": {"title": "[API]Name"},
                }
            },
            {
                "description": "Invalid",
                "parameters": {
                    "Name": {"description": "Description", "default": "value"}
                },
            },
        ),
        (
            {
                "1": {
                    "inputs": {"value": 0},
                    "class_type": "PrimitiveInt",
                    "_meta": {"title": "[API]Seed"},
                }
            },
            {
                "description": "Invalid",
                "parameters": {
                    "Seed": {"description": "Description", "random": True}
                },
            },
        ),
        (
            {
                "1": {
                    "inputs": {"value": 0},
                    "class_type": "PrimitiveInt",
                    "_meta": {"title": "[API]Seed"},
                }
            },
            {
                "description": "Invalid",
                "parameters": {
                    "Seed": {
                        "description": "Description",
                        "optional": True,
                        "random": "yes",
                    }
                },
            },
        ),
        (
            {
                "1": {
                    "inputs": {"value": ""},
                    "class_type": "PrimitiveString",
                    "_meta": {"title": "[API]Seed"},
                }
            },
            {
                "description": "Invalid",
                "parameters": {
                    "Seed": {
                        "description": "Description",
                        "optional": True,
                        "random": True,
                    }
                },
            },
        ),
    ],
)
async def test_list_rejects_invalid_workflow_configuration(
    aiohttp_client, tmp_path: Path, prompt, metadata
) -> None:
    write_workflow(tmp_path, prompt=prompt, metadata=metadata)
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.get(WORKFLOW_LIST_PATH)

    assert response.status == 500
    assert await response.json() == {"error": "Failed to load workflows"}


def test_packaged_workflows_expose_random_seed_parameters() -> None:
    workflow_directory = Path(__file__).parents[1] / "workflows"
    catalog = {
        workflow["name"]: workflow
        for workflow in load_workflow_catalog(workflow_directory)
    }

    for workflow_name, consumer_id, input_name in (
        ("Krea2_Api_Bible", "54", "seed"),
        ("MiniMaxH3_Api_Bible", "400", "noise_seed"),
    ):
        workflow = catalog[workflow_name]
        seed = next(
            parameter
            for parameter in workflow["parameters"]
            if parameter["name"] == "Seed"
        )
        seed_node = workflow["prompt"][seed["node_id"]]

        assert seed["required"] is False
        assert seed["random"] is True
        assert "default" not in seed
        assert seed_node["class_type"] == "PrimitiveInt"
        assert workflow["prompt"][consumer_id]["inputs"][input_name] == [
            seed["node_id"],
            0,
        ]


@pytest.mark.parametrize("sidecar_contents", [None, "not json"])
async def test_list_rejects_missing_or_malformed_sidecar(
    aiohttp_client, tmp_path: Path, sidecar_contents: str | None
) -> None:
    path = write_workflow(tmp_path)
    sidecar = path.with_name("example.metadata.json")
    if sidecar_contents is None:
        sidecar.unlink()
    else:
        sidecar.write_text(sidecar_contents, encoding="utf-8")
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.get(WORKFLOW_LIST_PATH)

    assert response.status == 500
    assert await response.json() == {"error": "Failed to load workflows"}

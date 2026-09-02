import json
from pathlib import Path
from types import SimpleNamespace

from aiohttp import web
import pytest

import api
from api import (
    SIMPLE_API_JOB_KEY,
    WORKFLOW_JOB_EVENTS_PATH,
    WORKFLOW_LIST_PATH,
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


def create_app(workflow_directory: Path, server=None, validator=None) -> web.Application:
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
    application = web.Application()
    application.add_routes(routes)
    return application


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
    assert generated_bits == [64]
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

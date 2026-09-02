"""HTTP routes provided by the Simple API plugin."""

import asyncio
from collections.abc import Callable
import copy
import json
import logging
import os
from pathlib import Path
from pathlib import PurePosixPath, PureWindowsPath
import secrets
import stat
import tempfile
import time
from typing import Any
from uuid import uuid4

from aiohttp import web
from aiohttp.helpers import content_disposition_header


CHUNK_SIZE = 1024 * 1024
INPUT_UPLOAD_PATH = "/simple-api/input/upload"
OUTPUT_PATH = "/simple-api/output"
OUTPUT_DOWNLOAD_PATH = "/simple-api/output/download"
WORKFLOW_LIST_PATH = "/simple-api/workflow/list"
WORKFLOW_RUN_PATH = "/simple-api/workflow/run"
WORKFLOW_JOB_EVENTS_PATH = "/simple-api/workflow/jobs/{prompt_id}/events"
SSE_HEARTBEAT_SECONDS = 15
TERMINAL_STATE_RETENTION_SECONDS = 300
SIMPLE_API_JOB_KEY = "simple_api"
logger = logging.getLogger(__name__)


class WorkflowConfigurationError(Exception):
    """Raised when a workflow or its metadata does not satisfy the API contract."""


class WorkflowJobState:
    """Latest SSE snapshots for one workflow job."""

    def __init__(self, prompt_id: str, status: str = "queued") -> None:
        self.prompt_id = prompt_id
        self.status = status
        self.queue_position: int | None = None
        self.progress: dict[str, Any] | None = None
        self.status_revision = 0
        self.progress_revision = 0
        self.terminal_at: float | None = None
        self.condition = asyncio.Condition()

    def status_payload(self) -> dict[str, Any]:
        return {
            "prompt_id": self.prompt_id,
            "status": self.status,
            "queue_position": self.queue_position,
        }


class WorkflowEventBroker:
    """Translate ComfyUI execution messages into per-job SSE snapshots."""

    TERMINAL_STATUSES = frozenset({"succeeded", "failed", "canceled"})

    def __init__(self, prompt_server: Any) -> None:
        self.prompt_server = prompt_server
        self.states: dict[str, WorkflowJobState] = {}

    def _prune(self) -> None:
        cutoff = time.monotonic() - TERMINAL_STATE_RETENTION_SECONDS
        expired = [
            prompt_id
            for prompt_id, state in self.states.items()
            if state.terminal_at is not None and state.terminal_at < cutoff
        ]
        for prompt_id in expired:
            del self.states[prompt_id]

    def track(self, prompt_id: str) -> WorkflowJobState:
        self._prune()
        state = WorkflowJobState(prompt_id)
        self.states[prompt_id] = state
        return state

    def forget(self, prompt_id: str) -> None:
        self.states.pop(prompt_id, None)

    @staticmethod
    def _is_simple_api_item(item: Any) -> bool:
        return (
            isinstance(item, (list, tuple))
            and len(item) > 3
            and isinstance(item[3], dict)
            and item[3].get(SIMPLE_API_JOB_KEY) is True
        )

    @classmethod
    def _history_status(cls, history_item: Any) -> str | None:
        if not isinstance(history_item, dict):
            return None
        status = history_item.get("status")
        if not isinstance(status, dict):
            return None
        if status.get("status_str") == "success":
            return "succeeded"
        if status.get("status_str") != "error":
            return None

        messages = status.get("messages", [])
        interrupted = any(
            isinstance(message, (list, tuple))
            and message
            and message[0] == "execution_interrupted"
            for message in messages
        )
        return "canceled" if interrupted else "failed"

    def _queue_snapshot(self) -> tuple[list[Any], list[Any]]:
        prompt_queue = getattr(self.prompt_server, "prompt_queue", None)
        get_queue = getattr(prompt_queue, "get_current_queue_volatile", None)
        if get_queue is None:
            return [], []
        return get_queue()

    def _history_item(self, prompt_id: str) -> Any:
        prompt_queue = getattr(self.prompt_server, "prompt_queue", None)
        get_history = getattr(prompt_queue, "get_history", None)
        if get_history is None:
            return None
        history = get_history(prompt_id=prompt_id)
        return history.get(prompt_id) if isinstance(history, dict) else None

    @classmethod
    def _is_simple_api_history(cls, history_item: Any) -> bool:
        return (
            isinstance(history_item, dict)
            and cls._is_simple_api_item(history_item.get("prompt"))
        )

    async def _set_status(
        self,
        state: WorkflowJobState,
        status: str,
        queue_position: int | None = None,
    ) -> None:
        if status != "queued":
            queue_position = None
        if state.status == status and state.queue_position == queue_position:
            return

        async with state.condition:
            state.status = status
            state.queue_position = queue_position
            state.status_revision += 1
            if status in self.TERMINAL_STATUSES:
                state.terminal_at = time.monotonic()
            state.condition.notify_all()

    async def _set_progress(
        self, state: WorkflowJobState, data: dict[str, Any]
    ) -> None:
        value = data.get("value")
        maximum = data.get("max")
        if not isinstance(value, (int, float)) or not isinstance(
            maximum, (int, float)
        ):
            return

        node_id = data.get("node")
        progress = {
            "prompt_id": state.prompt_id,
            "node_id": str(node_id) if node_id is not None else None,
            "value": value,
            "max": maximum,
        }
        if state.progress == progress:
            return

        async with state.condition:
            state.progress = progress
            state.progress_revision += 1
            state.condition.notify_all()

    async def reconcile(self) -> None:
        """Refresh tracked queue positions and detect pending cancellations."""

        self._prune()
        running, queued = self._queue_snapshot()
        running_ids = {
            item[1]
            for item in running
            if isinstance(item, (list, tuple)) and len(item) > 1
        }
        ordered_queue = sorted(
            (
                item
                for item in queued
                if isinstance(item, (list, tuple)) and len(item) > 1
            ),
            key=lambda item: (item[0], item[1]),
        )
        queue_positions = {
            item[1]: position for position, item in enumerate(ordered_queue, start=1)
        }

        for prompt_id, state in list(self.states.items()):
            if state.status in self.TERMINAL_STATUSES:
                continue
            if prompt_id in running_ids:
                await self._set_status(state, "running")
                continue
            if prompt_id in queue_positions:
                await self._set_status(
                    state, "queued", queue_positions[prompt_id]
                )
                continue

            history_item = self._history_item(prompt_id)
            history_status = self._history_status(history_item)
            if history_status is not None:
                await self._set_status(state, history_status)
            elif state.status == "queued":
                await self._set_status(state, "canceled")

    async def resolve(self, prompt_id: str) -> WorkflowJobState | None:
        """Return a tracked job, reconstructing terminal history if necessary."""

        self._prune()
        state = self.states.get(prompt_id)
        if state is not None:
            await self.reconcile()
            return state

        running, queued = self._queue_snapshot()
        for item in [*running, *queued]:
            if (
                isinstance(item, (list, tuple))
                and len(item) > 1
                and item[1] == prompt_id
                and self._is_simple_api_item(item)
            ):
                state = self.track(prompt_id)
                await self.reconcile()
                return state

        history_item = self._history_item(prompt_id)
        if not self._is_simple_api_history(history_item):
            return None
        history_status = self._history_status(history_item)
        if history_status is None:
            return None

        state = self.track(prompt_id)
        await self._set_status(state, history_status)
        return state

    async def observe(self, event: Any, data: Any, sid: str | None = None) -> None:
        """Observe one native ComfyUI outbound event."""

        if event == "status":
            await self.reconcile()
            return
        if not isinstance(data, dict):
            return

        prompt_id = data.get("prompt_id")
        if not isinstance(prompt_id, str):
            return
        state = self.states.get(prompt_id)
        if state is None:
            return

        if event == "execution_start":
            await self._set_status(state, "running")
        elif event == "progress":
            await self._set_progress(state, data)
        elif event == "execution_success":
            await self._set_status(state, "succeeded")
        elif event == "execution_error":
            await self._set_status(state, "failed")
        elif event == "execution_interrupted":
            await self._set_status(state, "canceled")


def install_event_broker(prompt_server: Any) -> WorkflowEventBroker:
    """Install one transparent observer around ComfyUI's outbound dispatcher."""

    existing = getattr(prompt_server, "_simple_api_event_broker", None)
    if isinstance(existing, WorkflowEventBroker):
        return existing

    broker = WorkflowEventBroker(prompt_server)
    original_send = getattr(prompt_server, "send", None)
    if original_send is not None:

        async def observed_send(event: Any, data: Any, sid: str | None = None) -> Any:
            try:
                await broker.observe(event, data, sid)
            except Exception:
                logger.exception("Failed to observe ComfyUI event %r", event)
            return await original_send(event, data, sid)

        prompt_server.send = observed_send

    prompt_server._simple_api_event_broker = broker
    return broker


def sse_event(event: str, payload: dict[str, Any]) -> bytes:
    data = json.dumps(payload, separators=(",", ":"))
    return f"event: {event}\ndata: {data}\n\n".encode()


def complete_extension(filename: str | None) -> str:
    """Return all suffixes while treating a simple dotfile as extensionless."""

    if not filename:
        return ""

    basename = filename.replace("\\", "/").rsplit("/", 1)[-1]
    return "".join(Path(basename).suffixes)


def error_response(message: str, status: int) -> web.Response:
    return web.json_response({"error": message}, status=status)


def load_workflow_catalog(workflow_directory: Path) -> list[dict[str, Any]]:
    """Load and validate the prompt workflows and their metadata sidecars."""

    workflows = []
    try:
        paths = sorted(
            path
            for path in workflow_directory.glob("*.json")
            if not path.name.endswith(".metadata.json")
        )
    except OSError as error:
        raise WorkflowConfigurationError(
            f"Could not scan workflow directory {workflow_directory}"
        ) from error

    for path in paths:
        metadata_path = path.with_name(f"{path.stem}.metadata.json")
        try:
            workflow = json.loads(path.read_text(encoding="utf-8"))
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise WorkflowConfigurationError(
                f"Could not load {path.name} and {metadata_path.name}"
            ) from error

        if not isinstance(workflow, dict) or not isinstance(metadata, dict):
            raise WorkflowConfigurationError(
                f"Workflow and metadata must be objects for {path.name}"
            )

        description = metadata.get("description")
        descriptions = metadata.get("parameters")
        if (
            not isinstance(description, str)
            or not description.strip()
            or not isinstance(descriptions, dict)
        ):
            raise WorkflowConfigurationError(
                f"Invalid workflow description or parameters in {metadata_path.name}"
            )

        parameters = []
        seen_names = set()
        for node_id, node in workflow.items():
            if not isinstance(node, dict):
                raise WorkflowConfigurationError(
                    f"Node {node_id} is not an object in {path.name}"
                )

            node_metadata = node.get("_meta")
            title = node_metadata.get("title") if isinstance(node_metadata, dict) else None
            if not isinstance(title, str) or not title.startswith("[API]"):
                continue

            name = title.removeprefix("[API]").strip()
            inputs = node.get("inputs")
            input_names = list(inputs) if isinstance(inputs, dict) else []
            if (
                not name
                or name in seen_names
                or not isinstance(inputs, dict)
                or ("value" not in inputs and len(input_names) != 1)
            ):
                raise WorkflowConfigurationError(
                    f"Invalid API node {node_id} in {path.name}"
                )

            input_name = "value" if "value" in inputs else input_names[0]

            parameter_metadata = descriptions.get(name)
            if isinstance(parameter_metadata, str):
                parameter_description = parameter_metadata
                optional = False
                random = False
            elif isinstance(parameter_metadata, dict):
                parameter_description = parameter_metadata.get("description")
                optional = parameter_metadata.get("optional", False)
                random = parameter_metadata.get("random", False)
                if set(parameter_metadata) - {
                    "description",
                    "optional",
                    "default",
                    "random",
                }:
                    raise WorkflowConfigurationError(
                        f"Invalid metadata for parameter {name} in {metadata_path.name}"
                    )
            else:
                parameter_description = None
                optional = False
                random = False

            if (
                not isinstance(parameter_description, str)
                or not parameter_description.strip()
                or not isinstance(optional, bool)
                or not isinstance(random, bool)
                or (
                    isinstance(parameter_metadata, dict)
                    and "default" in parameter_metadata
                    and not optional
                )
                or (random and not optional)
                or (random and node.get("class_type") != "PrimitiveInt")
            ):
                raise WorkflowConfigurationError(
                    f"Invalid metadata for parameter {name} in {metadata_path.name}"
                )

            seen_names.add(name)
            parameter = {
                "name": name,
                "description": parameter_description,
                "node_id": node_id,
                "input_name": input_name,
                "required": not optional,
                "random": random,
            }
            if (
                isinstance(parameter_metadata, dict)
                and "default" in parameter_metadata
            ):
                parameter["default"] = parameter_metadata["default"]
            parameters.append(parameter)

        if set(descriptions) != seen_names:
            raise WorkflowConfigurationError(
                f"Parameter descriptions do not match API nodes for {path.name}"
            )

        workflows.append(
            {
                "name": path.stem,
                "description": description,
                "parameters": parameters,
                "prompt": workflow,
            }
        )

    return workflows


async def queue_workflow(
    prompt: dict[str, Any],
    request: web.Request,
    prompt_server: Any,
    validate_prompt: Callable[..., Any] | None,
    event_broker: WorkflowEventBroker,
) -> web.Response:
    """Validate and queue a prompt using the same core contract as ComfyUI."""

    sensitive_keys: tuple[str, ...] = ()
    if validate_prompt is None:
        import execution

        validate_prompt = execution.validate_prompt
        sensitive_keys = tuple(execution.SENSITIVE_EXTRA_DATA_KEYS)

    json_data = prompt_server.trigger_on_prompt({"prompt": prompt})
    prompt = json_data.get("prompt")
    if not isinstance(prompt, dict):
        return web.json_response(
            {
                "error": {
                    "type": "no_prompt",
                    "message": "No prompt provided",
                    "details": "No prompt provided",
                    "extra_info": {},
                },
                "node_errors": {},
            },
            status=400,
        )

    if "number" in json_data:
        number = float(json_data["number"])
    else:
        number = prompt_server.number
        if json_data.get("front"):
            number = -number
        prompt_server.number += 1

    prompt_id = str(uuid4())
    prompt_server.node_replace_manager.apply_replacements(prompt)
    valid = await validate_prompt(prompt_id, prompt, None)
    if not valid[0]:
        return web.json_response(
            {"error": valid[1], "node_errors": valid[3]}, status=400
        )

    extra_data = json_data.get("extra_data", {})
    if not isinstance(extra_data, dict):
        extra_data = {}
    client_id = json_data.get("client_id")
    if not isinstance(client_id, str) or not client_id:
        client_id = uuid4().hex
    extra_data["client_id"] = client_id
    extra_data[SIMPLE_API_JOB_KEY] = True
    usage_source = request.headers.get("Comfy-Usage-Source")
    if usage_source and "comfy_usage_source" not in extra_data:
        extra_data["comfy_usage_source"] = usage_source

    sensitive = {}
    for key in sensitive_keys:
        if key in extra_data:
            sensitive[key] = extra_data.pop(key)
    extra_data["create_time"] = int(time.time() * 1000)

    event_broker.track(prompt_id)
    try:
        prompt_server.prompt_queue.put(
            (number, prompt_id, prompt, extra_data, valid[2], sensitive)
        )
    except Exception:
        event_broker.forget(prompt_id)
        raise

    return web.json_response(
        {
            "prompt_id": prompt_id,
            "number": number,
            "node_errors": valid[3],
            "urls": {
                "status": f"/api/jobs/{prompt_id}",
                "events": WORKFLOW_JOB_EVENTS_PATH.format(prompt_id=prompt_id),
            },
        }
    )


def resolve_output_path(
    output_directory: str,
    relative_path: str,
    is_within_directory: Callable[[str, str], bool],
) -> tuple[Path, str]:
    normalized_path = relative_path.replace("\\", "/")
    path = PurePosixPath(normalized_path)

    if (
        path.is_absolute()
        or PureWindowsPath(relative_path).is_absolute()
        or ".." in path.parts
    ):
        raise ValueError

    normalized_path = "" if normalized_path in ("", ".") else path.as_posix()
    target = Path(output_directory).joinpath(*path.parts)
    if not is_within_directory(output_directory, str(target)):
        raise ValueError

    return target, normalized_path


def resolve_input_file_path(
    input_directory: str,
    relative_path: str,
    is_within_directory: Callable[[str, str], bool],
) -> tuple[Path, str]:
    normalized_path = relative_path.replace("\\", "/")
    path = PurePosixPath(normalized_path)

    if (
        not normalized_path
        or normalized_path.endswith("/")
        or normalized_path == "."
        or path.is_absolute()
        or PureWindowsPath(relative_path).is_absolute()
        or ".." in path.parts
    ):
        raise ValueError

    normalized_path = path.as_posix()
    target = Path(input_directory).joinpath(*path.parts)
    if not is_within_directory(input_directory, str(target)):
        raise ValueError

    return target, normalized_path


def register_routes(
    routes: web.RouteTableDef,
    get_input_directory: Callable[[], str],
    get_output_directory: Callable[[], str],
    is_within_directory: Callable[[str, str], bool],
    prompt_server: Any = None,
    workflow_directory: Path | None = None,
    validate_prompt: Callable[..., Any] | None = None,
) -> None:
    """Register the plugin's routes on ComfyUI's route table."""

    workflow_directory = workflow_directory or Path(__file__).parent / "workflows"
    event_broker = install_event_broker(prompt_server) if prompt_server else None

    @routes.post(INPUT_UPLOAD_PATH)
    async def upload(request: web.Request) -> web.Response:
        input_directory = get_input_directory()
        temporary_path = None
        uploaded_size = 0
        file_received = False

        try:
            try:
                multipart = await request.multipart()

                async for part in multipart:
                    if (
                        part.name == "file"
                        and part.filename is not None
                        and not file_received
                    ):
                        file_received = True
                        extension = complete_extension(part.filename)
                        with tempfile.NamedTemporaryFile(
                            mode="wb",
                            dir=input_directory,
                            prefix=".simple-api-upload-",
                            delete=False,
                        ) as output:
                            temporary_path = Path(output.name)
                            while chunk := await part.read_chunk(size=CHUNK_SIZE):
                                uploaded_size += len(chunk)
                                if (
                                    request.client_max_size
                                    and uploaded_size > request.client_max_size
                                ):
                                    raise web.HTTPRequestEntityTooLarge(
                                        request.client_max_size, uploaded_size
                                    )
                                output.write(chunk)
            except (AssertionError, ValueError, web.HTTPBadRequest):
                return error_response("Invalid multipart upload", 400)
            except OSError:
                logger.exception("Failed to store upload while staging")
                return error_response("Failed to store uploaded file", 500)

            if not file_received:
                return error_response("Multipart file field 'file' is required", 400)

            upload_path = request.rel_url.query.get("path")
            if upload_path is not None:
                try:
                    destination, filename = resolve_input_file_path(
                        input_directory,
                        upload_path,
                        is_within_directory,
                    )
                except ValueError:
                    return error_response("Invalid input path", 400)
            else:
                filename = f"{uuid4()}{extension}"
                destination = Path(input_directory) / filename

            try:
                if destination.is_dir():
                    return error_response("Invalid input path", 400)
                destination.parent.mkdir(parents=True, exist_ok=True)
                os.replace(temporary_path, destination)
                temporary_path = None
            except OSError:
                logger.exception("Failed to store upload at %s", destination)
                return error_response("Failed to store uploaded file", 500)

            return web.json_response({"filename": filename}, status=201)
        finally:
            if temporary_path is not None:
                try:
                    temporary_path.unlink(missing_ok=True)
                except OSError:
                    logger.exception(
                        "Failed to clean up staged upload at %s", temporary_path
                    )

    @routes.get(OUTPUT_PATH)
    async def list_output(request: web.Request) -> web.Response:
        output_directory = get_output_directory()
        try:
            directory, relative_path = resolve_output_path(
                output_directory,
                request.rel_url.query.get("path", ""),
                is_within_directory,
            )
        except ValueError:
            return error_response("Invalid output path", 400)

        try:
            mode = directory.stat().st_mode
            if not stat.S_ISDIR(mode):
                return error_response("Output path is not a folder", 400)

            entries = []
            with os.scandir(directory) as children:
                for child in children:
                    if not is_within_directory(output_directory, child.path):
                        continue
                    if child.is_dir():
                        entry_type = "folder"
                    elif child.is_file():
                        entry_type = "file"
                    else:
                        continue

                    child_path = PurePosixPath(relative_path, child.name).as_posix()
                    entries.append(
                        {"name": child.name, "path": child_path, "type": entry_type}
                    )
        except FileNotFoundError:
            return error_response("Output path not found", 404)
        except OSError:
            logger.exception("Failed to list output path %s", directory)
            return error_response("Failed to list output path", 500)

        entries.sort(key=lambda entry: entry["name"])
        return web.json_response({"path": relative_path, "entries": entries})

    @routes.get(OUTPUT_DOWNLOAD_PATH)
    async def download_output(request: web.Request) -> web.StreamResponse:
        relative_path = request.rel_url.query.get("path", "")
        if not relative_path:
            return error_response("Output file path is required", 400)

        try:
            file_path, _ = resolve_output_path(
                get_output_directory(), relative_path, is_within_directory
            )
        except ValueError:
            return error_response("Invalid output path", 400)

        try:
            mode = file_path.stat().st_mode
        except FileNotFoundError:
            return error_response("Output file not found", 404)
        except OSError:
            logger.exception("Failed to access output file %s", file_path)
            return error_response("Failed to access output file", 500)

        if not stat.S_ISREG(mode):
            return error_response("Output path is not a file", 400)

        return web.FileResponse(
            file_path,
            headers={
                "Content-Disposition": content_disposition_header(
                    "attachment", filename=file_path.name
                ),
                "X-Content-Type-Options": "nosniff",
            },
        )

    @routes.get(WORKFLOW_LIST_PATH)
    async def list_workflows(request: web.Request) -> web.Response:
        try:
            catalog = load_workflow_catalog(workflow_directory)
        except WorkflowConfigurationError:
            logger.exception("Failed to load workflows from %s", workflow_directory)
            return error_response("Failed to load workflows", 500)

        return web.json_response(
            {
                "workflows": [
                    {
                        "name": workflow["name"],
                        "description": workflow["description"],
                        "parameters": [
                            {
                                "name": parameter["name"],
                                "description": parameter["description"],
                                "required": parameter["required"],
                                **(
                                    {"default": parameter["default"]}
                                    if "default" in parameter
                                    else {}
                                ),
                                **(
                                    {"random": True}
                                    if parameter["random"]
                                    else {}
                                ),
                            }
                            for parameter in workflow["parameters"]
                        ],
                    }
                    for workflow in catalog
                ]
            }
        )

    @routes.get(WORKFLOW_JOB_EVENTS_PATH)
    async def workflow_job_events(request: web.Request) -> web.StreamResponse:
        prompt_id = request.match_info["prompt_id"]
        if event_broker is None:
            return error_response("Workflow job not found", 404)

        state = await event_broker.resolve(prompt_id)
        if state is None:
            return error_response("Workflow job not found", 404)

        response = web.StreamResponse(
            headers={
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            }
        )
        await response.prepare(request)

        status_revision = -1
        progress_revision = -1
        try:
            while True:
                if state.status_revision != status_revision:
                    await response.write(sse_event("status", state.status_payload()))
                    status_revision = state.status_revision
                    if state.status in event_broker.TERMINAL_STATUSES:
                        break

                if state.progress_revision != progress_revision:
                    if state.progress is not None:
                        await response.write(sse_event("progress", state.progress))
                    progress_revision = state.progress_revision

                async with state.condition:
                    try:
                        await asyncio.wait_for(
                            state.condition.wait_for(
                                lambda: (
                                    state.status_revision != status_revision
                                    or state.progress_revision != progress_revision
                                )
                            ),
                            timeout=SSE_HEARTBEAT_SECONDS,
                        )
                    except TimeoutError:
                        await response.write(b": keep-alive\n\n")
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            try:
                await response.write_eof()
            except (ConnectionResetError, RuntimeError):
                pass

        return response

    @routes.post(WORKFLOW_RUN_PATH)
    async def run_workflow(request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except (ValueError, web.HTTPBadRequest):
            return error_response("Invalid JSON request", 400)

        if not isinstance(body, dict):
            return error_response("JSON request must be an object", 400)

        workflow_name = body.get("workflow")
        submitted_parameters = body.get("parameters")
        if not isinstance(workflow_name, str) or not workflow_name:
            return error_response("Workflow name is required", 400)
        if not isinstance(submitted_parameters, dict):
            return error_response("Workflow parameters must be an object", 400)

        try:
            catalog = load_workflow_catalog(workflow_directory)
        except WorkflowConfigurationError:
            logger.exception("Failed to load workflows from %s", workflow_directory)
            return error_response("Failed to load workflows", 500)

        workflow = next(
            (item for item in catalog if item["name"] == workflow_name), None
        )
        if workflow is None:
            return error_response("Workflow not found", 404)

        expected_names = {item["name"] for item in workflow["parameters"]}
        required_names = {
            item["name"]
            for item in workflow["parameters"]
            if item["required"]
        }
        submitted_names = set(submitted_parameters)
        missing_names = required_names - submitted_names
        unknown_names = submitted_names - expected_names
        if missing_names or unknown_names:
            return web.json_response(
                {
                    "error": "Workflow parameters do not match",
                    "missing_parameters": sorted(missing_names),
                    "unknown_parameters": sorted(unknown_names),
                },
                status=400,
            )

        prompt = copy.deepcopy(workflow["prompt"])
        omitted_node_ids = {
            parameter["node_id"]
            for parameter in workflow["parameters"]
            if not parameter["required"]
            and parameter["name"] not in submitted_parameters
            and not parameter["random"]
            and "default" not in parameter
        }
        for parameter in workflow["parameters"]:
            if parameter["name"] in submitted_parameters:
                value = submitted_parameters[parameter["name"]]
            elif parameter["random"]:
                value = secrets.randbits(64)
            elif "default" in parameter:
                value = copy.deepcopy(parameter["default"])
            else:
                continue
            prompt[parameter["node_id"]]["inputs"][parameter["input_name"]] = value

        for node_id in omitted_node_ids:
            del prompt[node_id]

        for node in prompt.values():
            inputs = node.get("inputs")
            if not isinstance(inputs, dict):
                continue
            for input_name, input_value in list(inputs.items()):
                if (
                    isinstance(input_value, list)
                    and len(input_value) == 2
                    and input_value[0] in omitted_node_ids
                ):
                    del inputs[input_name]

        if prompt_server is None:
            logger.error("Prompt server is unavailable")
            return error_response("Failed to queue workflow", 500)

        try:
            return await queue_workflow(
                prompt,
                request,
                prompt_server,
                validate_prompt,
                event_broker,
            )
        except Exception:
            logger.exception("Failed to queue workflow %s", workflow_name)
            return error_response("Failed to queue workflow", 500)

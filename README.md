# ComfyUI Simple API

A ComfyUI custom-node plugin that adds a small HTTP API to the existing
ComfyUI server. It provides routes for uploading arbitrary files into ComfyUI's
input directory, browsing or downloading files from its output directory, and
queueing packaged workflows with API parameters.

The plugin does not add a workflow node and does not start a separate server.

## Requirements

- ComfyUI with Python 3.11 or newer
- ComfyUI must be reachable from the device sending the upload

`aiohttp` is supplied by ComfyUI, so the plugin has no additional runtime
dependencies.

## Installation

Copy this project directory into ComfyUI's `custom_nodes` directory. The local
`.venv` and test caches can be omitted:

```text
ComfyUI/
└── custom_nodes/
    └── ComfyUI-Simple-API/
        ├── __init__.py
        └── api.py
```

Restart ComfyUI after copying the directory. During startup, ComfyUI imports
the plugin and registers its route automatically.

To accept connections from other devices on the local network, start ComfyUI
with an appropriate listen address, for example:

```bash
python main.py --listen 0.0.0.0
```

This exposes the entire ComfyUI server, not only this plugin's route. Only do
this on a trusted network.

## Upload API

```http
POST /simple-api/input/upload
Content-Type: multipart/form-data
```

The request must contain one file part named `file` and may include a `path`
query parameter. Files of any content type are accepted and streamed to
ComfyUI's configured input directory. When `path` is provided, it is the
complete input-relative destination, including the filename. Missing parent
folders are created and an existing file at that destination is overwritten.

Example:

```bash
curl -F "file=@archive.tar.gz" \
  "http://192.168.1.50:8188/simple-api/input/upload?path=references/session/archive.tar.gz"
```

Successful response (`201 Created`):

```json
{"filename":"references/session/archive.tar.gz"}
```

If `path` is omitted, the saved name remains a UUID followed by all suffixes
from the original basename:

```bash
curl -F "file=@archive.tar.gz" \
  http://192.168.1.50:8188/simple-api/input/upload
```

```json
{"filename":"550e8400-e29b-41d4-a716-446655440000.tar.gz"}
```

Paths are always relative to ComfyUI's input directory. Empty paths, absolute
paths, parent traversal (`..`), directory destinations, and links that resolve
outside the input directory are rejected.

Invalid multipart data or a missing file part returns `400` with a JSON error.
A storage failure returns `500` without exposing filesystem details.

Upload size is controlled by ComfyUI's `--max-upload-size` setting. Its current
default is 100 MB; oversized uploads return `413`. Pass a different value when
starting ComfyUI if needed.

## Output API

List the files and folders directly inside ComfyUI's output directory:

```http
GET /simple-api/output
```

Pass an optional output-relative `path` to list a nested folder:

```bash
curl "http://192.168.1.50:8188/simple-api/output?path=album"
```

Successful response (`200 OK`):

```json
{
  "path": "album",
  "entries": [
    {"name": "image.png", "path": "album/image.png", "type": "file"},
    {"name": "nested", "path": "album/nested", "type": "folder"}
  ]
}
```

Entries are sorted by name and the listing is not recursive.

Download a file by passing its output-relative path:

```http
GET /simple-api/output/download?path=album/image.png
```

```bash
curl -OJ \
  "http://192.168.1.50:8188/simple-api/output/download?path=album/image.png"
```

Downloads are streamed as attachments. Absolute paths, parent-directory
traversal, and links that resolve outside ComfyUI's output directory are
rejected. Missing paths return `404`; invalid paths and wrong target types
return `400` with a JSON error.

## Workflow API

List the workflows packaged in the plugin's `workflows` directory:

```http
GET /simple-api/workflow/list
```

```json
{
  "workflows": [
    {
      "name": "Krea2_Api_Bible",
      "description": "Generates images with Krea 2 Turbo from a text prompt.",
      "parameters": [
        {"name": "Prompt", "description": "Text prompt used to generate the image.", "required": true},
        {"name": "OutputPath", "description": "Exact output path relative to ComfyUI's output directory, including a .png or .jpg extension.", "required": true},
        {"name": "Seed", "description": "Optional seed; a random seed is generated when omitted.", "required": false, "random": true}
      ]
    }
  ]
}
```

Queue a workflow by its filename without the `.json` extension:

```http
POST /simple-api/workflow/run
Content-Type: application/json
```

```bash
curl -X POST http://192.168.1.50:8188/simple-api/workflow/run \
  -H 'Content-Type: application/json' \
  -d '{
    "workflow": "Krea2_Api_Bible",
    "parameters": {
      "Prompt": "A cinematic mountain landscape",
      "OutputPath": "landscapes/mountain.png"
    }
  }'
```

For a long prompt, both the run endpoint and the Simple API queue endpoint can
accept a transient `.txt` or `.md` attachment instead:

```bash
curl -X POST http://192.168.1.50:8188/simple-api/workflow/run \
  -F 'request={
    "workflow":"Krea2_Api_Bible",
    "parameters":{
      "Prompt":{"$text_file":"long-prompt.md"},
      "OutputPath":"landscapes/mountain.png"
    }
  };type=application/json' \
  -F 'file=@long-prompt.md'
```

The multipart body uses one JSON field named `request` and one or more file
fields named `file`. Files must have unique basenames, use a `.txt` or `.md`
extension, and contain UTF-8 text. A direct parameter value matching
`{"$text_file":"filename.md"}` is replaced with that attachment's content.
A plain string such as `"long-prompt.md"` remains literal text. Attachments are
not stored in ComfyUI's input directory; queued workflows retain the resolved
text in memory.

Omitting `Seed` generates a new non-negative 63-bit seed for the run. To reproduce
a result, include a specific seed in `parameters`, for example `"Seed": 42`.

### Image paths: input and output

Parameters backed by an image-loading node use ComfyUI's input directory by
default. Pass the input-relative filename normally:

```json
{"ImageRef1": "references/reference.png"}
```

To load an image from ComfyUI's output directory instead, append the exact
suffix ` [output]` to the output-relative path. The space before `[output]` is
required:

```json
{"ImageRef1": "album/generated.png [output]"}
```

The suffix is a ComfyUI path marker; it is not part of the filename on disk.

### MiniMax H3 example

Upload each reference image first and copy the generated filename from the
response:

```bash
curl -F "file=@reference.png" \
  http://192.168.1.50:8188/simple-api/input/upload
```

Then queue `MiniMaxH3_Api_Bible`. `ImageRef1` through `ImageRef8` are optional;
include only the reference filenames you want to use. References can come from
the input directory normally or the output directory with the ` [output]`
suffix described above:

```bash
curl -X POST http://192.168.1.50:8188/simple-api/workflow/run \
  -H 'Content-Type: application/json' \
  -d '{
    "workflow": "MiniMaxH3_Api_Bible",
    "parameters": {
      "Duration": 5,
      "ImageRef1": "550e8400-e29b-41d4-a716-446655440000.png",
      "LowDef": true,
      "OutputPath": "videos/minimax-h3.mp4",
      "Prompt": "A warrior walks through a storm as thunder rolls in the distance"
    }
  }'
```

To generate without reference images, omit all eight `ImageRef` parameters.

The response is ComfyUI's queue receipt plus links for polling and live events:

```json
{
  "prompt_id": "c51ea86d-89b6-4a68-bf1f-f752efbd4d16",
  "number": 7,
  "node_errors": {},
  "urls": {
    "status": "/api/jobs/c51ea86d-89b6-4a68-bf1f-f752efbd4d16",
    "events": "/simple-api/workflow/jobs/c51ea86d-89b6-4a68-bf1f-f752efbd4d16/events"
  }
}
```

The request returns after queueing and does not wait for workflow completion.
Missing required parameter names and unknown parameter names are rejected.

### Prepare workflows in the Simple API queue

To prepare a workflow without submitting it to ComfyUI yet, send the same
request body to:

```http
POST /simple-api/workflow/queue
Content-Type: application/json or multipart/form-data
```

A successful request returns `201 Created`. The `job_id` is also used as the
ComfyUI `prompt_id` after submission:

```json
{
  "job_id": "c51ea86d-89b6-4a68-bf1f-f752efbd4d16",
  "workflow": "Krea2_Api_Bible",
  "status": "queued",
  "urls": {
    "status": "/api/jobs/c51ea86d-89b6-4a68-bf1f-f752efbd4d16",
    "events": "/simple-api/workflow/jobs/c51ea86d-89b6-4a68-bf1f-f752efbd4d16/events"
  }
}
```

The events URL works immediately. The native ComfyUI status URL becomes
available after the workflow is submitted.

The request and workflow parameters are checked when the job is added. Full
ComfyUI prompt validation is deferred until the job reaches the front of the
dispatcher, so files produced by earlier queued jobs can be used as inputs.

List the queue and dispatcher state with `GET /simple-api/workflow/queue`.
Start it with `POST /simple-api/workflow/queue/run`, pause it with
`POST /simple-api/workflow/queue/pause`, and continue it with
`POST /simple-api/workflow/queue/resume`. The dispatcher starts stopped. Once
started, it remains active when the queue is empty and automatically handles
new jobs. It submits one job at a time and waits for that job to finish in
ComfyUI before submitting the next.

Delete a workflow that has not been submitted with:

```http
DELETE /simple-api/workflow/queue/{job_id}
```

Delete all queue records and stop the dispatcher with:

```http
DELETE /simple-api/workflow/queue
```

This cancels locally queued jobs but does not interrupt work already submitted
to ComfyUI. Submitted and failed records are removed from the queue listing.
The command returns `204` even when the queue is already empty. Future jobs
remain queued until the dispatcher is started again.

Queue records use `queued`, `submitted`, and `failed`. A dispatch-time
validation failure includes ComfyUI's `error` and `node_errors` in the queue
record, and does not stop later jobs from running. `submitted` records stay in
that state even after execution finishes; use their status or events URL for
the authoritative ComfyUI outcome. Unless explicitly cleared, submitted and
failed records remain listed until ComfyUI restarts. The entire Simple API
queue is memory-only and is also cleared by a restart.

### Follow workflow progress

Open the returned `urls.events` path as a Server-Sent Events stream:

```http
GET /simple-api/workflow/jobs/{prompt_id}/events
Accept: text/event-stream
```

The stream starts with the current status and then sends status transitions and
numeric node progress:

```text
event: status
data: {"prompt_id":"c51ea86d-89b6-4a68-bf1f-f752efbd4d16","status":"queued","queue_position":1}

event: progress
data: {"prompt_id":"c51ea86d-89b6-4a68-bf1f-f752efbd4d16","node_id":"12","value":21,"max":50}
```

Statuses are `queued`, `running`, `succeeded`, `failed`, and `canceled`. The
stream closes after a terminal status. It is available only for workflows
submitted through this plugin, sends heartbeat comments while idle, and keeps
no replay log or SSE event IDs. A reconnect receives the latest snapshots.
Use `urls.status` as the authoritative source for failure details and outputs.

### Adding workflows

Store each workflow as ComfyUI API/prompt JSON. Any node whose `_meta.title`
starts with `[API]` becomes a parameter; the text after the prefix is the
parameter name. Its submitted value replaces the node's `inputs.value`, or the
node's sole input when it has no `value` input (for example, `LoadImage.image`).

Each `name.json` workflow requires a `name.metadata.json` sidecar:

```json
{
  "description": "Short workflow description.",
  "parameters": {
    "Prompt": "Description of a required parameter.",
    "OptionalPrompt": {
      "description": "Description of an optional parameter.",
      "optional": true,
      "default": "Default prompt"
    },
    "Seed": {
      "description": "Optional seed; a random seed is generated when omitted.",
      "optional": true,
      "random": true
    }
  }
}
```

String descriptions define required parameters and remain supported for
backward compatibility. Object entries accept `description` and an optional
boolean `optional`, which defaults to `false`. An optional parameter can define
a JSON `default` value that is injected when the parameter is omitted. An
optional `PrimitiveInt` parameter can instead set `random` to `true` to receive
a fresh integer from `0` through `9223372036854775807` for each run. A submitted value always wins;
when both `random` and `default` are configured, `random` takes precedence.

When an optional parameter without `default` or `random` is omitted from a run
request, its API node is removed from the queued prompt along with every direct
input link to that node. Downstream nodes are kept, so workflow authors must
ensure those nodes remain valid without the removed inputs. Descriptions must
cover the exposed parameters exactly. Workflow discovery is limited to JSON
files directly inside `workflows`; subdirectories are not scanned.

## Development

Install the development dependencies and run the isolated tests:

```bash
uv sync
uv run pytest
```

The tests use a temporary `aiohttp` application and do not start ComfyUI.

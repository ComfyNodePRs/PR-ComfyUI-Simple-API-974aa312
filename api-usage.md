# Simple API usage

This is the shareable HTTP contract for the routes and workflows currently
provided by **ComfyUI Simple API**.

Set the base URL to the address of the ComfyUI server:

```text
BASE_URL=http://127.0.0.1:8188
```

The plugin uses ComfyUI's existing HTTP server. It does not add authentication,
start a second server, or add a workflow node. If ComfyUI is exposed on a
network, apply the same access controls to these routes as to the rest of
ComfyUI.

## Route summary

| Method | Route | Purpose |
| --- | --- | --- |
| `POST` | `/simple-api/input/upload` | Upload a file into ComfyUI's input directory |
| `GET` | `/simple-api/output` | List a directory inside ComfyUI's output directory |
| `GET` | `/simple-api/output/download` | Download one output file |
| `GET` | `/simple-api/workflow/list` | Discover the packaged workflows and their parameters |
| `POST` | `/simple-api/workflow/run` | Validate and queue a packaged workflow |
| `POST` | `/simple-api/workflow/queue` | Prepare a workflow in the Simple API queue |
| `GET` | `/simple-api/workflow/queue` | List queue records and dispatcher state |
| `DELETE` | `/simple-api/workflow/queue` | Delete all queue records and stop the dispatcher |
| `DELETE` | `/simple-api/workflow/queue/{job_id}` | Remove an unsubmitted workflow |
| `POST` | `/simple-api/workflow/queue/run` | Start the dispatcher |
| `POST` | `/simple-api/workflow/queue/pause` | Pause new submissions |
| `POST` | `/simple-api/workflow/queue/resume` | Resume new submissions |
| `GET` | `/simple-api/workflow/jobs/{prompt_id}/events` | Stream workflow status and progress with SSE |

Error responses produced directly by the plugin are JSON. The usual shape is:

```json
{"error": "Human-readable error"}
```

Workflow validation errors can also contain `node_errors`,
`missing_parameters`, or `unknown_parameters`.
Framework-level errors, such as an upload rejected for exceeding ComfyUI's
request-size limit, may use a different response body.

## Upload an input file

```http
POST /simple-api/input/upload
Content-Type: multipart/form-data
```

The multipart body must contain one file field named `file`. Any content type
is accepted.

An optional `path` query parameter sets the complete destination path,
including the filename, relative to ComfyUI's input directory. Parent folders
are created. An existing file at that path is overwritten.

```bash
curl -F "file=@reference.png" \
  "$BASE_URL/simple-api/input/upload?path=references/reference.png"
```

Success returns `201 Created`:

```json
{"filename": "references/reference.png"}
```

If `path` is omitted, the server generates a UUID filename and preserves all
suffixes from the uploaded basename:

```bash
curl -F "file=@archive.tar.gz" \
  "$BASE_URL/simple-api/input/upload"
```

```json
{"filename": "550e8400-e29b-41d4-a716-446655440000.tar.gz"}
```

Use the returned `filename` when a workflow parameter expects a ComfyUI input
filename. Do not send an absolute filesystem path.

Upload constraints:

- `path` must identify a file below the input directory. Empty paths,
  directories, absolute paths, `..` traversal, and escaping links are rejected.
- Upload size follows ComfyUI's configured request-size limit.
- Only the first multipart file field named `file` is used.

Common errors:

| Status | Meaning |
| --- | --- |
| `400` | Invalid multipart data, missing `file`, or invalid input path |
| `413` | Upload exceeds ComfyUI's request-size limit |
| `500` | The server could not store the file |

## Browse output files

```http
GET /simple-api/output
GET /simple-api/output?path=relative/folder
```

The optional `path` is relative to ComfyUI's output directory. The result lists
only the immediate children and is sorted by name; it is not recursive.

```bash
curl --get "$BASE_URL/simple-api/output" \
  --data-urlencode "path=album"
```

```json
{
  "path": "album",
  "entries": [
    {"name": "image.png", "path": "album/image.png", "type": "file"},
    {"name": "nested", "path": "album/nested", "type": "folder"}
  ]
}
```

For the output root, omit `path`. The response then contains `"path": ""`.
Follow entries whose `type` is `folder` with another list request.

Common errors:

| Status | Meaning |
| --- | --- |
| `400` | Invalid path, or the path points to a file instead of a folder |
| `404` | Folder does not exist |
| `500` | Folder could not be listed |

## Download an output file

```http
GET /simple-api/output/download?path=relative/file
```

`path` is required and must be a regular file below ComfyUI's output
directory. The response is the file body with an attachment
`Content-Disposition` header.

```bash
curl --get -OJ "$BASE_URL/simple-api/output/download" \
  --data-urlencode "path=album/image.png"
```

Common errors:

| Status | Meaning |
| --- | --- |
| `400` | Missing/invalid path, or the path is not a regular file |
| `404` | File does not exist |
| `500` | File could not be accessed |

## Discover workflows

```http
GET /simple-api/workflow/list
```

Always use this route for runtime discovery instead of hard-coding the catalog.
It returns each workflow's name, description, and parameter contract:

```bash
curl "$BASE_URL/simple-api/workflow/list"
```

```json
{
  "workflows": [
    {
      "name": "Krea2_Api_Bible",
      "description": "Generates images with Krea 2 Turbo from a text prompt.",
      "parameters": [
        {
          "name": "Prompt",
          "description": "Text prompt used to generate the image.",
          "required": true
        },
        {
          "name": "OutputPath",
          "description": "Exact output path relative to ComfyUI's output directory, including a .png or .jpg extension.",
          "required": true
        },
        {
          "name": "Seed",
          "description": "Optional seed; a random seed is generated when omitted.",
          "required": false,
          "random": true
        }
      ]
    }
  ]
}
```

The catalog is loaded on every list or run request, so newly installed workflow
files are discoverable without changing the API contract. An invalid or missing
workflow metadata file makes discovery return `500` with
`{"error":"Failed to load workflows"}`.

## Run a workflow

```http
POST /simple-api/workflow/run
Content-Type: application/json
```

Request body:

```json
{
  "workflow": "WorkflowNameWithoutJsonExtension",
  "parameters": {
    "ExactParameterName": "value"
  }
}
```

Rules:

- Include every parameter whose catalog entry has `required: true`.
- Omitted optional parameters use their advertised random or fixed default when
  present. Otherwise their API nodes and direct links are removed.
- Parameter names are case-sensitive and must match exactly. Unknown names are
  rejected.
- Values are inserted into the workflow as JSON values. ComfyUI performs the
  final node and type validation.
- The optional request header `Comfy-Usage-Source` is forwarded to ComfyUI's
  queue metadata.

### Attach prompt text

Both `/simple-api/workflow/run` and `/simple-api/workflow/queue` also accept
`multipart/form-data`. This lets a `.txt` or `.md` attachment provide a direct
workflow parameter value without copying or escaping long text inside JSON.

The multipart body must contain:

- One text field named `request` containing the normal JSON request.
- One or more file fields named `file`.
- A direct parameter value of `{"$text_file":"filename.md"}` for each file to
  substitute.

```bash
curl -X POST "$BASE_URL/simple-api/workflow/run" \
  -F 'request={
    "workflow":"Krea2_Api_Bible",
    "parameters":{
      "Prompt":{"$text_file":"long-prompt.md"},
      "OutputPath":"landscapes/mountain.png"
    }
  };type=application/json' \
  -F 'file=@long-prompt.md'
```

Files are matched by basename, decoded as UTF-8, and kept only for the duration
of request preparation. They are not written to ComfyUI's input directory.
Names must be unique and end in `.txt` or `.md` (case-insensitive). Every
reference must match an attached filename. Only a direct parameter value with
exactly the `$text_file` member is resolved; nested objects are left unchanged,
and a plain string such as `"long-prompt.md"` remains literal text.

The configured ComfyUI request-size limit applies to the complete multipart
request. Invalid multipart data, request JSON, filenames, extensions, UTF-8,
duplicates, or unresolved references return `400`; an oversized request
returns `413`.

A successful request returns `200 OK` after queueing, not after generation:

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

Save `prompt_id` as the job identifier. Follow `urls.status` for the
authoritative ComfyUI job record or `urls.events` for live status and progress.
Once complete, use the output list and download routes above.

## Prepare and dispatch workflows progressively

`POST /simple-api/workflow/queue` accepts the same body and parameter rules as
`/simple-api/workflow/run`, but holds the prepared workflow in memory instead
of submitting it immediately:

```bash
curl -X POST "$BASE_URL/simple-api/workflow/queue" \
  -H 'Content-Type: application/json' \
  -d '{
    "workflow": "Krea2_Api_Bible",
    "parameters": {
      "Prompt": "A cinematic mountain landscape",
      "OutputPath": "landscapes/mountain.png"
    }
  }'
```

To enqueue text from a file, use the same multipart body shown above and change
the endpoint to `/simple-api/workflow/queue`:

```bash
curl -X POST "$BASE_URL/simple-api/workflow/queue" \
  -F 'request={"workflow":"Krea2_Api_Bible","parameters":{"Prompt":{"$text_file":"long-prompt.md"},"OutputPath":"landscapes/mountain.png"}};type=application/json' \
  -F 'file=@long-prompt.md'
```

Success returns `201 Created`:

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

Defaults, random seeds, and prompt-hook output are fixed at enqueue time. Full
ComfyUI prompt validation happens only when the job reaches the front of the
dispatcher, allowing it to use assets produced by earlier queued jobs.
`job_id` becomes the ComfyUI `prompt_id`. The events URL works immediately; the
native status URL becomes available after submission.

The dispatcher starts stopped. Start it, pause it, or resume it with:

```bash
curl -X POST "$BASE_URL/simple-api/workflow/queue/run"
curl -X POST "$BASE_URL/simple-api/workflow/queue/pause"
curl -X POST "$BASE_URL/simple-api/workflow/queue/resume"
```

These controls are idempotent. Once started, the dispatcher remains active
when empty. It submits one job, waits for its ComfyUI execution to finish, and
then submits the next. Pausing does not interrupt an already submitted job.

`GET /simple-api/workflow/queue` returns the dispatcher state and records in
enqueue order:

```json
{
  "dispatcher_status": "running",
  "jobs": [
    {
      "job_id": "c51ea86d-89b6-4a68-bf1f-f752efbd4d16",
      "workflow": "Krea2_Api_Bible",
      "status": "submitted",
      "queue_position": null,
      "urls": {
        "status": "/api/jobs/c51ea86d-89b6-4a68-bf1f-f752efbd4d16",
        "events": "/simple-api/workflow/jobs/c51ea86d-89b6-4a68-bf1f-f752efbd4d16/events"
      }
    }
  ]
}
```

Record statuses are `queued`, `submitted`, or `failed`. `submitted` describes
the handoff only; use the status or events URL for the execution outcome. A
dispatch-time validation failure includes ComfyUI's structured `error` and
`node_errors`, then the dispatcher continues with the next job. A failed
handoff includes `"error":"Failed to submit workflow"`.

Delete a local `queued` record with
`DELETE /simple-api/workflow/queue/{job_id}`. Success returns `204`; unknown IDs
return `404`, and submitted or failed records return `409`. Deletion sends a
terminal `canceled` SSE status.

Delete every queue record and stop the dispatcher with:

```bash
curl -X DELETE "$BASE_URL/simple-api/workflow/queue"
```

Success returns `204`, including when the queue is already empty. Locally
queued jobs receive a terminal `canceled` SSE status. Submitted and failed
records disappear from the queue listing, but work already submitted to
ComfyUI is not interrupted and remains available through its status and events
URLs. Future jobs remain queued until the dispatcher is started again.

The queue is process-local and unbounded. Unless explicitly cleared, submitted
and failed records remain listed until ComfyUI restarts, when all records are
cleared.

## Follow workflow progress

```http
GET /simple-api/workflow/jobs/{prompt_id}/events
Accept: text/event-stream
```

This endpoint is available only for jobs created by the Simple API run or queue
routes. Unknown prompt IDs and jobs queued by another ComfyUI API return `404`
before a stream is opened.

On connection, the server sends the current status snapshot and the latest
progress snapshot when one exists. It then sends changed snapshots and closes
after a terminal status. Idle streams receive a heartbeat comment every 15
seconds.

Status event:

```text
event: status
data: {"prompt_id":"c51ea86d-89b6-4a68-bf1f-f752efbd4d16","status":"queued","queue_position":2}
```

`status` is one of `queued`, `running`, `succeeded`, `failed`, or `canceled`.
`queue_position` is one-based while queued and `null` otherwise.

Progress event:

```text
event: progress
data: {"prompt_id":"c51ea86d-89b6-4a68-bf1f-f752efbd4d16","node_id":"12","value":21,"max":50}
```

Progress values are the current node's native ComfyUI values; they are not an
overall workflow percentage. The stream carries no previews, outputs, logs, or
SSE `id` fields and is not a replayable event log. Reconnecting resynchronizes
the client from the latest snapshots. Disconnecting never cancels the job.
Use `urls.status` for complete terminal details and outputs.

Run errors:

| Status | Meaning |
| --- | --- |
| `400` | Invalid JSON/multipart data, text attachment, body shape, parameter mismatch, or ComfyUI prompt validation failure |
| `413` | Request exceeds ComfyUI's configured size limit |
| `404` | Workflow name is not in the current catalog |
| `500` | Workflow catalog could not load or the prompt could not be queued |

A parameter mismatch has a machine-readable response:

```json
{
  "error": "Workflow parameters do not match",
  "missing_parameters": ["OutputPath"],
  "unknown_parameters": ["Extra"]
}
```

## Image paths: input and output

Workflow parameters backed by an image-loading node resolve paths from
ComfyUI's input directory by default. Send an input-relative filename without
any marker:

```json
{"ImageRef1": "references/reference.png"}
```

To use an image from ComfyUI's output directory, append the exact suffix
` [output]` to its output-relative path:

```json
{"ImageRef1": "album/generated.png [output]"}
```

The space before `[output]` is required. The suffix tells ComfyUI which folder
to use and is not part of the filename on disk. This convention applies to all
workflow parameters connected to image-loading nodes, not only `ImageRef1`.

## Current workflow catalog

The following workflows are bundled at the time this document was generated.
The discovery route remains the source of truth at runtime.

### `Krea2_Api_Bible`

Generates images with Krea 2 Turbo from a text prompt.

| Parameter | JSON type | Required | Description |
| --- | --- | --- | --- |
| `Prompt` | string | Yes | Text prompt used to generate the image |
| `OutputPath` | string | Yes | Exact output path relative to ComfyUI's output directory, including a `.png` or `.jpg` extension |
| `Seed` | integer | No | Fixed seed; a random value from 0 through 9223372036854775807 is generated when omitted |

Example:

```bash
curl -X POST "$BASE_URL/simple-api/workflow/run" \
  -H "Content-Type: application/json" \
  -d '{
    "workflow": "Krea2_Api_Bible",
    "parameters": {
      "Prompt": "A cinematic mountain landscape at sunrise",
      "OutputPath": "landscapes/mountain.png"
    }
  }'
```

The example omits `Seed`, so the API generates one for this run. Include a
specific value to reproduce a result:

```json
{
  "workflow": "Krea2_Api_Bible",
  "parameters": {
    "Prompt": "A cinematic mountain landscape at sunrise",
    "OutputPath": "landscapes/mountain.png",
    "Seed": 42
  }
}
```

The workflow saves generated images to `OutputPath` using an exact filename.

### `MiniMaxH3_Api_Bible`

Generates a MiniMax Hailuo 3 reference-to-video clip with synchronized audio.

| Parameter | JSON type | Required | Description |
| --- | --- | --- | --- |
| `Duration` | number | Yes | Video duration in seconds |
| `ImageRef1` | string | No | First reference image filename from ComfyUI's input directory |
| `LowDef` | boolean | Yes | Whether to use the lower-resolution setting |
| `OutputPath` | string | Yes | Exact output path relative to ComfyUI's output directory, including a supported video extension |
| `ImageRef2` | string | No | Second reference image filename from ComfyUI's input directory |
| `ImageRef3` | string | No | Third reference image filename from ComfyUI's input directory |
| `ImageRef4` | string | No | Fourth reference image filename from ComfyUI's input directory |
| `ImageRef5` | string | No | Fifth reference image filename from ComfyUI's input directory |
| `ImageRef6` | string | No | Sixth reference image filename from ComfyUI's input directory |
| `ImageRef7` | string | No | Seventh reference image filename from ComfyUI's input directory |
| `ImageRef8` | string | No | Eighth reference image filename from ComfyUI's input directory |
| `Prompt` | string | Yes | Text prompt describing the video and audio to generate |
| `Seed` | integer | No | Fixed seed; a random value from 0 through 9223372036854775807 is generated when omitted |

Upload any input reference images first, then pass the returned filenames. To
reuse an image already in the output directory, pass its output-relative path
with ` [output]` appended instead. All eight image references are optional and
may be omitted independently.

```bash
curl -F "file=@reference.png" \
  "$BASE_URL/simple-api/input/upload"

curl -X POST "$BASE_URL/simple-api/workflow/run" \
  -H "Content-Type: application/json" \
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

To generate without reference images, omit `ImageRef1` through `ImageRef8`:

```json
{
  "workflow": "MiniMaxH3_Api_Bible",
  "parameters": {
    "Duration": 5,
    "LowDef": true,
    "OutputPath": "videos/minimax-h3.mp4",
    "Prompt": "Ocean waves at night with distant thunder"
  }
}
```

The workflow saves the generated video to the exact filename in `OutputPath`.

## Recommended app flow

1. Call `GET /simple-api/workflow/list` and select a workflow.
2. Upload files required by its parameters and retain each returned `filename`.
3. Build `parameters` from the catalog, including all required entries and only
   the optional entries the user supplied.
4. Call `POST /simple-api/workflow/run` and retain `prompt_id` and `urls`.
5. Follow `urls.events` for live progress and `urls.status` for authoritative state.
6. Browse `GET /simple-api/output` and download the result with
   `GET /simple-api/output/download`.

For agents: never invent workflow or parameter names, never send local absolute
paths, and prefer the workflow discovery response over this static catalog.

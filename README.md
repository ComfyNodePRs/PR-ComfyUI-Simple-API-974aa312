# ComfyUI Simple API

A ComfyUI custom-node plugin that adds a small HTTP API to the existing
ComfyUI server. It provides routes for uploading arbitrary files into ComfyUI's
input directory and browsing or downloading files from its output directory.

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

The request must contain one file part named `file`. Files of any content type
are accepted and streamed to ComfyUI's configured input directory. The saved
name is a UUID followed by all suffixes from the original basename.

Example:

```bash
curl -F "file=@archive.tar.gz" \
  http://192.168.1.50:8188/simple-api/input/upload
```

Successful response (`201 Created`):

```json
{"filename":"550e8400-e29b-41d4-a716-446655440000.tar.gz"}
```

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

## Development

Install the development dependencies and run the isolated tests:

```bash
uv sync
uv run pytest
```

The tests use a temporary `aiohttp` application and do not start ComfyUI.

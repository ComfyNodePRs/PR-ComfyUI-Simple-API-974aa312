import importlib.util
from pathlib import Path
import re
import sys
from types import ModuleType, SimpleNamespace

from aiohttp import FormData, web
import pytest

from api import (
    CHUNK_SIZE,
    INPUT_UPLOAD_PATH,
    OUTPUT_DOWNLOAD_PATH,
    OUTPUT_PATH,
    WORKFLOW_JOB_EVENTS_PATH,
    WORKFLOW_LIST_PATH,
    WORKFLOW_QUEUE_JOB_PATH,
    WORKFLOW_QUEUE_PATH,
    WORKFLOW_QUEUE_PAUSE_PATH,
    WORKFLOW_QUEUE_RESUME_PATH,
    WORKFLOW_QUEUE_RUN_PATH,
    WORKFLOW_RUN_PATH,
    complete_extension,
    register_routes,
)


ROOT = Path(__file__).parents[1]
UUID_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
)


def create_app(
    input_directory: Path,
    *,
    output_directory: Path | None = None,
    client_max_size: int = CHUNK_SIZE * 2,
) -> web.Application:
    output_directory = output_directory or input_directory
    routes = web.RouteTableDef()
    register_routes(
        routes,
        lambda: str(input_directory),
        lambda: str(output_directory),
        lambda directory, target: Path(target).resolve().is_relative_to(
            Path(directory).resolve()
        ),
    )
    application = web.Application(client_max_size=client_max_size)
    application.add_routes(routes)
    return application


def test_plugin_entrypoint_registers_route_and_exports_empty_mapping(monkeypatch) -> None:
    routes = web.RouteTableDef()
    folder_paths = ModuleType("folder_paths")
    folder_paths.get_input_directory = lambda: "/unused"
    folder_paths.get_output_directory = lambda: "/unused-output"
    folder_paths.is_within_directory = lambda directory, target: True
    server = ModuleType("server")
    server.PromptServer = SimpleNamespace(instance=SimpleNamespace(routes=routes))
    monkeypatch.setitem(sys.modules, "folder_paths", folder_paths)
    monkeypatch.setitem(sys.modules, "server", server)

    module_name = "simple_api_plugin_test"
    spec = importlib.util.spec_from_file_location(
        module_name,
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, module_name, module)
    spec.loader.exec_module(module)

    assert module.NODE_CLASS_MAPPINGS == {}
    assert module.__all__ == ["NODE_CLASS_MAPPINGS"]
    assert [(route.method, route.path) for route in routes] == [
        ("POST", INPUT_UPLOAD_PATH),
        ("GET", OUTPUT_PATH),
        ("GET", OUTPUT_DOWNLOAD_PATH),
        ("GET", WORKFLOW_LIST_PATH),
        ("GET", WORKFLOW_JOB_EVENTS_PATH),
        ("POST", WORKFLOW_QUEUE_PATH),
        ("GET", WORKFLOW_QUEUE_PATH),
        ("DELETE", WORKFLOW_QUEUE_PATH),
        ("DELETE", WORKFLOW_QUEUE_JOB_PATH),
        ("POST", WORKFLOW_QUEUE_RUN_PATH),
        ("POST", WORKFLOW_QUEUE_PAUSE_PATH),
        ("POST", WORKFLOW_QUEUE_RESUME_PATH),
        ("POST", WORKFLOW_RUN_PATH),
    ]


@pytest.mark.parametrize(
    "original, extension",
    [
        ("photo.jpg", ".jpg"),
        ("archive.tar.gz", ".tar.gz"),
        ("dataset.backup.zip", ".backup.zip"),
        ("README", ""),
        (".env", ""),
        ("../folder/archive.tar.gz", ".tar.gz"),
        (r"C:\folder\archive.tar.gz", ".tar.gz"),
    ],
)
def test_complete_extension(original: str, extension: str) -> None:
    assert complete_extension(original) == extension


@pytest.mark.parametrize(
    "original, expected_extension",
    [
        ("photo.jpg", ".jpg"),
        ("archive.tar.gz", ".tar.gz"),
        ("dataset.backup.zip", ".backup.zip"),
        ("README", ""),
        (".env", ""),
        ("../folder/archive.tar.gz", ".tar.gz"),
        (r"C:\folder\archive.tar.gz", ".tar.gz"),
    ],
)
async def test_upload_preserves_bytes_and_complete_extension(
    aiohttp_client,
    tmp_path: Path,
    original: str,
    expected_extension: str,
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    contents = b"\x00\x01binary contents\xff"
    form = FormData()
    form.add_field(
        "file", contents, filename=original, content_type="application/octet-stream"
    )

    response = await client.post(INPUT_UPLOAD_PATH, data=form)

    assert response.status == 201
    filename = (await response.json())["filename"]
    assert UUID_PATTERN.match(filename)
    assert filename.endswith(expected_extension)
    assert (tmp_path / filename).read_bytes() == contents


async def test_upload_uses_input_relative_query_path(
    aiohttp_client, tmp_path: Path
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    contents = b"nested contents"
    form = FormData()
    form.add_field("file", contents, filename="original.jpg")

    response = await client.post(
        INPUT_UPLOAD_PATH,
        params={"path": r"references\session\photo.png"},
        data=form,
    )

    assert response.status == 201
    assert await response.json() == {
        "filename": "references/session/photo.png"
    }
    assert (tmp_path / "references" / "session" / "photo.png").read_bytes() == (
        contents
    )


async def test_upload_overwrites_existing_destination(
    aiohttp_client, tmp_path: Path
) -> None:
    destination = tmp_path / "references" / "photo.png"
    destination.parent.mkdir()
    destination.write_bytes(b"old contents")
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("file", b"new contents", filename="original.jpg")

    response = await client.post(
        INPUT_UPLOAD_PATH, params={"path": "references/photo.png"}, data=form
    )

    assert response.status == 201
    assert destination.read_bytes() == b"new contents"


@pytest.mark.parametrize(
    "path",
    [
        "",
        ".",
        "folder/",
        "../outside.png",
        "folder/../../outside.png",
        "/outside.png",
        r"C:\outside.png",
    ],
)
async def test_upload_rejects_invalid_input_path(
    aiohttp_client, tmp_path: Path, path: str
) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("file", b"contents", filename="original.png")

    response = await client.post(INPUT_UPLOAD_PATH, params={"path": path}, data=form)

    assert response.status == 400
    assert await response.json() == {"error": "Invalid input path"}
    assert list(tmp_path.glob(".simple-api-upload-*")) == []


async def test_upload_rejects_directory_destination(
    aiohttp_client, tmp_path: Path
) -> None:
    (tmp_path / "folder").mkdir()
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("file", b"contents", filename="original.png")

    response = await client.post(
        INPUT_UPLOAD_PATH, params={"path": "folder"}, data=form
    )

    assert response.status == 400
    assert await response.json() == {"error": "Invalid input path"}
    assert list(tmp_path.glob(".simple-api-upload-*")) == []


async def test_upload_rejects_symlink_escape(
    aiohttp_client, tmp_path: Path
) -> None:
    input_directory = tmp_path / "input"
    outside_directory = tmp_path / "outside"
    input_directory.mkdir()
    outside_directory.mkdir()
    (input_directory / "escape").symlink_to(outside_directory)
    client = await aiohttp_client(create_app(input_directory))
    form = FormData()
    form.add_field("file", b"secret", filename="original.png")

    response = await client.post(
        INPUT_UPLOAD_PATH, params={"path": "escape/photo.png"}, data=form
    )

    assert response.status == 400
    assert await response.json() == {"error": "Invalid input path"}
    assert not (outside_directory / "photo.png").exists()
    assert list(input_directory.glob(".simple-api-upload-*")) == []


async def test_upload_streams_large_arbitrary_file(aiohttp_client, tmp_path: Path) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    contents = b"x" * (CHUNK_SIZE + 17)
    form = FormData()
    form.add_field(
        "file", contents, filename="payload.bin", content_type="application/octet-stream"
    )

    response = await client.post(INPUT_UPLOAD_PATH, data=form)

    assert response.status == 201
    filename = (await response.json())["filename"]
    assert (tmp_path / filename).read_bytes() == contents


async def test_upload_accepts_empty_file(aiohttp_client, tmp_path: Path) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("file", b"", filename="empty.txt", content_type="text/plain")

    response = await client.post(INPUT_UPLOAD_PATH, data=form)

    assert response.status == 201
    filename = (await response.json())["filename"]
    assert (tmp_path / filename).read_bytes() == b""


async def test_upload_honors_comfyui_size_limit(aiohttp_client, tmp_path: Path) -> None:
    client = await aiohttp_client(create_app(tmp_path, client_max_size=5))
    form = FormData()
    form.add_field("file", b"123456", filename="too-large.bin")

    response = await client.post(INPUT_UPLOAD_PATH, data=form)

    assert response.status == 413
    assert list(tmp_path.glob(".simple-api-upload-*")) == []


async def test_upload_rejects_non_multipart_request(aiohttp_client, tmp_path: Path) -> None:
    client = await aiohttp_client(create_app(tmp_path))

    response = await client.post(INPUT_UPLOAD_PATH, data=b"not multipart")

    assert response.status == 400
    assert await response.json() == {"error": "Invalid multipart upload"}


async def test_upload_requires_file_part(aiohttp_client, tmp_path: Path) -> None:
    client = await aiohttp_client(create_app(tmp_path))
    form = FormData()
    form.add_field("file", "not a file")
    form.add_field("other", b"contents", filename="other.txt")

    response = await client.post(INPUT_UPLOAD_PATH, data=form)

    assert response.status == 400
    assert await response.json() == {
        "error": "Multipart file field 'file' is required"
    }


async def test_upload_returns_sanitized_error_when_storage_fails(
    aiohttp_client, tmp_path: Path, caplog
) -> None:
    missing_directory = tmp_path / "missing"
    client = await aiohttp_client(create_app(missing_directory))
    form = FormData()
    form.add_field("file", b"contents", filename="photo.jpg")

    response = await client.post(INPUT_UPLOAD_PATH, data=form)

    assert response.status == 500
    assert await response.json() == {"error": "Failed to store uploaded file"}
    assert "Failed to store upload" in caplog.text


async def test_list_output_root_returns_sorted_typed_entries(
    aiohttp_client, tmp_path: Path
) -> None:
    output_directory = tmp_path / "output"
    output_directory.mkdir()
    (output_directory / "zeta.png").write_bytes(b"image")
    (output_directory / ".hidden").write_text("hidden")
    (output_directory / "album").mkdir()
    (output_directory / "album" / "nested.png").write_bytes(b"nested")
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )

    response = await client.get(OUTPUT_PATH)

    assert response.status == 200
    assert await response.json() == {
        "path": "",
        "entries": [
            {"name": ".hidden", "path": ".hidden", "type": "file"},
            {"name": "album", "path": "album", "type": "folder"},
            {"name": "zeta.png", "path": "zeta.png", "type": "file"},
        ],
    }


async def test_list_output_nested_folder_is_non_recursive(
    aiohttp_client, tmp_path: Path
) -> None:
    output_directory = tmp_path / "output"
    nested_directory = output_directory / "album"
    nested_directory.mkdir(parents=True)
    (nested_directory / "image.png").write_bytes(b"image")
    (nested_directory / "deeper").mkdir()
    (nested_directory / "deeper" / "ignored.png").write_bytes(b"ignored")
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )

    response = await client.get(OUTPUT_PATH, params={"path": "album"})

    assert response.status == 200
    assert await response.json() == {
        "path": "album",
        "entries": [
            {"name": "deeper", "path": "album/deeper", "type": "folder"},
            {"name": "image.png", "path": "album/image.png", "type": "file"},
        ],
    }


async def test_list_output_empty_folder(aiohttp_client, tmp_path: Path) -> None:
    output_directory = tmp_path / "output"
    (output_directory / "empty").mkdir(parents=True)
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )

    response = await client.get(OUTPUT_PATH, params={"path": "empty"})

    assert response.status == 200
    assert await response.json() == {"path": "empty", "entries": []}


async def test_download_output_file(aiohttp_client, tmp_path: Path) -> None:
    output_directory = tmp_path / "output"
    nested_directory = output_directory / "album"
    nested_directory.mkdir(parents=True)
    contents = b"\x00binary contents\xff"
    (nested_directory / "image with spaces.png").write_bytes(contents)
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )

    response = await client.get(
        OUTPUT_DOWNLOAD_PATH, params={"path": "album/image with spaces.png"}
    )

    assert response.status == 200
    assert await response.read() == contents
    assert response.headers["Content-Disposition"] == (
        'attachment; filename="image%20with%20spaces.png"'
    )
    assert response.headers["X-Content-Type-Options"] == "nosniff"


@pytest.mark.parametrize(
    ("path", "expected_status", "expected_error"),
    [
        ("missing", 404, "Output path not found"),
        ("file.txt", 400, "Output path is not a folder"),
        ("../outside", 400, "Invalid output path"),
        ("/outside", 400, "Invalid output path"),
    ],
)
async def test_list_output_rejects_invalid_targets(
    aiohttp_client,
    tmp_path: Path,
    path: str,
    expected_status: int,
    expected_error: str,
) -> None:
    output_directory = tmp_path / "output"
    output_directory.mkdir()
    (output_directory / "file.txt").write_text("contents")
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )

    response = await client.get(OUTPUT_PATH, params={"path": path})

    assert response.status == expected_status
    assert await response.json() == {"error": expected_error}


@pytest.mark.parametrize(
    ("path", "expected_status", "expected_error"),
    [
        (None, 400, "Output file path is required"),
        ("missing.txt", 404, "Output file not found"),
        ("folder", 400, "Output path is not a file"),
        ("../outside.txt", 400, "Invalid output path"),
        ("/outside.txt", 400, "Invalid output path"),
    ],
)
async def test_download_output_rejects_invalid_targets(
    aiohttp_client,
    tmp_path: Path,
    path: str | None,
    expected_status: int,
    expected_error: str,
) -> None:
    output_directory = tmp_path / "output"
    (output_directory / "folder").mkdir(parents=True)
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )
    params = {} if path is None else {"path": path}

    response = await client.get(OUTPUT_DOWNLOAD_PATH, params=params)

    assert response.status == expected_status
    assert await response.json() == {"error": expected_error}


async def test_output_routes_reject_symlink_escape(
    aiohttp_client, tmp_path: Path
) -> None:
    output_directory = tmp_path / "output"
    output_directory.mkdir()
    outside_file = tmp_path / "outside.txt"
    outside_file.write_text("secret")
    (output_directory / "escape.txt").symlink_to(outside_file)
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )

    listing = await client.get(OUTPUT_PATH)
    download = await client.get(
        OUTPUT_DOWNLOAD_PATH, params={"path": "escape.txt"}
    )

    assert listing.status == 200
    assert await listing.json() == {"path": "", "entries": []}
    assert download.status == 400
    assert await download.json() == {"error": "Invalid output path"}


async def test_list_output_returns_sanitized_error(
    aiohttp_client, tmp_path: Path, monkeypatch, caplog
) -> None:
    output_directory = tmp_path / "output"
    output_directory.mkdir()
    client = await aiohttp_client(
        create_app(tmp_path / "input", output_directory=output_directory)
    )

    def fail_to_scan(path):
        raise OSError("private filesystem details")

    monkeypatch.setattr("api.os.scandir", fail_to_scan)

    response = await client.get(OUTPUT_PATH)

    assert response.status == 500
    assert await response.json() == {"error": "Failed to list output path"}
    assert "Failed to list output path" in caplog.text

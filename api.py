"""HTTP routes provided by the Simple API plugin."""

from collections.abc import Callable
import logging
import os
from pathlib import Path
from pathlib import PurePosixPath, PureWindowsPath
import stat
from uuid import uuid4

from aiohttp import web
from aiohttp.helpers import content_disposition_header


CHUNK_SIZE = 1024 * 1024
INPUT_UPLOAD_PATH = "/simple-api/input/upload"
OUTPUT_PATH = "/simple-api/output"
OUTPUT_DOWNLOAD_PATH = "/simple-api/output/download"
logger = logging.getLogger(__name__)


def complete_extension(filename: str | None) -> str:
    """Return all suffixes while treating a simple dotfile as extensionless."""

    if not filename:
        return ""

    basename = filename.replace("\\", "/").rsplit("/", 1)[-1]
    return "".join(Path(basename).suffixes)


def error_response(message: str, status: int) -> web.Response:
    return web.json_response({"error": message}, status=status)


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


def register_routes(
    routes: web.RouteTableDef,
    get_input_directory: Callable[[], str],
    get_output_directory: Callable[[], str],
    is_within_directory: Callable[[str, str], bool],
) -> None:
    """Register the plugin's routes on ComfyUI's route table."""

    @routes.post(INPUT_UPLOAD_PATH)
    async def upload(request: web.Request) -> web.Response:
        try:
            multipart = await request.multipart()
            file_part = None

            async for part in multipart:
                if part.name == "file" and part.filename is not None:
                    file_part = part
                    break
        except (AssertionError, ValueError, web.HTTPBadRequest):
            return error_response("Invalid multipart upload", 400)

        if file_part is None:
            return error_response("Multipart file field 'file' is required", 400)

        generated_filename = f"{uuid4()}{complete_extension(file_part.filename)}"
        destination = Path(get_input_directory()) / generated_filename
        uploaded_size = 0

        try:
            with destination.open("wb") as output:
                while chunk := await file_part.read_chunk(size=CHUNK_SIZE):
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
            logger.exception("Failed to store upload at %s", destination)
            return error_response("Failed to store uploaded file", 500)

        return web.json_response({"filename": generated_filename}, status=201)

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

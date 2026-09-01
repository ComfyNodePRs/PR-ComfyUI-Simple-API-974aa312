"""Provide the ComfyUI modules needed while pytest imports the plugin package."""

import sys
from types import ModuleType, SimpleNamespace

from aiohttp import web


folder_paths = ModuleType("folder_paths")
folder_paths.get_input_directory = lambda: "/unused"
folder_paths.get_output_directory = lambda: "/unused-output"
folder_paths.is_within_directory = lambda directory, target: True
server = ModuleType("server")
server.PromptServer = SimpleNamespace(
    instance=SimpleNamespace(routes=web.RouteTableDef())
)

sys.modules.setdefault("folder_paths", folder_paths)
sys.modules.setdefault("server", server)

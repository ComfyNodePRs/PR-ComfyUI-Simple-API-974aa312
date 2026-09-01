"""ComfyUI entry point for the Simple API plugin."""

import folder_paths
from server import PromptServer

from .api import register_routes


register_routes(
    PromptServer.instance.routes,
    folder_paths.get_input_directory,
    folder_paths.get_output_directory,
    folder_paths.is_within_directory,
)

NODE_CLASS_MAPPINGS = {}

__all__ = ["NODE_CLASS_MAPPINGS"]

"""ComfyUI entry point for the Simple API plugin."""

import folder_paths
from server import PromptServer

if __package__:
    from .api import register_routes
else:
    from api import register_routes


register_routes(
    PromptServer.instance.routes,
    folder_paths.get_input_directory,
    folder_paths.get_output_directory,
    folder_paths.is_within_directory,
    PromptServer.instance,
)

NODE_CLASS_MAPPINGS = {}

__all__ = ["NODE_CLASS_MAPPINGS"]

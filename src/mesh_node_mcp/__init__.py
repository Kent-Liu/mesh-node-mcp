from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("mesh-node-mcp")
except PackageNotFoundError:
    __version__ = "0.0.0"

SERVER_NAME = "mesh-node-mcp"

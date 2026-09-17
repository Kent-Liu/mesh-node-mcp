from __future__ import annotations

import argparse
import contextlib
import sys

import anyio

from mesh_node_mcp import __version__
from mesh_node_mcp.config import ConfigError, load_config, resolve_config_path, resolve_tokens
from mesh_node_mcp.health import check_health, health_file_path


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="mesh-node-mcp")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="run the MCP server")
    serve.add_argument("--config", help="path to config.yaml")

    check = sub.add_parser("check-config", help="validate the configuration and exit")
    check.add_argument("--config", help="path to config.yaml")

    sub.add_parser("healthcheck", help="exit 0 if the running service is healthy")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)

    if args.command == "healthcheck":
        healthy, detail = check_health(health_file_path())
        print(detail)
        return 0 if healthy else 1

    path = resolve_config_path(args.config)
    try:
        config = load_config(path)
        resolve_tokens(config.auth)
        from mesh_node_mcp.mcp.tools import validate_disabled_tools

        validate_disabled_tools(config.safety)
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.command == "check-config":
        print(f"configuration OK: {path}")
        return 0

    from mesh_node_mcp.app import serve
    from mesh_node_mcp.logging_setup import configure_logging

    configure_logging(config.logging)
    with contextlib.suppress(KeyboardInterrupt):
        anyio.run(serve, config)
    return 0


if __name__ == "__main__":
    sys.exit(main())

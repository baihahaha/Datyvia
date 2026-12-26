"""Local administration. Consumers use the REST API."""

from __future__ import annotations

import argparse
import sys

from .core.errors import DatyviaError
from .platform.identity import Caller
from .platform.runtime import Runtime

LOCAL_ADMIN = Caller("local", "local-cli", True)


def main() -> None:
    parser = argparse.ArgumentParser(prog="datyvia", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("init", help="create the first administrator and print its token once")
    p.add_argument("--name", default="admin")
    p = sub.add_parser("token", help="replace the token of a user or service")
    p.add_argument("name")
    p = sub.add_parser("add-source", help="register a source, check it and scan it")
    p.add_argument("name")
    p.add_argument("plugin")
    p.add_argument("--secret", action="append", default=[], metavar="KEY=env:NAME")
    p = sub.add_parser("scan", help="scan a source, or all of them")
    p.add_argument("name", nargs="?")
    p = sub.add_parser("serve", help="run the API and web interface")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()

    if args.command == "serve":
        import uvicorn

        from .api.app import create_app
        uvicorn.run(create_app(), host=args.host, port=args.port)
        return

    rt = Runtime.default()
    try:
        _run(rt, args)
    except DatyviaError as e:
        sys.exit(f"{e.code}: {e.message}")
    finally:
        rt.close()


def _run(rt: Runtime, args: argparse.Namespace) -> None:
    if args.command == "init":
        _, token = rt.identity.create(args.name, "user", is_admin=True)
        print(f"Administrator '{args.name}' created. This token is shown once:\n{token}")
    elif args.command == "token":
        print(rt.identity.rotate(args.name))
    elif args.command == "add-source":
        secrets = dict(s.split("=", 1) for s in args.secret if "=" in s)
        rt.connector.validate_registration(args.plugin, {}, secrets)
        source_id = rt.catalog.register_source(LOCAL_ADMIN, args.name, args.plugin, {}, secrets)
        for warning in rt.connector.check(rt.catalog.source_ref(source_id)).get("warnings", []):
            print(f"warning: {warning}")
        print(f"{args.name} ({source_id}): {rt.catalog.scan(source_id, rt.connector)}")
    elif args.command == "scan":
        sources = [s for s in rt.catalog.list_sources(LOCAL_ADMIN) if args.name in (None, s["name"])]
        if not sources:
            sys.exit("no matching source")
        for s in sources:
            print(f"{s['name']}: {rt.catalog.scan(s['id'], rt.connector)}")


if __name__ == "__main__":
    main()

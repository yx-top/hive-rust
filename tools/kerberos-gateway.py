"""Thrift SASL GSSAPI gateway. Accept only Kerberos with RFC 4752 privacy.
Every accepted principal has its own server-side mTLS identity, verified by
the native HS2 or HMS access policy. The gateway never accepts passwords.
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import signal
import ssl
import struct
import sys
import gssapi

MAX_FRAME = 0xffffff
MAX_TOKEN = 1024 * 1024


def require(test):
    if not test:
        raise ValueError("authentication or framing rejected")


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result)
        result[key] = value
    return result


def load_identities(path):
    config = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)
    result, certs = {}, set()
    for principal, pair in config["principals"].items():
        require("@" in principal and set(pair) == {"cert", "key"})
        context = ssl.create_default_context(cafile=config["backend_ca"])
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(pair["cert"], pair["key"])
        der = ssl.PEM_cert_to_DER_cert(Path(pair["cert"]).read_text(encoding="ascii"))
        require(der not in certs)
        certs.add(der)
        result[principal] = context
    require(result)
    return result


async def token(reader):
    status, size = struct.unpack("!BI", await reader.readexactly(5))
    require(size <= MAX_TOKEN)
    return status, await reader.readexactly(size)


async def send(writer, status, data=b""):
    writer.write(struct.pack("!BI", status, len(data)) + data)
    await writer.drain()


async def negotiate(reader, writer, credentials, identities):
    require(await token(reader) == (1, b"GSSAPI"))
    context = gssapi.SecurityContext(creds=credentials, usage="accept")
    for _ in range(8):
        status, data = await token(reader)
        require(status == 2)
        if context.complete:
            require(not data)
            break
        output = await asyncio.to_thread(context.step, data)
        if output:
            await send(writer, 2, output)
        elif context.complete:
            break
        else:
            await send(writer, 2)
    require(context.complete and context.mech == gssapi.MechType.kerberos)
    flags = context.actual_flags
    for name in ("integrity", "confidentiality", "mutual_authentication", "out_of_sequence_detection"):
        require(getattr(gssapi.RequirementFlag, name) in flags)
    principal = str(context.initiator_name)
    require(principal in identities)
    await send(writer, 2, context.wrap(b"\x04\xff\xff\xff", encrypt=False).message)
    status, data = await token(reader)
    require(status in (2, 5))
    choice = context.unwrap(data).message
    require(len(choice) >= 4 and choice[0] == 4)
    require(choice[4:] in (b"", principal.encode("utf-8")))
    peer_max = int.from_bytes(choice[1:4], "big")
    size = context.get_wrap_size_limit(min(peer_max, 65536), encrypted=True)
    require(size >= 256)
    return context, identities[principal], size


async def relay(reader, writer, context, encrypt, max_plain, timeout):
    while True:
        if encrypt:
            block = await asyncio.wait_for(reader.read(max_plain), timeout)
            if not block:
                return
            result = context.wrap(block, encrypt=True)
            require(result.encrypted)
            writer.write(struct.pack("!I", len(result.message)) + result.message)
        else:
            header = await asyncio.wait_for(reader.readexactly(4), timeout)
            size, = struct.unpack("!I", header)
            require(0 < size <= MAX_FRAME)
            result = context.unwrap(await asyncio.wait_for(reader.readexactly(size), timeout))
            require(result.encrypted and result.message)
            writer.write(result.message)
        await asyncio.wait_for(writer.drain(), timeout)


async def serve(args):
    identities = load_identities(args.policy)
    service = gssapi.Name(args.principal, name_type=gssapi.NameType.kerberos_principal)
    credentials = gssapi.Credentials(name=service, usage="accept", mechs=[gssapi.MechType.kerberos])
    tasks = set()

    async def handle(reader, writer):
        if len(tasks) >= args.max_connections:
            writer.close()
            return
        task = asyncio.current_task()
        tasks.add(task)
        upstream, pipes = None, []
        try:
            context, tls, size = await asyncio.wait_for(negotiate(reader, writer, credentials, identities), 12)
            backend, upstream = await asyncio.wait_for(asyncio.open_connection(
                args.backend, args.backend_port, ssl=tls, server_hostname=args.backend_name or args.backend), 10)
            await send(writer, 5)
            pipes = [asyncio.create_task(relay(reader, upstream, context, False, size, args.timeout)),
                     asyncio.create_task(relay(backend, writer, context, True, size, args.timeout))]
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        except Exception as exc:
            # No principal, key material, query or exception messages in diagnostics.
            print("connection rejected", type(exc).__name__, file=sys.stderr)
            if upstream is None:
                try:
                    await send(writer, 3, b"authentication failed")
                except OSError:
                    pass
        finally:
            for pipe in pipes:
                pipe.cancel()
            if pipes:
                await asyncio.gather(*pipes, return_exceptions=True)
            if upstream:
                upstream.close()
            writer.close()
            tasks.discard(task)

    listener = await asyncio.start_server(handle, args.host, args.port, backlog=64)
    print("listening", listener.sockets[0].getsockname()[1], flush=True)
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    async with listener:
        await stop.wait()
    for task in list(tasks):
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=10001, type=int)
    parser.add_argument("--principal", required=True)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--backend", default="127.0.0.1")
    parser.add_argument("--backend-port", type=int, default=10000)
    parser.add_argument("--backend-name")
    parser.add_argument("--max-connections", default=16, type=int, choices=range(1, 513), metavar="N")
    parser.add_argument("--timeout", default=360, type=int)
    options = parser.parse_args()
    require(1 <= options.timeout <= 3600 and os.getenv("KRB5_KTNAME"))
    asyncio.run(serve(options))

"""Optional App sender. The transfer proof stays in a private local directory."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import stat
import tarfile
import tempfile
from urllib.parse import urlsplit


def release_entry(entry):
    name = Path(entry.name).name.lower()
    if name in {".git", ".svn", ".hg", ".env", ".ssh", ".aws", ".npmrc"} or name.startswith(".env."):
        raise ValueError("Remove private state from the release directory")
    if not (entry.isfile() or entry.isdir()):
        raise ValueError("Only regular files and directories can be packaged")
    entry.uid = entry.gid = 0
    entry.uname = entry.gname = ""
    entry.mode &= 0o777
    return entry


def describe(state):
    digest = hashlib.sha256()
    with (state / "payload").open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
        length = stream.tell()
    proof = secrets.token_hex(32).encode("ascii")
    (state / "proof").write_bytes(proof)
    return {"state": str(state), "compressed_size_bytes": length, "sha256": digest.hexdigest(),
            "proof_sha256": hashlib.sha256(proof).hexdigest()}


def prepare(source):
    if source.is_symlink() or not (source.is_dir() or source.is_file()):
        raise ValueError("Choose a release directory or regular archive")
    state = Path(tempfile.mkdtemp(prefix="pioneer-app-"))
    try:
        payload = state / "payload"
        if source.is_dir():
            if source.resolve() in state.resolve().parents:
                raise ValueError("Set TMPDIR outside the release directory")
            with tarfile.open(payload, "w:gz", format=tarfile.GNU_FORMAT) as archive:
                archive.add(source, arcname="app", filter=release_entry)
        else:
            shutil.copyfile(source, payload)
        return describe(state)
    except BaseException:
        shutil.rmtree(state)
        raise


def send(state, origin, package_id, offset, chunk_bytes):
    url = urlsplit(origin)
    if not url.hostname or url.username is not None or url.path not in ("", "/") or url.query or url.fragment:
        raise ValueError("Use the trusted Gateway origin without a path or credentials")
    if url.scheme == "https":
        connection = http.client.HTTPSConnection
    elif url.scheme == "http" and url.hostname in {"127.0.0.1", "::1"}:
        connection = http.client.HTTPConnection
    else:
        raise ValueError("Use HTTPS for a remote Gateway")
    if not re.fullmatch("[a-f0-9]{64}", package_id) or chunk_bytes < 1:
        raise ValueError("Check package_id and chunk_bytes")
    proof = (state / "proof").read_text("ascii")
    if not re.fullmatch("[a-f0-9]{64}", proof):
        raise ValueError("Invalid sender state")
    with (state / "payload").open("rb") as stream:
        if not 0 <= offset <= os.fstat(stream.fileno()).st_size:
            raise ValueError("Use received_bytes from the Gateway")
        stream.seek(offset)
        client = connection(url.hostname, url.port, timeout=45)
        try:
            while True:
                data = stream.read(min(chunk_bytes, 1024 * 1024))
                if not data:
                    return {"received_bytes": offset}
                client.request("PUT", "/storage/app-packages/" + package_id, body=data,
                               headers={"Authorization": "Bearer " + proof, "Upload-Offset": str(offset),
                                        "Content-Type": "application/octet-stream"})
                reply = client.getresponse()
                if reply.status != 200:
                    raise RuntimeError(f"HTTP {reply.status}. Refresh the upload offset and proof.")
                offset += len(data)
                if json.loads(reply.read(4096))["received_bytes"] != offset:
                    raise RuntimeError("Refresh the upload offset")
        finally:
            client.close()


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("prepare").add_argument("source", type=Path)
    commands.add_parser("resume").add_argument("state", type=Path)
    commands.add_parser("clean").add_argument("state", type=Path)
    upload = commands.add_parser("send")
    upload.add_argument("state", type=Path)
    upload.add_argument("origin")
    upload.add_argument("package_id")
    upload.add_argument("offset", type=int)
    upload.add_argument("chunk_bytes", type=int)
    args = parser.parse_args()
    if args.action == "prepare":
        result = prepare(args.source)
    else:
        state = args.state
        if (not state.name.startswith("pioneer-app-") or state.is_symlink()
                or any((state / part).is_symlink() for part in ("payload", "proof"))
                or (os.name == "posix" and (state.stat().st_uid != os.getuid()
                    or stat.S_IMODE(state.stat().st_mode) != 0o700))):
            raise ValueError("Use your private sender directory")
        if args.action == "resume":
            result = describe(state)
        elif args.action == "send":
            result = send(state, args.origin, args.package_id, args.offset, args.chunk_bytes)
        else:
            (state / "proof").unlink()
            (state / "payload").unlink()
            state.rmdir()
            result = {"cleaned": True}
    print(json.dumps(result))


if __name__ == "__main__":
    main()

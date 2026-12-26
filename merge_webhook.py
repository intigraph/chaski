"""Admit one raw pull request delivery from a fixed, trusted ingress route."""
import argparse
import datetime as dt
import fcntl
import hashlib
import hmac
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import uuid

import yaml

import pr_lifecycle as lifecycle

MAX_BODY = 1024 * 1024


def private_file(path: Path, limit: int) -> bytes:
    if not path.is_absolute():
        raise ValueError
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or info.st_nlink != 1):
            raise ValueError
        data = stream.read(limit + 1)
        if len(data) > limit:
            raise ValueError
        return data


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def reject_constant(value):
    raise ValueError


def verify(cfg, secret, headers, raw):
    if len(raw) > MAX_BODY or len(secret) < 32 or not secret.strip():
        raise ValueError
    provider = cfg.provider
    prefix = provider.webhook_prefix
    if any(name in headers for name in provider.webhook_foreign_headers):
        raise ValueError
    signature = headers[provider.webhook_signature]
    mac = provider.webhook_digest_prefix + hmac.digest(secret, raw, "sha256").hex()
    if not hmac.compare_digest(mac, signature) or headers[prefix + "EVENT"] != "pull_request":
        raise ValueError
    delivery = headers[prefix + "DELIVERY"]
    if str(uuid.UUID(delivery)) != delivery:
        raise ValueError

    event = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=reject_constant)
    pr = event["pull_request"]
    number = event.get("number", pr["number"])
    if (type(number) is not int or number != pr["number"] or not isinstance(pr["head"]["ref"], str)
            or not pr["head"]["ref"] or not isinstance(pr["title"], str)
            or not isinstance(pr["user"]["login"], str)
            or (pr.get("body") is not None and not isinstance(pr["body"], str))):
        raise ValueError
    age = dt.datetime.now(dt.UTC) - lifecycle.timestamp(pr["merged_at"])
    if not dt.timedelta(seconds=-30) <= age <= dt.timedelta(minutes=5):
        raise ValueError
    # Share the consumer's repo, base, author, commit and item policy. The tick
    # resolves a job branch without an item, so this needs no forge access.
    if lifecycle.merge_references(cfg, event) is None:
        raise ValueError
    identity = f'{event["repository"]["full_name"]}#{number}'
    return delivery, hashlib.sha256(identity.encode()).hexdigest()


def publish(inbox, delivery, identity, raw):
    """Reserve both keys durably before making a complete delivery visible."""
    directory = os.open(inbox, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        # Delivery headers aren't signed. Also reserve the signed PR identity,
        # even after the consumer unlinks the payload.
        fcntl.flock(directory, fcntl.LOCK_EX)
        keys = (f".pr-{identity}", f".delivery-{delivery}")
        if any((inbox / key).exists() for key in keys):
            raise FileExistsError
        for key in keys:
            with (inbox / key).open("xb") as marker:
                marker.write(f"{delivery} {identity}\n".encode())
                marker.flush()
                os.fsync(marker.fileno())
        os.fsync(directory)
        with tempfile.NamedTemporaryFile(dir=inbox, prefix=".incoming-") as stage:
            stage.write(raw)
            stage.flush()
            os.fsync(stage.fileno())
            os.link(stage.name, inbox / f"webhook-{identity}.json")
        os.fsync(directory)
    finally:
        os.close(directory)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--forge", required=True, choices=("github", "forgejo"))
    parser.add_argument("--config", required=True)
    parser.add_argument("--secret-file", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        cfg = lifecycle.load_config(args.config)
        if cfg.forge != args.forge or not cfg.merge_inbox:
            raise ValueError
        inbox = Path(cfg.merge_inbox)
        info = inbox.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o700 or inbox.resolve() != inbox):
            raise ValueError
        lifecycle.check_merge_route(cfg, required=True)
        secret = private_file(args.secret_file, 4096).removesuffix(b"\n")
        raw = sys.stdin.buffer.read(MAX_BODY + 1)
        delivery, identity = verify(cfg, secret, os.environ, raw)
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError, OverflowError, yaml.YAMLError):
        print("merge webhook rejected", file=sys.stderr)
        return 1
    except OSError:
        print("merge webhook input unavailable", file=sys.stderr)
        return 2
    try:
        publish(inbox, delivery, identity, raw)
    except OSError:
        print("merge webhook duplicate or publication uncertain", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())

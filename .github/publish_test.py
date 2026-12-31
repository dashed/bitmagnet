#!/usr/bin/env python3
"""Exercise the two publish steps offline. Only the Docker replies and the passage of time are scripted."""

import json
import shutil
import subprocess
import tempfile
import textwrap
from pathlib import Path

WORKFLOWS = Path(__file__).resolve().parent / "workflows"
COMMIT, TREE = "1" * 40, "2" * 40
IMAGE, DIGEST = "sha256:" + "3" * 64, "sha256:" + "4" * 64

# A receipt is only possible after a pull by digest and an independent inspection of the tag.
# Use a file for the history because command substitutions run in subshells.
COMMANDS = r"""
sleep() { echo "wait $1" >> calls; }
docker() {
    case "$*" in
        "image tag "*" $tag")
            echo tag >> calls ;;
        "image push $tag")
            echo push >> calls
            [[ $scenario != push_error ]] ;;
        "buildx imagetools inspect $tag")
            echo read >> calls
            case "$(grep -c ^read calls)" in
                1) [[ $scenario == reused ]] && { echo "Digest: $digest_in_registry"; return; } ;;
                2) if [[ $scenario == other_error ]]; then echo "unavailable" >&2; return 1; fi ;;
            esac
            if ! grep -q '^pull$' calls && [[ $(grep -c ^read calls) -le $misses ]]; then
                echo "ERROR: $tag: not found" >&2
                return 1
            fi
            if [[ $scenario == missing_digest ]]; then
                echo "no digest"
            elif [[ $scenario == moved ]] && grep -q '^pull$' calls; then
                echo 'Digest: another'
            else
                echo "Digest: $digest_in_registry"
            fi ;;
        "buildx imagetools inspect $immutable")
            echo inspect >> calls
            [[ $scenario != immutable_error ]] ;;
        "image pull $immutable")
            echo pull >> calls
            [[ $scenario != pull_error ]] ;;
        "image inspect $immutable")
            echo identity >> calls
            cat image.json ;;
        *) echo unexpected >> calls; return 1 ;;
    esac
}
"""


def step(name):
    workflow = (WORKFLOWS / name).read_text()
    _, publish = workflow.split("      - name: Publish and verify immutable digest\n")
    _, script = publish.split("        run: |\n", 1)
    return textwrap.dedent(script.split("\n      - name: Upload publication receipt\n")[0])


def exercise(script, case, misses, ok, actions, image_key=None):
    repository = "registry.invalid/example"
    tag, immutable = repository + ":" + COMMIT, repository + "@" + DIGEST
    labels = {
        "org.opencontainers.image.revision": COMMIT,
        "io.bitmagnet.source-tree": TREE,
    }
    extra_config = {}
    if image_key is None:
        entrypoint = ["/usr/local/bin/bitmagnet-schema-migrator"]
        labels.update({
            "io.bitmagnet.schema-migrator-mode": "migration-only",
            "io.bitmagnet.schema-migrator-contract": "example",
        })
        expected_schema = "bitmagnet.schema-migrator-image-publication/v3"
    elif image_key == "graphql":
        entrypoint = ["/usr/local/bin/bitmagnet-graphql"]
        labels.update({
            "io.bitmagnet.graphql-mode": "read-default",
            "io.bitmagnet.graphql-read-contract": "read-only/v1",
            "io.bitmagnet.graphql-mutation-contract": "torrent-tags/opt-in-writer/v1",
            "io.bitmagnet.graphql-queue-mutation-contract": "queue-admin/opt-in-writer/v1",
            "io.bitmagnet.graphql-torrent-delete-mutation-contract": "torrent-delete/opt-in-blocking-writer/v1",
        })
        expected_schema = "bitmagnet.graphql-image-publication/v2"
    elif image_key == "process-torrent-batch":
        entrypoint = ["/usr/local/bin/bitmagnet-process-torrent-batch"]
        labels.update({
            "io.bitmagnet.queue-consumer": "process_torrent_batch",
            "io.bitmagnet.queue-consumer-contract": "process_torrent_batch/v1",
        })
        expected_schema = "bitmagnet.process-torrent-batch-image-publication/v1"
    elif image_key == "process-torrent-worker":
        entrypoint = ["/usr/local/bin/bitmagnet-process-torrent-worker"]
        labels.update({
            "io.bitmagnet.queue-consumer": "process_torrent",
            "io.bitmagnet.queue-consumer-contract": "process_torrent/v1",
        })
        expected_schema = "bitmagnet.process-torrent-worker-image-publication/v1"
    elif image_key == "dht-crawler":
        entrypoint = ["/usr/local/bin/bitmagnet-dht-crawler"]
        extra_config.update(StopSignal="SIGTERM", ExposedPorts={"3333/tcp": {}, "3334/udp": {}, "9090/tcp": {}})
        expected_schema = "bitmagnet.dht-crawler-image-publication/v1"
    else:
        entrypoint = [f"/usr/local/bin/bitmagnet-{image_key}"]
        expected_schema = f"bitmagnet.{image_key}-image-publication/v1"
    if case == "wrong_contract":
        labels.pop("io.bitmagnet.queue-consumer", None)
        labels.pop("io.bitmagnet.graphql-mode", None)
        extra_config.pop("StopSignal", None)
    config = dict(User="65532:65532", Entrypoint=entrypoint, Labels=labels,
                  Env=["BITMAGNET_SOURCE_COMMIT=" + COMMIT, "BITMAGNET_SOURCE_TREE=" + TREE], **extra_config)
    image = dict(Id="wrong" if case == "wrong" else IMAGE, RepoDigests=[immutable],
                 Os="linux", Architecture="amd64", Config=config)
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        for command in ("cat", "awk", "grep", "mktemp", "tee", "jq"):
            (root / command).symlink_to(shutil.which(command))
        (root / "image.json").write_text(json.dumps([image]))
        env = dict(PATH=work, TMPDIR=work, tag=tag, immutable=immutable, digest_in_registry=DIGEST,
                   scenario=case, misses=str(misses), IMAGE_REPOSITORY=repository, SOURCE_COMMIT=COMMIT,
                   SOURCE_TREE=TREE, EXPECTED_IMAGE_ID=IMAGE, EXPECTED_ARCHIVE_SHA256="5" * 64,
                   EXPECTED_CONTRACT="example", BUILDER_ATTEMPT="1", GITHUB_RUN_ATTEMPT="2",
                   GITHUB_SERVER_URL="https://example.invalid", GITHUB_REPOSITORY="example/project",
                   GITHUB_RUN_ID="31", GITHUB_OUTPUT="out", GITHUB_STEP_SUMMARY="summary")
        if image_key is not None:
            env["IMAGE_KEY"] = image_key
        result = subprocess.run(["/bin/bash", "-e", "-o", "pipefail", "-c", COMMANDS + script],
                                capture_output=True, text=True, timeout=10, cwd=root, env=env)
        history = (root / "calls").read_text().splitlines()
        receipt = root / "publication-receipt.json"
        outputs = (receipt.exists(), (root / "out").exists(), (root / "summary").exists())
        if history != actions or (result.returncode == 0) != ok or outputs != (ok, ok, ok):
            return f"{case} ({image_key}) got exit {result.returncode} and {history} with receipt={receipt.exists()}"
        if ok:
            if (root / "out").read_text().splitlines() != [f"digest={DIGEST}", f"immutable-ref={immutable}"]:
                return f"{case} ({image_key}) wrong digest outputs"
            got = json.loads(receipt.read_text())
            state = "reused" if case == "reused" else "pushed"
            fields = (got["schema"], got["tagState"], got["immutableRef"], got["imageId"],
                      got["builderAttempt"], got["publisherAttempt"])
            if fields != (expected_schema, state, immutable, IMAGE, 1, 2):
                return f"{case} ({image_key}) wrong receipt {fields}"


def main():
    pushed = ["read", "tag", "push"]
    visible = ["read", "inspect", "pull", "identity", "read"]
    waits = ["read", "wait 1", "read", "wait 2", "read", "wait 4"]
    cases = [
        ("reused", 0, True, visible),
        ("immediate", 1, True, pushed + visible),
        ("late", 2, True, pushed + waits[:2] + visible),
        ("last", 4, True, pushed + waits + visible),
        ("absent", 5, False, pushed + waits + ["read"]),
        ("other_error", 1, False, pushed + ["read"]),
        ("push_error", 1, False, pushed),
        ("missing_digest", 1, False, pushed + ["read"]),
        ("immutable_error", 1, False, pushed + visible[:2]),
        ("pull_error", 1, False, pushed + visible[:3]),
        ("wrong", 1, False, pushed + visible[:-1]),
        ("moved", 1, False, pushed + visible),
    ]
    rust_images = ("graphql", "process-torrent-batch", "process-torrent-worker", "dht-crawler")
    failed, total = [], 0
    rust_script = step("rust.yml")
    for image_key in rust_images:
        for case in cases:
            total += 1
            if error := exercise(rust_script, *case, image_key=image_key):
                failed.append(f"rust.yml {error}")
        total += 1
        if error := exercise(rust_script, "wrong_contract", 1, False, pushed + visible[:-1], image_key=image_key):
            failed.append(f"rust.yml {error}")
    total += 1
    if error := exercise(rust_script, "immediate", 1, False, pushed + visible[:-1], image_key="unknown"):
        failed.append(f"rust.yml {error}")
    migrator_script = step("schema-migrator.yml")
    for case in cases:
        total += 1
        if error := exercise(migrator_script, *case):
            failed.append(f"schema-migrator.yml {error}")
    print(f"{total} publish checks, {len(failed)} wrong")
    for error in failed:
        print(error)
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())

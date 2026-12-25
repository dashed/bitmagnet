#!/usr/bin/env python3
"""How much memory the process_torrent worker of an image needs for the largest jobs.

    process-torrent-worker-memory.py IMAGE

The program is the image's own, in a container with 2 GiB, beside PostgreSQL with the migrations of
this checkout. Each case gets a new container. The peak is the kernel's own: that of the program, and
that of its container, which has the page cache too and is what gets a container killed.
"""

import pathlib
import random
import re
import struct
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
NETWORK = DATABASE = "worker-memory"
MIB = 1024 * 1024
MEMORY = "2g"
# A quarter of the container's memory stays free, also in the worst case.
MOST = 1536 * MIB
# The most files in a torrent or a job that the worker takes: MAX_JOB_FILES in load.rs.
MOST_FILES = 300_000
# Files, bytes of each path, and jobs one after the other. The longest paths take a torrent close to
# the 64 MiB of its unpacked list, and a job close to 128 MiB with the strings.
CASES = {
    "a small job": (10, 60, 1),
    "29,999 files": (29_999, 60, 1),
    "300,000 files": (MOST_FILES, 60, 1),
    "300,000 files with long paths": (MOST_FILES, 190, 1),
    "the same three times": (MOST_FILES, 190, 3),
}
WORDS = ("season episode disc track sample extras cover subtitles english audio chapter part "
         "volume archive image scan bonus remux proof readme").split()
EXTENSIONS = ("mkv", "mp3", "jpg", "nfo", "srt", "flac", "zip", "txt")


def run(*command, **options):
    return subprocess.run(command, check=True, text=True, capture_output=True, **options).stdout


def psql(sql):
    return run("docker", "exec", "-i", DATABASE, "psql", "-U", "postgres", "-XqAt",
               "-v", "ON_ERROR_STOP=1", input=sql).strip()


def text(value):
    data = value.encode()
    return (bytes([0xA0 | len(data)]) if len(data) < 32 else b"\xd9" + bytes([len(data)])) + data


def file_list(files, length, seed):
    """The files of a torrent as Go stores them: zstd over MessagePack, see bitmagnet-model/src/blob.rs."""
    pick = random.Random(seed)
    packed = [b"\xdd" + struct.pack(">I", files)]
    for index in range(files):
        extension = pick.choice(EXTENSIONS)
        end = f"{index:06}.{extension}"
        path = ""
        while len(path) < length - len(end):
            path += pick.choice(WORDS) + pick.choice(" -_./")
        path = path[:length - len(end)] + end
        packed.append(b"\x84" + text("i") + b"\xce" + struct.pack(">I", index) + text("p") + text(path)
                      + text("e") + text(extension) + text("s") + b"\xcf"
                      + struct.pack(">Q", pick.randrange(1, 1 << 32)))
    return subprocess.run(["zstd", "-3", "-c"], input=b"".join(packed), check=True,
                          capture_output=True).stdout


def migrate():
    for path in sorted((ROOT / "migrations").glob("*.sql")):
        up = path.read_text().split("-- +goose Down")[0]
        # As goose does it: one transaction for each file, unless the file says otherwise.
        psql(up if "-- +goose NO TRANSACTION" in up else f"BEGIN;\n{up}\nCOMMIT;")


def queue(jobs, files, length):
    psql("TRUNCATE queue_jobs; TRUNCATE torrents CASCADE;")
    for job in range(jobs):
        info_hash = f"{job + 1:040x}"
        psql(f"""
            INSERT INTO torrents (info_hash, name, size, private, files_status, files_count, files_data,
                                  created_at, updated_at)
            VALUES ('\\x{info_hash}', 'Large Collection {job} 1999 1080p', 4000000000, false, 'multi', {files},
                    '\\x{file_list(files, length, job).hex()}', now(), now());
            INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
            VALUES ('dht', '\\x{info_hash}', now(), now());
            INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, priority, max_retries, run_after,
                                    archival_duration, created_at)
            VALUES ('job-{job}', 'job-{job}', 'process_torrent', 'pending',
                    '{{"ClassifyMode": 0, "ClassifierWorkflow": "default", "ClassifierFlags":
                       {{"local_search_enabled": false, "apis_enabled": false, "tmdb_enabled": false}},
                       "InfoHashes": ["{info_hash}"]}}', 0, 0, now(), '7 days', now());
        """)


def worker(image, digest):
    return ("docker", "run", "-d", "--network", NETWORK, "--memory", MEMORY, "--memory-swap", MEMORY,
            "--read-only", "--cap-drop", "ALL", "-e",
            f"BITMAGNET_POSTGRES_DSN=postgres://postgres@{DATABASE}:5432/postgres?sslmode=disable",
            image, "--expected-classifier-config-digest", digest)


def peaks(container):
    pid = run("docker", "inspect", "--format", "{{.State.Pid}}", container).strip()
    program = re.search(r"VmHWM:\s*(\d+) kB", pathlib.Path(f"/proc/{pid}/status").read_text())
    group = pathlib.Path(f"/proc/{pid}/cgroup").read_text().strip().removeprefix("0::")
    whole = pathlib.Path(f"/sys/fs/cgroup{group}/memory.peak").read_text()
    return int(program[1]) * 1024, int(whole)


def measure(image, digest, files, length, jobs):
    queue(jobs, files, length)
    start = time.monotonic()
    container = run(*worker(image, digest)).strip()
    try:
        while (left := psql("SELECT count(*) FROM queue_jobs WHERE status <> 'processed'")) != "0":
            state = run("docker", "inspect", "--format", "{{.State.Status}} {{.State.OOMKilled}}", container)
            if state.split() != ["running", "false"] or time.monotonic() - start > 300:
                rows = psql("SELECT id, status, error FROM queue_jobs")
                log = subprocess.run(["docker", "logs", "--tail", "20", container], text=True,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout
                sys.exit(f"{left} jobs are not done, and the container is: {state}{rows}\n{log}")
            time.sleep(0.2)
        seconds = time.monotonic() - start
        written = psql("SELECT count(*) FROM torrent_contents")
        if written != str(jobs):
            sys.exit(f"{written} of {jobs} torrents were written")
        return (seconds, *peaks(container))
    finally:
        run("docker", "rm", "-f", container)


def main(image):
    run("docker", "network", "create", NETWORK)
    run("docker", "run", "-d", "--name", DATABASE, "--network", NETWORK, "-e",
        "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:16-alpine")
    # The image starts PostgreSQL twice. Only the second one listens on TCP.
    for _ in range(120):
        ready = subprocess.run(["docker", "exec", DATABASE, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                               capture_output=True)
        if ready.returncode == 0:
            break
        time.sleep(0.5)
    migrate()
    # The program names its own digest when it is asked for another.
    refusal = subprocess.run(["docker", "run", "--rm", "-e", "BITMAGNET_POSTGRES_DSN=postgres://nobody@localhost/none",
                              image, "--expected-classifier-config-digest", "none"],
                             text=True, capture_output=True)
    digest = re.search(r"embedded digest (\S+)", refusal.stdout + refusal.stderr)
    if not digest:
        sys.exit(f"the program does not name its digest:\n{refusal.stdout}{refusal.stderr}")
    print(f"{'case':32} {'seconds':>8} {'program':>9} {'container':>10}")
    too_much = []
    for name, (files, length, jobs) in CASES.items():
        seconds, program, container = measure(image, digest[1].strip('",'), files, length, jobs)
        print(f"{name:32} {seconds:8.1f} {program // MIB:5} MiB {container // MIB:6} MiB", flush=True)
        if container > MOST:
            too_much.append(name)
    if too_much:
        sys.exit(f"more than {MOST // MIB} MiB: {', '.join(too_much)}")


if __name__ == "__main__":
    main(*sys.argv[1:])

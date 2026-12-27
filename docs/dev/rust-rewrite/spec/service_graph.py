"""Check which transports depend on the service in Cargo's resolved graph (#44)."""

import json
import subprocess
from collections import deque

from campaigns import WORKSPACE

SERVICE = "bitmagnet-service"
API = "bitmagnet-api"
LEGACY = "bitmagnet-graphql"
FRAMEWORK = "async-graphql"


def normal(edge):
    return any(kind["kind"] is None and kind["target"] is None for kind in edge["dep_kinds"])


def problems(names, members, dependencies):
    for transport in (API, LEGACY):
        if not any(edge["pkg"] == members[SERVICE] and normal(edge)
                   for edge in dependencies[members[transport]]):
            yield f"{transport} needs a direct normal dependency on {SERVICE}"

    for root in (SERVICE, API):
        todo = deque([[members[root]]])
        seen = set()
        while todo:
            path = todo.popleft()
            package = path[-1]
            if package in seen:
                continue
            seen.add(package)
            name = names[package]  # The resolved package name survives a renamed dependency.
            if (name == LEGACY or (root == SERVICE and name == API)
                    or name == FRAMEWORK or name.startswith(FRAMEWORK + "-")):
                yield "Forbidden dependency: " + " -> ".join(names[item] for item in path)
            for edge in dependencies[package]:
                # Include build dependencies and the root's own tests. Cargo does not
                # build a dependency's tests when compiling a consumer.
                kinds = edge["dep_kinds"]
                if not kinds:
                    raise SystemExit(f"Cargo supplied no dependency kind for {name} -> {edge['name']}")
                if len(path) == 1 or any(kind["kind"] != "dev" for kind in kinds):
                    todo.append([*path, edge["pkg"]])


def check(graph):
    names = {package["id"]: package["name"] for package in graph["packages"]}
    members = {names[package]: package for package in graph["workspace_members"]}
    if not graph.get("resolve"):
        raise SystemExit("Cargo supplied no resolved graph")
    dependencies = {node["id"]: node["deps"] for node in graph["resolve"]["nodes"]}
    if wrong := list(problems(names, members, dependencies)):
        raise SystemExit("\n".join(wrong))

    # Change only a copy of the edges. A renamed dependency keeps its package identity.
    def control(owner, edges, expected=None):
        findings = problems(names, members, {**dependencies, owner: edges})
        if expected is None:
            if unexpected := next(findings, None):
                raise SystemExit(f"Incorrect refusal: {unexpected}")
        elif expected not in findings:
            raise SystemExit(f"Missed control: {expected}")

    def alias(package, *kinds, target=None):
        return {"name": "helper", "pkg": package,
                "dep_kinds": [{"kind": kind, "target": target} for kind in kinds]}

    middle = next(edge["pkg"] for edge in dependencies[members[SERVICE]]
                  if normal(edge) and edge["pkg"] in members.values())
    framework = next(key for key, name in names.items() if name == FRAMEWORK)
    derive = next(key for key, name in names.items() if name == FRAMEWORK + "-derive")
    # The consumer does not run the dependency's tests, but it does build its build script.
    control(middle, [*dependencies[middle], alias(framework, "dev")])
    for owner, package, kinds, path in (
        (middle, framework, ["build"], f"{SERVICE} -> {names[middle]}"),
        (middle, framework, ["dev", "build"], f"{SERVICE} -> {names[middle]}"),
        (members[API], derive, [None], API),
        (members[SERVICE], members[API], ["dev"], SERVICE),
        (members[API], members[LEGACY], ["dev"], API),
    ):
        control(owner, [*dependencies[owner], alias(package, *kinds)],
                f"Forbidden dependency: {path} -> {names[package]}")

    for transport in (API, LEGACY):
        owner = members[transport]
        service = members[SERVICE]
        absent = [edge for edge in dependencies[owner] if edge["pkg"] != service]
        required = f"{transport} needs a direct normal dependency on {SERVICE}"
        control(owner, absent, required)
        for edge in (alias(service, "dev"), alias(service, "build"),
                     alias(service, None, target="cfg(windows)")):
            control(owner, [*absent, edge], required)
        control(owner, [*absent, alias(service, None, "dev")])


if __name__ == "__main__":
    for flags in ([], ["--no-default-features"], ["--all-features"]):
        command = ["cargo", "metadata", "--locked", "--format-version=1", *flags]
        check(json.loads(subprocess.check_output(command, cwd=WORKSPACE)))
        print(" ".join(command), "passed, including 13 refused and 3 allowed dependency controls")

"""A list of old things that only gets shorter.

A line has a crate and a name in it, and may end with a comment. Whoever takes the last old thing away also takes its
line off, and nobody adds one.
"""

from collections import Counter, defaultdict

# Instead of a name: the whole crate.
ALL = "*"


def entry(line):
    """What a line names, a crate and a name, or None."""
    crate, _, name = line.split("#")[0].strip().partition(" ")
    return (crate, " ".join(name.split())) if crate else None


def read(path):
    known = defaultdict(Counter)
    for crate, name in filter(None, map(entry, path.read_text().splitlines())):
        known[crate][name] += 1
    return known


def write(path, kept):
    """Takes off the lines that aren't in `kept`."""
    left = Counter((crate, name) for crate, names in kept.items() for name in names.elements())
    lines = []
    for line in path.read_text().splitlines(keepends=True):
        named = entry(line)
        if named is None or left[named] > 0:
            lines.append(line)
            left[named] -= 1
    path.write_text("".join(lines))

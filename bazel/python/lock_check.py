"""Check a committed pip lockfile against the requirements it was generated from.

The lockfile is a `pip-compile` output: one `name==version \` line per resolved
package, followed by `--hash=...` continuation lines. The flattened requirements
file is the transitive closure of every `requirements.txt` that fed the
`lumesof_req_lock` target, one requirement per line.

A lock is *stale* when a bound in the requirements is not satisfied by the
committed lock, which happens whenever someone edits a requirements file without
regenerating the lock. Such a lock keeps installing the old resolution until it
is regenerated, silently.

Usage:
    lock_check.py LOCK FLATTENED [--known-stale NAME=REASON ...]

The check passes when there are no violations. `--known-stale NAME=REASON`
excuses the violations of one distribution, and only that distribution: any
other violation still fails, and a named distribution with no violation left
fails too, so the marker leaves with the regeneration that made the lock fresh.
"""

import argparse
import re
import sys

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

# pip strips a `#` comment when it starts the line or follows whitespace.
_INLINE_COMMENT_PATTERN = re.compile(r"(^|\s)#.*$")

# `name[extra1,extra2]==1.2.3 \` -- the leading pin line of a pip-compile entry.
_LOCK_PIN_PATTERN = re.compile(
    r"^([A-Za-z0-9][A-Za-z0-9._-]*)(\[[^\]]*\])?==([^\s;]+)"
)


def parseLock(text):
    """Returns {canonical package name: Version} for every pin in a lockfile.

    Continuation lines (`--hash=...`), comments, blank lines, `-r` includes and
    index directives are ignored.
    """
    pins = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped.startswith("-"):
            continue
        match = _LOCK_PIN_PATTERN.match(stripped)
        if not match:
            continue
        name = canonicalize_name(match.group(1))
        raw_version = match.group(3).rstrip("\\").strip()
        try:
            pins[name] = Version(raw_version)
        except InvalidVersion:
            continue
    return pins


def parseRequirements(text):
    """Returns the list of `Requirement`s in a flattened requirements file."""
    requirements = []
    for line in text.splitlines():
        stripped = _INLINE_COMMENT_PATTERN.sub("", line).strip()
        if not stripped or stripped.startswith("-"):
            continue
        requirements.append(Requirement(stripped))
    return requirements


def findViolations(pins, requirements):
    """Returns (canonical distribution name, message) per unsatisfied requirement."""
    violations = []
    for requirement in requirements:
        if requirement.marker is not None and not requirement.marker.evaluate():
            continue
        name = canonicalize_name(requirement.name)
        if name not in pins:
            violations.append(
                (
                    name,
                    f"{requirement.name} is not in lock (required by {requirement})",
                )
            )
            continue
        version = pins[name]
        specifier = requirement.specifier
        if not specifier:
            continue
        if not specifier.contains(version, prereleases=True):
            violations.append(
                (
                    name,
                    f"{requirement.name}=={version} violates "
                    f"{requirement.name}{specifier} from requirements",
                )
            )
    return violations


def checkLock(lock_text, requirements_text, known_stale=None):
    """Runs the check over file contents. Returns (exit_code, report_lines).

    `known_stale` maps a distribution name to the reason its staleness is known;
    the keys are canonicalised here, so any spelling of a name matches. Those
    distributions' violations are excused; every other violation still fails,
    and an excused distribution with no violation fails so that the marker is
    removed together with the regeneration.
    """
    pins = parseLock(lock_text)
    requirements = parseRequirements(requirements_text)
    violations = findViolations(pins, requirements)
    excuses = {
        canonicalize_name(name): reason
        for name, reason in (known_stale or {}).items()
    }
    violating_names = {name for name, _ in violations}

    failures = [message for name, message in violations if name not in excuses]
    lines = list(failures)
    if failures:
        lines.append(
            "The committed lock no longer satisfies its requirements. "
            "Regenerate it, or record why it cannot be regenerated yet with "
            "lock_known_stale on the lumesof_req_lock target."
        )
    fresh = [name for name in excuses if name not in violating_names]
    for name in fresh:
        lines.append(
            f"{name} is fresh; remove it from lock_known_stale on the "
            "lumesof_req_lock target."
        )
    if failures or fresh:
        return 1, lines
    for name, message in violations:
        lines.append(f"lock_known_stale: {name}: {excuses[name]}")
    return 0, lines


def _parseArgs(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lock", help="Path to the committed lockfile.")
    parser.add_argument(
        "flattened",
        help="Path to the flattened transitive requirements file.",
    )
    parser.add_argument(
        "--known-stale",
        action="append",
        default=None,
        metavar="NAME=REASON",
        help=(
            "Excuse the violations of distribution NAME, giving the reason its "
            "staleness is known. Repeatable. Any other violation still fails, "
            "and NAME failing to violate anything is itself an error."
        ),
    )
    args = parser.parse_args(argv)
    known_stale = {}
    for entry in args.known_stale or []:
        name, separator, reason = entry.partition("=")
        if not separator or not name.strip():
            parser.error(
                f"--known-stale expects NAME=REASON, got {entry!r}"
            )
        if not reason.strip():
            parser.error(
                f"--known-stale needs a non-empty reason for {name.strip()!r}, "
                f"got {entry!r}"
            )
        known_stale[canonicalize_name(name.strip())] = reason.strip()
    args.known_stale = known_stale
    return args


def main(argv):
    args = _parseArgs(argv)
    with open(args.lock, "r", encoding="utf-8") as lock_file:
        lock_text = lock_file.read()
    with open(args.flattened, "r", encoding="utf-8") as requirements_file:
        requirements_text = requirements_file.read()
    exit_code, lines = checkLock(lock_text, requirements_text, args.known_stale)
    stream = sys.stdout if exit_code == 0 else sys.stderr
    print(f"lock: {args.lock}", file=stream)
    print(f"requirements: {args.flattened}", file=stream)
    for line in lines:
        print(line, file=stream)
    return exit_code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

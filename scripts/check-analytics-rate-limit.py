"""Check the analytics policy in both nginx http-context snippets."""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ZONE = "limit_req_zone $mesh_client_ip zone=analytics_send:10m rate=60r/m".split()
LIMIT = "limit_req zone=analytics_send burst=30 nodelay".split()
SEND = ["location", "=", "/_stats/api/send"]
SCRIPT = ["location", "=", "/_stats/script.js"]
# Quoted strings can contain delimiters (e.g. braces in location regexes).
TOKENS = re.compile(r"""\#[^\n]*|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[{};]|(?:\\.|[^\s{};#"'\\])+""")


def check(path):
    stack = []
    words = []
    zones = []
    locations = []
    for token in TOKENS.findall(path.read_text()):
        if token.startswith("#"):
            continue
        if token == "{":
            directives = []
            if words in (SEND, SCRIPT):
                locations.append((words, directives))
            stack.append(directives)
        elif token == "}":
            stack.pop()
        elif token == ";":
            if words[:1] == ["limit_req_zone"] and any(
                word.split(":")[0] == "zone=analytics_send" for word in words
            ):
                zones.append((len(stack), words))
            if stack:
                stack[-1].append(words)
        else:
            words.append(token)
            continue
        words = []

    if zones != [(0, ZONE)]:
        yield "expected one analytics_send zone at http scope, sized 10m at 60r/m"
    if not any(location == SEND for location, _ in locations):
        yield "missing exact analytics send location"
    for location, directives in locations:
        if location == SEND:
            for required in (LIMIT, ["limit_req_status", "429"]):
                if directives.count(required) != 1:
                    yield f"send location requires one {' '.join(required)}"
        elif any(d[:1] == ["limit_req"] for d in directives):
            yield "tracker script location contains a rate limit"


if __name__ == "__main__":
    errors = [f"{name}: {error}" for name in ("nginx.website.conf", "nginx.app.conf")
              for error in check(ROOT / name)]
    if errors:
        sys.exit("\n".join(errors))
    print("OK")

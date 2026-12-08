#!/usr/bin/env python3
"""Build the DEV-only MCRS catalog from the reviewed signing and TLS commits."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

TLS_HEAD = "6bbb3dc155583ba834ff72ad46f34be87933dd53"
SIGNING_HEAD = "aff292facbeba553fb51559774f02e6d128d9a13"
BASE = "44052a8b474267ba67b45719142ba161eeb8865c"
BOARDS = {"heltec-v4": "16mb", "heltec-v3": "8mb", "heltec-wsl3": "8mb"}


def output(cwd, *command):
    return subprocess.check_output(command, cwd=cwd, text=True).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mcrs", type=Path, help="Clean MCRS checkout with the two pinned PRs merged")
    parser.add_argument("dist", type=Path, help="Built UKMesh DEV website dist directory")
    args = parser.parse_args()
    mcrs = args.mcrs.resolve(strict=True)
    dist = args.dist.resolve(strict=True)
    if json.loads((dist / "build-target.json").read_text())["target"] != "dev-website":
        parser.error("The firmware catalog can only be built for the DEV website.")

    revision, *parents = output(mcrs, "git", "rev-list", "--parents", "-n", "1", "HEAD").split()
    if parents != [TLS_HEAD, SIGNING_HEAD] or output(mcrs, "git", "status", "--porcelain"):
        parser.error("Checkout must be a clean merge of the pinned signing and TLS heads.")
    # Match the automatic merge tree. A hand-edited merge is a different release.
    expected_tree = output(mcrs, "git", "merge-tree", "--write-tree", TLS_HEAD, SIGNING_HEAD)
    if output(mcrs, "git", "rev-parse", "HEAD^{tree}") != expected_tree:
        parser.error("Firmware sources differ from the automatic merge.")
    if output(mcrs, "git", "merge-base", TLS_HEAD, SIGNING_HEAD) != BASE:
        parser.error("MCRS source base does not match the reviewed commit.")

    platform = mcrs / "platform/esp32"
    bins = [board.replace("-", "_") for board in BOARDS]
    targets = [part for board in bins for part in ("--bin", f"mcrs-{board}")]
    environment = {**os.environ, "CARGO_INCREMENTAL": "0"}
    environment.pop("MCRS_PROFILE", None)
    subprocess.run(["cargo", "+esp", "build", "--release", "--locked", *targets],
                   cwd=platform, check=True, env=environment)
    release = platform / "target/xtensa-esp32s3-none-elf/release"
    manifest = {"revision": revision, "sources": {"base": BASE, "usbSigning": SIGNING_HEAD, "verifiedTls": TLS_HEAD}, "images": {}}
    web_root = dist / "mcrs-firmware"
    web_root.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=web_root) as temporary:
        output_dir = Path(temporary) / revision
        output_dir.mkdir()
        for (board, flash_size), binary in zip(BOARDS.items(), bins, strict=True):
            image = output_dir / f"{board}.bin"
            elf = release / f"mcrs-{binary}"
            if f"+{revision[:8]}".encode() not in elf.read_bytes():
                parser.error(f"Firmware version does not match the catalog for {board}.")
            subprocess.run([
                "espflash", "save-image", "--chip", "esp32s3", "--flash-size", flash_size,
                "--flash-mode", "dio", "--flash-freq", "40mhz", "--partition-table", "partitions.csv",
                "--merge", "--skip-padding", elf, image,
            ], cwd=platform, check=True)
            data = image.read_bytes()
            if (not 0x20000 < len(data) <= 0x220000 or data[0] != 0xE9 or data[0x20000] != 0xE9
                    or data[0x8000:0x8002] != b"\xaa\x50"):
                parser.error(f"Unexpected ESP32-S3 image layout for {board}.")
            manifest["images"][board] = {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}

        shutil.copyfile(mcrs / "LICENSE", output_dir / "LICENSE.txt")
        immutable = web_root / revision
        if immutable.exists():
            for entry in output_dir.iterdir():
                if entry.read_bytes() != (immutable / entry.name).read_bytes():
                    parser.error("An existing revision has different firmware bytes.")
        else:
            output_dir.rename(immutable)
        catalog = Path(temporary) / "catalog.json"
        catalog.write_text(json.dumps(manifest, indent=2) + "\n")
        catalog.replace(web_root / "catalog.json")


if __name__ == "__main__":
    main()

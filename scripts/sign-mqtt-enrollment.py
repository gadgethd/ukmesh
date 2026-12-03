#!/usr/bin/env python3
"""Run inside the Linux observer's existing mctomqtt Python environment."""
import argparse
from pathlib import Path
import re
from ed25519_orlp import ed25519_sign

parser = argparse.ArgumentParser(description="Sign a UKMesh observer enrollment challenge locally")
parser.add_argument("digest")
parser.add_argument("public_key")
parser.add_argument("identity_file", type=Path, help="Existing local mctomqtt 64-byte hex private key file")
args = parser.parse_args()
if not re.fullmatch("[0-9a-f]{64}", args.digest) or not re.fullmatch("[0-9a-fA-F]{64}", args.public_key):
    parser.error("Expected a full public key and lowercase challenge digest")
secret = bytes.fromhex(args.identity_file.read_text().strip())
if len(secret) != 64:
    parser.error("Unexpected identity file length")
print(ed25519_sign(("UKMesh MQTT enrollment v1:" + args.digest).encode("ascii"),
                   bytes.fromhex(args.public_key), secret).hex())

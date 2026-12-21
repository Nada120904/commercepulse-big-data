#!/bin/bash
set -euo pipefail

echo "Checking Spark Master and workers..."

curl -fsS http://127.0.0.1:18080/json/ |
python3 -c '
import json
import sys

data = json.load(sys.stdin)

print("Master:", data.get("status"))
print("Alive workers:", data.get("aliveworkers"))

assert data.get("status") == "ALIVE"
assert data.get("aliveworkers") == 2

print("SPARK TEST PASSED")
'

#!/usr/bin/env bash
# Regenerate the Python gRPC code from proto/kv.proto.
# Run from the repo root with the project's venv active:
#   bash scripts/gen_proto.sh
# Commit the regenerated files in the same pull request as the proto change.
set -euo pipefail

cd "$(dirname "$0")/.."
"${PYTHON:-python}" -m grpc_tools.protoc \
  -I proto \
  --python_out=common/generated \
  --grpc_python_out=common/generated \
  proto/kv.proto
echo "Regenerated common/generated/kv_pb2.py and kv_pb2_grpc.py"

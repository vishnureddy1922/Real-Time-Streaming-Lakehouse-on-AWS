#!/usr/bin/env bash
# Package the code for EMR Serverless and upload it to S3.
#   ./scripts/package_for_emr.sh s3://my-bucket/code/
set -euo pipefail

TARGET="${1:?usage: package_for_emr.sh s3://bucket/code/}"
BUILD_DIR="$(mktemp -d)"

(cd src && zip -qr "${BUILD_DIR}/lakehouse.zip" lakehouse -x '*/__pycache__/*')
cp scripts/entrypoint.py "${BUILD_DIR}/entrypoint.py"

aws s3 cp "${BUILD_DIR}/lakehouse.zip" "${TARGET}lakehouse.zip"
aws s3 cp "${BUILD_DIR}/entrypoint.py" "${TARGET}entrypoint.py"
echo "Uploaded code to ${TARGET}"

#!/usr/bin/env bash
# Builds build/lambda.zip: your code plus requests, for Linux on x86_64.
set -euo pipefail
cd "$(dirname "$0")"
rm -rf build/pkg build/lambda.zip
mkdir -p build/pkg
python3 -m pip install --quiet -r requirements.txt --target build/pkg \
  --platform manylinux2014_x86_64 --only-binary=:all: --python-version 3.12
cp cms_pipeline.py aws_entry.py lambda_function.py build/pkg/
(cd build/pkg && zip -qr ../lambda.zip .)
echo "built build/lambda.zip ($(du -h build/lambda.zip | cut -f1))"

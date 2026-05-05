#!/usr/bin/env bash
set -euo pipefail

docker build -f Dockerfile.consumer -t amazon-review-tweet-consumer:latest .

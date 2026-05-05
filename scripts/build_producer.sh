#!/usr/bin/env bash
set -euo pipefail

docker build -f Dockerfile.producer -t amazon-review-tweet-producer:latest .

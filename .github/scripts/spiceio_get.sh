#!/usr/bin/env bash
# Copy a run-specific object from the local SpiceIO proxy. Keep the caller's
# AWS identity, profiles and global endpoint settings out of this transfer.
set -euo pipefail
endpoint=${1:?SpiceIO endpoint is required}
endpoint=${endpoint%/}
source_uri=${2:?S3 URI is required}
dest=${3:?destination is required}
[[ "$endpoint" =~ ^http://127\.0\.0\.1:[0-9]+$ && "$source_uri" == s3://*/* ]] || {
  echo "::error::Expected a local SpiceIO endpoint and an S3 object URI."
  exit 2
}
unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_EC2_METADATA_DISABLED=true
export NO_PROXY=127.0.0.1 no_proxy=127.0.0.1
export AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=4
"${AWS_CLI:?Missing the pinned AWS CLI}" s3 cp "$source_uri" "$dest" \
  --endpoint-url "$endpoint" --no-sign-request --region us-east-1 \
  --cli-connect-timeout 10 --cli-read-timeout 120 --only-show-errors

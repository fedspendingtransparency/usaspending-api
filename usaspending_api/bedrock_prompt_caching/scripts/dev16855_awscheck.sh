#!/usr/bin/env bash
# DEV-16855 diagnostic: what does the container see for AWS creds/config?
exec > >(tee dev16855_awscheck.log) 2>&1

echo "=== HOME=$HOME  USER=$(id -un) ==="
echo "=== ls -la /root/.aws ==="
ls -la /root/.aws 2>&1 || echo "NO /root/.aws"
echo
echo "=== ls -la \$HOME/.aws ==="
ls -la "$HOME/.aws" 2>&1 || echo "NO \$HOME/.aws"
echo
echo "=== config profiles (grep profile) ==="
grep -E "\[profile|\[default" /root/.aws/config 2>&1 || echo "no config readable at /root/.aws/config"
echo
echo "=== credentials profiles (grep header only, no secrets) ==="
grep -E "^\[" /root/.aws/credentials 2>&1 || echo "no credentials file at /root/.aws/credentials"
echo
echo "=== AWS_CONFIG_FILE=$AWS_CONFIG_FILE  AWS_SHARED_CREDENTIALS_FILE=$AWS_SHARED_CREDENTIALS_FILE ==="
echo "=== python sees profiles: ==="
python -c "import boto3; print(boto3.Session().available_profiles)" 2>&1 || echo "python profile list FAILED"

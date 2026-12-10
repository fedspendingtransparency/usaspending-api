#!/bin/bash
cd /usaspending-api
export AWS_ENDPOINT_URL=""
python usaspending_api/bedrock_prompt_caching/scripts/insert_query_review_rows.py 2>&1 | grep -vE "^[0-9:]+ - \(|^$" | tail -12 | cut -c1-220

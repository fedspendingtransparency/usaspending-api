import boto3

sess = boto3.Session()
print("caller:", boto3.client("sts").get_caller_identity()["Arn"])
print("boto3:", boto3.__version__)

bedrock = sess.client("bedrock", region_name="us-gov-west-1")

resp = bedrock.list_foundation_models()
models = resp.get("modelSummaries", [])
print(f"\n=== {len(models)} foundation models in us-gov-west-1 ===\n")

# Group by provider for readability
by_provider = {}
for m in models:
    by_provider.setdefault(m.get("providerName", "?"), []).append(m)

for provider in sorted(by_provider):
    print(f"--- {provider} ({len(by_provider[provider])}) ---")
    for m in sorted(by_provider[provider], key=lambda x: x.get("modelId", "")):
        streaming = "stream" if m.get("responseStreamingSupported") else "no-stream"
        in_mods = ",".join(m.get("inputModalities", []))
        out_mods = ",".join(m.get("outputModalities", []))
        print(f"  {m.get('modelId'):55s} [{in_mods}->{out_mods}] {streaming}")
    print()

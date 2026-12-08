import boto3

REGION = "us-gov-west-1"
sess = boto3.Session()
print("caller:", boto3.client("sts").get_caller_identity()["Arn"])
print("boto3:", boto3.__version__)

brt = sess.client("bedrock-runtime", region_name=REGION)

# Candidate text-generation models to probe.
# Anthropic: try the us-gov inference-profile prefix first (that's what worked before).
CANDIDATES = [
    # Anthropic (inference-profile prefixed)
    "us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0",
    "us-gov.anthropic.claude-3-7-sonnet-20250219-v1:0",
    "anthropic.claude-sonnet-5",
    "anthropic.claude-sonnet-5-5",
    "anthropic.claude-opus-4-8",
    "anthropic.claude-opus-5",
    "anthropic.claude-opus-5-5",
    "anthropic.claude-haiku-5-5",
    "anthropic.claude-fable-5-1",
    "anthropic.claude-fable-5-2",
    # Amazon Nova (text)
    "amazon.nova-pro-v1:0",
    "amazon.nova-lite-v1:0",
    "amazon.nova-micro-v1:0",
    # Meta
    "meta.llama3-70b-instruct-v1:0",
    "meta.llama3-8b-instruct-v1:0",
    # NVIDIA
    "nvidia.nemotron-super-3-120b",
    "nvidia.nemotron-nano-9b-v2",
    # OpenAI
    "openai.gpt-5.4",
    "openai.gpt-5.6-terra",
    "openai.gpt-oss-120b-1:0",
    "openai.gpt-oss-20b-1:0",
    # xAI
    "xai.grok-4.6",
    "xai.grok-4.7",
]

# A padded prompt so the prefix clears the ~1024-token cache minimum.
PAD = ("You are a helpful assistant. " * 300).strip()
USER_MSG = [{"role": "user", "content": [{"text": "Reply with the single word OK."}]}]
INFER = {"maxTokens": 1, "temperature": 0.0}


def classify_error(exc):
    code = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
    msg = str(exc)
    if code == "AccessDeniedException":
        return "NO_ACCESS"
    if "extraneous key [cachePoint]" in msg or "cachePoint" in msg:
        return "CACHEPOINT_UNSUPPORTED"
    if code in ("ValidationException", "UnsupportedOperation"):
        return f"VALIDATION:{msg[:120]}"
    return f"{code or 'ERR'}:{msg[:120]}"


def basic_converse(model_id):
    try:
        r = brt.converse(modelId=model_id, messages=USER_MSG, inferenceConfig=INFER)
        return True, r["usage"]
    except Exception as e:
        return False, classify_error(e)


def cache_converse(model_id):
    # system block = big static pad + a cachePoint after it
    system = [{"text": PAD}, {"cachePoint": {"type": "default"}}]
    try:
        r = brt.converse(modelId=model_id, system=system, messages=USER_MSG, inferenceConfig=INFER)
        u = r["usage"]
        return "ok", {
            "write": u.get("cacheWriteInputTokens", 0),
            "read": u.get("cacheReadInputTokens", 0),
            "in": u.get("inputTokens"),
        }
    except Exception as e:
        return "err", classify_error(e)


print("\n=== probing", len(CANDIDATES), "models ===\n")
results = []
for mid in CANDIDATES:
    ok, info = basic_converse(mid)
    if not ok:
        print(f"{mid:52s}  CONVERSE: {info}")
        results.append((mid, "converse_fail", info))
        continue

    # cold call
    s1, c1 = cache_converse(mid)
    # warm call (same prefix) to confirm a read
    s2, c2 = cache_converse(mid)

    if s1 == "err":
        verdict = f"CACHE: {c1}"
    else:
        wrote = c1.get("write", 0) or 0
        read = (c2.get("read", 0) if s2 == "ok" else 0) or 0
        if wrote > 0 or read > 0:
            verdict = f"CACHE: SUPPORTED (cold_write={wrote}, warm_read={read})"
        else:
            verdict = "CACHE: accepted-but-not-engaging (write=0,read=0)"
    print(f"{mid:52s}  CONVERSE: OK  {verdict}")
    results.append((mid, "converse_ok", verdict))

print("\n=== summary ===")
for mid, status, detail in results:
    print(f"{status:14s} {mid:52s} {detail}")

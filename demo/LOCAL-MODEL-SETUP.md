# Public local model setup

This reproduces the free local Ollama generation route used for the ScholarChain demo. It requires Ollama on the machine running the model; the API listens at `http://127.0.0.1:11434`. No credentials or hosted API are used. The model weights are downloaded from Ollama's public model library the first time, so the pull requires internet access and about 1.32 GB of disk space.

## Model identity and terms

- Ollama tag: `llama3.2:1b`
- Resolved model: Llama 3.2, 1.2B parameters, GGUF `Q8_0`, 1,321,098,329 bytes
- Observed Ollama tag digest: `sha256:baf6a787fdffd633537aa2eb51cfd54cb93ff08e28040095462bb63daf552878`
- Observed model-blob digest: `sha256:74701a8c35f6c8d9a4b91f3f3497643001d63e0c7a84e085bed452548fa88d45`
- Public model page: [Ollama `llama3.2:1b`](https://ollama.com/library/llama3.2:1b)
- License: [Meta Llama 3.2 Community License](https://dev.meta.ai/llama/llama3_2/license). This is a free public download under Meta's community license, not an OSI open-source license; check the terms for your use.

The digest is the identity observed from the local Ollama API at proof time. A mutable tag can resolve to another digest in the future, so compare the full digest and model details before relying on a fresh pull.

## Pull and verify

```sh
ollama pull llama3.2:1b
ollama list
curl --fail --silent http://127.0.0.1:11434/api/tags
```

In the `/api/tags` response, find `name: "llama3.2:1b"`; check its full `digest`, `size`, and `details.quantization_level` against the identity above. If they differ, stop and review the resolved model before using it. The successful setup fetched/reverified the model and registered it in Ollama. It did not require changing Ollama's listening port or global settings.

## Schema-constrained request

Ollama accepts a JSON Schema object in the `/api/generate` request's `format` field; `stream:false` returns one response envelope. The request below uses the same schema and generation settings as the successful proof. Save as `request.json`, then run the curl command. The returned outer JSON's `response` value contains the generated JSON string; parse and validate that value in the application.

```json
{
  "model": "llama3.2:1b",
  "prompt": "Find two papers about graph neural networks. Give a brief goal and exactly two short search steps. Confidence must be between 0 and 1. Return only JSON matching the schema.",
  "format": {
    "type": "object",
    "properties": {
      "goal": { "type": "string", "maxLength": 60 },
      "steps": {
        "type": "array",
        "items": { "type": "string", "maxLength": 42 },
        "minItems": 2,
        "maxItems": 2
      },
      "confidence": { "type": "number" }
    },
    "required": ["goal", "steps", "confidence"],
    "additionalProperties": false
  },
  "stream": false,
  "options": {
    "temperature": 0,
    "num_ctx": 2048,
    "num_predict": 128
  }
}
```

```sh
curl --fail --silent --show-error \
  -H 'Content-Type: application/json' \
  --data-binary @request.json \
  http://127.0.0.1:11434/api/generate
```

Equivalent Python standard-library request and output validation:

```python
import json
from urllib.request import Request, urlopen

payload = json.load(open("request.json", encoding="utf-8"))
request = Request(
    "http://127.0.0.1:11434/api/generate",
    data=json.dumps(payload).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
with urlopen(request, timeout=120) as response:
    envelope = json.load(response)
result = json.loads(envelope["response"])
assert isinstance(result.get("goal"), str) and len(result["goal"]) <= 60
assert isinstance(result.get("steps"), list) and len(result["steps"]) == 2
assert all(isinstance(step, str) and len(step) <= 42 for step in result["steps"])
assert isinstance(result.get("confidence"), (int, float))
assert 0 <= result["confidence"] <= 1
print(json.dumps(result, ensure_ascii=False))
```

The schema and local checks both matter: parse the model's inner `response` and validate the fields and semantic bounds required by the application. Ollama's [API documentation](https://github.com/ollama/ollama/blob/main/docs/api.md#structured-outputs) documents JSON Schema structured outputs and the non-streaming response envelope.

## Measured behavior and limits

The successful warm probe returned a schema-valid plan with two short steps. It generated 56 tokens in 2.904 seconds (about 19.3 tokens/s); total request time was 4.824 seconds, model load 0.135 seconds, and prompt evaluation 0.643 seconds for 61 tokens. Treat these as measurements on the probed local machine, not a performance guarantee.

Earlier short-model probes demonstrate why validation is still needed: a request without bounded concise fields returned a confidence value of `80` when the application expected a 0-to-1 scale, and a later attempt hit the output-token cap and returned truncated malformed JSON. The final bounded schema request passed. Keep application-side parsing, schema checks, range checks, deadlines, and retry/failure handling.

The first 8B comparison was a cold call to cached `llama3.1:8b` (Q4_K_M): 22 generated tokens took 45.5 seconds, including a 29.7-second model load; the whole request took 94.3 seconds. It was not re-run warm and is not an apples-to-apples benchmark, but that observed cold latency was too high for the short multi-stage demo. The 1B result was measured warm after prior model calls.

`num_ctx` is the context window available to the prompt plus generated output; increasing it can raise memory use. `num_predict` caps generated tokens and can truncate output if too small. The values `2048` and `128` reproduce this probe; they are not universal production limits. Set them to fit the actual application's prompt sizes, output schemas, memory, and stage deadlines.

For a containerized app, use `http://host.docker.internal:11434` only after the Main-owned Docker-to-host reachability proof confirms it works in that runtime. This setup note does not establish that connectivity and does not imply other machines can reach the host service automatically.

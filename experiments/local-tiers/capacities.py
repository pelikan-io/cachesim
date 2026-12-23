"""GPU prefix-cache capacities, in tokens, for Qwen3-8B at TP 1.

Not measured on a GPU. Each is vLLM's KV-cache budget worked by hand:
gpu_memory_utilization (0.92, vLLM's default) times the total memory torch
reports, less the weights and an assumed 4 GiB for activations, CUDA graphs and
non-torch memory, divided by the KV bytes per token, rounded down to whole
16-token blocks.

- Total memory: 79.19 GiB for an H100 80 GB and 139.8 GiB for an H200 141 GB.
  These are the totals vLLM's memory-profiling log line commonly shows for
  those cards; they were not read from a device here.
- Weights: 16,381,549,654 bytes, `totalFileSize` of Qwen/Qwen3-8B at revision
  b968826d9c46dd6066d109eabc6255188de91218 on the Hugging Face API (BF16,
  8,190,735,360 parameters).
- 4 GiB of non-KV memory is an assumption. vLLM measures it by profiling.
- KV bytes per token: 2 x 36 layers x 8 KV heads x 128 x 2 bytes = 147,456.

Prints `name,tokens,chunks` lines; run.sh reads them.
"""

GIB = 2**30
KV_BYTES_PER_TOKEN = 147_456
WEIGHTS = 16_381_549_654
OVERHEAD = 4 * GIB
UTIL = 0.92
CHUNK_TOKENS = 256
BLOCK = 16

GPUS = [("h100", 79.19), ("h200", 139.8)]
# config.json of Qwen/Qwen3-8B at the revision above; the repository's
# fixture copy omits this field.
MAX_POSITION_EMBEDDINGS = 40_960


def tokens(total_gib):
    kv = UTIL * total_gib * GIB - WEIGHTS - OVERHEAD
    return int(kv // KV_BYTES_PER_TOKEN) // BLOCK * BLOCK


if __name__ == "__main__":
    for name, total in GPUS:
        t = tokens(total)
        print(f"{name},{t},{t // CHUNK_TOKENS}")

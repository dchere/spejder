# spejder.llm

**Purpose:**
Thin wrapper around `llama_cpp.Llama` so workflows stay decoupled from the native GGUF runtime.

**API:**
- `LocalLLM(model_path, n_ctx=8192, verbose=False)` — lazy-loads on first `generate`
- `generate(prompt, max_tokens=256, stop=None) -> str`
- `summarize(text, max_tokens=200) -> str`
- `classify(text, taxonomy_prompt, max_tokens=128) -> str`

**Constraints:**
- Model path from profile (`default_model`, `n_ctx`) or CLI `--model`.
- Quiet mode / `--quiet-model` suppresses native llama.cpp stdout/stderr during init.
- Missing `llama-cpp-python` → `load()` raises `RuntimeError`.
- Career-alert synthesis (`jobs/parsing/artifact_synth.py`) may call `generate` when `career_alert_synth_enabled` and ingest finds zero positions; GGUF-only via `default_model` — no new public API here.

**GGUF recipe (operator):**
Install `llama-cpp-python`, place a GGUF file, pass `--model` or set `default_model` in `profile.json`. Landing page points here; full CLI flags stay in [`cli.md`](cli.md).

**Dependencies:**
- Optional `llama_cpp` (llama-cpp-python)

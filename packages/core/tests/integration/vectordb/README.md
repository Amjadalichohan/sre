# Weaviate Integration Tests (Real Embeddings)

These tests are planned but not active yet.

- Current suite uses **mock embeddings** (deterministic, no API key required).
- Real embedding tests will require a provider key (e.g., `OPENAI_API_KEY`).
- When available:
  - Start Weaviate with `ENABLE_MODULES=text2vec-openai`
  - Export `OPENAI_API_KEY`
  - Run with: `INTEGRATION=1 pnpm test:integration:weaviate`

✅ Safe to skip for now; all required tests already pass.

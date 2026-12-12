import { defineConfig } from "vite";

// The generated Wasm loader uses dynamic import for its JS glue.
export default defineConfig({ worker: { format: "es" } });

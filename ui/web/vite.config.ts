import { defineConfig } from "vite";

export default defineConfig({
  // UniFFI's module worker imports its glue dynamically. The .wasm URL is
  // fetched directly, so Vite also needs access to that generated package.
  worker: { format: "es" },
  server: { fs: { allow: [".", "../generated/browser/pkg"] } },
});

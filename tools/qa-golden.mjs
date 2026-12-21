// Resolve this build's exact artifact, even in a shared target directory.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const output = execFileSync("cargo", [
  "build", "--locked", "--target", "wasm32-unknown-unknown",
  "--features", "qa", "--test", "qa_golden", "--message-format=json",
], { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] });
const artifact = output.trim().split("\n").map(line => JSON.parse(line)).find(
  item => item.reason === "compiler-artifact" && item.target.name === "qa_golden",
);
if (!artifact?.executable?.endsWith(".wasm")) {
  throw new Error("missing QA Wasm artifact");
}
const { instance } = await WebAssembly.instantiate(readFileSync(artifact.executable));
if (instance.exports.main(0, 0) !== 0) {
  throw new Error("Wasm QA golden failed");
}

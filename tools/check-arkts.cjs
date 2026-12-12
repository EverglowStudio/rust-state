// Syntax only. The DevEco TypeScript fork needs the ArkUI component vocabulary.
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const sdk = process.env.OHOS_NDK_HOME || "/Applications/DevEco-Studio.app/Contents/sdk/default/openharmony";
const ts = require(join(sdk, "ets/build-tools/ets-loader/node_modules/typescript"));
const file = join(__dirname, "../ui/harmony/SearchPanel.ets");
const components = ["Row", "Column", "Button", "Text", "TextInput", "LoadingProgress", "List", "ListItem", "ForEach"];
const source = ts.createSourceFile(file, readFileSync(file, "utf8"), ts.ScriptTarget.Latest,
  true, ts.ScriptKind.ETS, { ets: { components } });
if (source.parseDiagnostics.length) {
  for (const d of source.parseDiagnostics) console.error(d.start, d.messageText);
  process.exitCode = 1;
} else {
  console.log("ArkTS syntax OK");
}

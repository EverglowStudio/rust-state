import * as platform from "../../generated/browser/platform.js";
import { connect } from "./host";
import type { Command } from "./protocol";

const submit = connect(platform, update => postMessage(update));
self.onmessage = ({ data }: MessageEvent<Command>) => submit(data);

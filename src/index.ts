import { readFileSync } from "node:fs";
import { defineOodaPlugin, type OodaPluginManifest } from "@unblocklabs/ooda-sdk";
import { SlackAdapter } from "./adapter.js";
import { createSlackTools } from "./tools.js";

const manifest = JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")) as OodaPluginManifest;

export default defineOodaPlugin({
  manifest,
  register(api) {
    const medium = new SlackAdapter(api.host);
    api.registerMedium(medium);
    for (const tool of createSlackTools(medium)) api.registerTool(tool);
  },
});

export { SlackAdapter } from "./adapter.js";
export { normalizeSlackConfig } from "./config.js";
export { classifySlackEvent } from "./classify.js";
export { markdownToSlack } from "./mrkdwn.js";
export { createSlackTools } from "./tools.js";

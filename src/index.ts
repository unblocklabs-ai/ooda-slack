import { defineOodaPlugin } from "@unblocklabs/ooda-sdk";
import { SlackAdapter } from "./adapter.js";
import { createSlackTools } from "./tools.js";

export default defineOodaPlugin({
  manifest: { id: "ooda-slack", name: "OODA Slack Medium", version: "0.1.0", sdkApiVersion: 1, entry: "./dist/index.js" },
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

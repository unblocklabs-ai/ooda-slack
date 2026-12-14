import { readFileSync } from "node:fs";
import { defineOodaPlugin, type OodaHostContext, type OodaPluginManifest } from "@unblocklabs/ooda-sdk";
import { SlackAdapter } from "./adapter.js";
import type { SlackDirectory } from "./directory.js";
import { createSlackTools } from "./tools.js";

type SlackCapabilityHost = Omit<OodaHostContext, "registerCapability"> & {
  registerCapability?(name: "slack.directory", capability: SlackDirectory): void;
};

const manifest = JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")) as OodaPluginManifest;

export default defineOodaPlugin({
  manifest,
  register(api) {
    const host: SlackCapabilityHost = api.host;
    const medium = new SlackAdapter(api.host);
    api.registerMedium(medium);
    api.registerWakeContributor({
      id: "ooda-slack-channel-context",
      lanes: ["user"],
      async contribute({ principal }) {
        if (principal.medium !== "slack" || principal.accountId !== medium.config.accountId || !principal.channelId) return null;
        const { systemPrompt, skills } = medium.channelOverrides(principal.channelId);
        const systemPromptAdditions = systemPrompt ? [systemPrompt] : [];
        if (skills?.length) {
          systemPromptAdditions.push(`Load and follow these skills for requests in this Slack channel: ${skills.join(", ")}.`);
        }
        return systemPromptAdditions.length ? { systemPromptAdditions } : null;
      },
    });
    host.registerCapability?.("slack.directory", medium.directory);
    for (const tool of createSlackTools(medium)) api.registerTool(tool);
  },
});

export { SlackAdapter } from "./adapter.js";
export { normalizeSlackConfig, type ChannelRule } from "./config.js";
export { classifySlackEvent } from "./classify.js";
export type { SlackDirectory } from "./directory.js";
export { markdownToSlack } from "./mrkdwn.js";
export { createSlackTools } from "./tools.js";

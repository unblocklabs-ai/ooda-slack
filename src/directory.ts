import { AsyncLocalStorage } from "node:async_hooks";
import { ErrorCode, WebClient, type UsersInfoResponse } from "@slack/web-api";
import { raceAbort } from "@unblocklabs/ooda-sdk";
import { slackError } from "./outbound.js";

interface SlackDirectoryUser {
  id: string;
  teamId?: string;
  name?: string;
  realName?: string;
  displayName?: string;
  email?: string;
  isBot?: boolean;
  isGuest?: boolean;
  deleted: boolean;
  tz?: string;
  title?: string;
}

function normalizeUser(user?: UsersInfoResponse["user"]): SlackDirectoryUser | null {
  if (!user?.id) return null;
  const { profile } = user;
  const isGuest = user.is_restricted === true || user.is_ultra_restricted === true ? true
    : user.is_restricted === false && user.is_ultra_restricted === false ? false : undefined;
  return {
    id: user.id,
    teamId: user.team_id?.trim() || undefined,
    name: user.name,
    realName: user.real_name ?? profile?.real_name,
    displayName: profile?.display_name,
    email: profile?.email,
    isBot: user.id === "USLACKBOT" ? true : user.is_bot,
    isGuest,
    deleted: user.deleted ?? false,
    tz: user.tz,
    title: profile?.title,
  };
}

export function createSlackDirectory(context: () => { token: string; shutdown: AbortSignal }) {
  const requestSignal = new AsyncLocalStorage<AbortSignal>();
  let web: WebClient | undefined;

  async function callDirectory<T>(method: "users.list" | "users.info", call: (client: WebClient) => Promise<T>, caller?: AbortSignal) {
    const { token, shutdown } = context();
    const signal = caller ? AbortSignal.any([caller, shutdown]) : shutdown;
    if (signal.aborted) throw new DOMException("Aborted", "AbortError");
    if (!web || web.token !== token) {
      web = new WebClient(token, {
        retryConfig: { retries: 0 },
        rejectRateLimitedCalls: true,
        // Slack's queue starts waiting jobs in the previous job's async context.
        maxRequestConcurrency: Infinity,
        requestInterceptor: (request) => {
          const signal = requestSignal.getStore();
          if (!signal) throw new Error("Missing Slack directory request signal");
          return { ...request, signal };
        },
      });
    }
    const client = web;
    return raceAbort(requestSignal.run(signal, () => call(client)).catch((error: unknown) => {
      const code = typeof error === "object" && error !== null && "code" in error && error.code === ErrorCode.RateLimitedError
        ? "ratelimited" : slackError(error);
      if (method === "users.info" && code === "user_not_found") return null;
      throw new Error(`Slack ${method} failed${code ? `: ${code}` : ""}`);
    }), signal);
  }

  return {
    async listUsers({ cursor, limit = 200, signal }: { cursor?: string; limit?: number; signal?: AbortSignal } = {}) {
      const pageSize = Number.isNaN(limit) ? 200 : Math.min(1000, Math.max(1, Math.trunc(limit)));
      const response = await callDirectory("users.list", (client) => client.users.list({ cursor, limit: pageSize }), signal);
      const users = (response?.members ?? []).map(normalizeUser).filter((user) => user !== null);
      const nextCursor = response?.response_metadata?.next_cursor;
      return nextCursor ? { users, nextCursor } : { users };
    },
    async getUser(userId: string, { signal }: { signal?: AbortSignal } = {}) {
      const response = await callDirectory("users.info", (client) => client.users.info({ user: userId }), signal);
      return response?.ok && response.user?.id === userId ? normalizeUser(response.user) : null;
    },
  };
}

export type SlackDirectory = ReturnType<typeof createSlackDirectory>;

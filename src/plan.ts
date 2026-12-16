import { boundedText, type SlackBlocks } from "./outbound.js";

export type TaskStatus = "pending" | "in_progress" | "complete" | "error";
export type TaskCardBlock = Extract<SlackBlocks[number], { type: "task_card" }>;
export type PlanBlock = Extract<SlackBlocks[number], { type: "plan" }>;
export type RichTextBlock = NonNullable<TaskCardBlock["details"]>;

/** Slack renders at most 50 task cards inside one plan block. */
export const PLAN_MAX_TASKS = 50;
/** Slack's task_id and block_id ceiling. */
const MAX_ID = 255;

export interface PlanTask {
  id: string;
  title: string;
  status: TaskStatus;
  details?: string;
  output?: string;
}

const STATUS_ALIASES: Record<string, TaskStatus> = {
  pending: "pending", todo: "pending", queued: "pending", waiting: "pending", not_started: "pending",
  in_progress: "in_progress", running: "in_progress", active: "in_progress", working: "in_progress", started: "in_progress",
  complete: "complete", completed: "complete", done: "complete", ok: "complete", success: "complete", succeeded: "complete",
  error: "error", failed: "error", failure: "error", blocked: "error", cancelled: "error", canceled: "error",
};

/** Normalizes human status words; unknown or missing values use the fallback. */
export function normalizeTaskStatus(value: unknown, fallback: TaskStatus): TaskStatus {
  if (typeof value !== "string") return fallback;
  return STATUS_ALIASES[value.trim().toLowerCase().replace(/[\s-]+/g, "_")] ?? fallback;
}

export function richText(text: string | undefined, max: number): RichTextBlock | undefined {
  const paragraphs = boundedText(text?.trim() ?? "", max).split(/\n{2,}/).filter(Boolean);
  if (!paragraphs.length) return;
  return {
    type: "rich_text",
    elements: paragraphs.flatMap((paragraph, index) => (index ? ["\n", paragraph] : [paragraph]).map((text) => ({
      type: "rich_text_section", elements: [{ type: "text", text }],
    }))),
  };
}

/** Card/outcome bookkeeping tools that should never overwrite a child card's live operation line. */
export const QUIET_CARD_TOOLS: ReadonlySet<string> = new Set([
  "report_progress", "report_outcome", "progress_card",
]);

/** Internal delegation/status/card bookkeeping tools that should not stamp noisy "1/1 complete" plan headers on chat replies. */
export const QUIET_REPLY_TOOLS: ReadonlySet<string> = new Set([
  "spawn_orchestrator", "message_orchestrator", "orchestrator_status", "resolve_orchestrator",
  "sessions_spawn", "subagents", ...QUIET_CARD_TOOLS,
]);

/** Never render tool names or args directly. */
export function safeOperation(toolName: string, ended: boolean, isError?: boolean): string {
  if (isError) return "Tool step failed";
  switch (toolName) {
    case "bash": case "exec": case "process": return ended ? "Ran a command" : "Running a command";
    case "read": case "read_file": return ended ? "Read a file" : "Reading a file";
    case "write": case "edit": case "write_file": case "edit_file": case "apply_patch":
      return ended ? "Edited a file" : "Editing a file";
    case "list_files": case "glob": case "grep": case "find_files": case "search_files":
      return ended ? "Searched files" : "Searching files";
    case "codemode": return ended ? "Ran a script" : "Running a script";
    case "web_search": return ended ? "Searched the web" : "Searching the web";
    case "web_fetch": return ended ? "Fetched a page" : "Fetching a page";
    case "browser": case "browser_exec": case "browser_live":
      return ended ? "Used the browser" : "Using the browser";
    case "macos": case "macos_exec": case "macos_live": case "macos_screenshot": case "macos_act": case "macos_desktop":
      return ended ? "Used macOS" : "Using macOS";
    default: return ended ? "Finished a tool step" : "Working with tools";
  }
}

export function planProgress(tasks: readonly Pick<PlanTask, "status">[]): string {
  return `${tasks.filter(({ status }) => status === "complete").length}/${tasks.length} complete`;
}

/** Keeps the most recent tasks when a plan would exceed Slack's task ceiling. */
export function windowTasks<T>(tasks: readonly T[], room = PLAN_MAX_TASKS): T[] {
  return tasks.length > room ? tasks.slice(tasks.length - room) : [...tasks];
}

export function taskCard(task: PlanTask, limits: { title: number; body: number }): TaskCardBlock {
  const details = richText(task.details, limits.body);
  const output = richText(task.output, limits.body);
  return {
    type: "task_card",
    task_id: boundedText(task.id, MAX_ID),
    title: boundedText(task.title.trim() || "Task", limits.title),
    status: task.status,
    ...(details && { details }),
    ...(output && { output }),
  };
}

/**
 * Formats a plan title with an optional label, shortening the label (never the progress count or status)
 * so the whole title fits `limit`. `0` means no local limit.
 */
export function fitTitle(format: (label?: string) => string, label: string | undefined, limit: number): string {
  const full = format(label);
  if (!label || !limit || full.length <= limit) return boundedText(full, limit);
  const room = label.length - (full.length - limit);
  return boundedText(room > 1 ? format(boundedText(label, room)) : format(), limit);
}

/** Slack rejects a plan whose task IDs repeat, so later duplicates get `:2`, `:3`… within the ID ceiling. */
function uniqueTaskIds(tasks: readonly TaskCardBlock[]): TaskCardBlock[] {
  const seen = new Set<string>();
  return tasks.map((task) => {
    let id = task.task_id;
    for (let n = 2; seen.has(id); n++) {
      const suffix = `:${n}`;
      id = `${task.task_id.slice(0, MAX_ID - suffix.length).replace(/[\uD800-\uDBFF]$/, "")}${suffix}`;
    }
    seen.add(id);
    return id === task.task_id ? task : { ...task, task_id: id };
  });
}

export function planBlock(title: string, tasks: readonly PlanTask[], limits: { title: number; body: number }, blockId?: string): PlanBlock {
  return {
    type: "plan",
    ...(blockId && { block_id: boundedText(blockId, MAX_ID) }),
    title: boundedText(title.trim() || "Plan", limits.title),
    tasks: uniqueTaskIds(windowTasks(tasks).map((task) => taskCard(task, limits))),
  };
}

const MARKERS: Record<TaskStatus, string> = { pending: "○", in_progress: "▸", complete: "✓", error: "✗" };

/** One plain-text line per task, for section fallbacks and notification text. */
export function taskLine(task: Pick<PlanTask, "title" | "status" | "details">): string {
  return `${MARKERS[task.status]} ${task.title}${task.details ? ` — ${task.details}` : ""}`;
}

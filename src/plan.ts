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
  "report", "report_progress", "report_outcome",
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
    case "subagents": return ended ? "Coordinated workers" : "Coordinating workers";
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

/** Below this many characters a shortened label stops identifying its task. */
const MIN_TITLE_LABEL = 12;

/**
 * Fits `before + label + after` within `limit` (`0` means no local limit). The label is shortened first; when too
 * little of it would remain, the progress suffix and then the status prefix are dropped instead of the label.
 */
export function fitTitle(label: string, limit: number, before = "", after = ""): string {
  for (const [prefix, suffix] of [[before, after], [before, ""]]) {
    const room = limit - prefix.length - suffix.length;
    if (!limit || label.length <= room || room >= MIN_TITLE_LABEL) return `${prefix}${boundedText(label, limit && room)}${suffix}`;
  }
  return boundedText(label, limit);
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

import {
  AuthOrchestrationOperateScope,
  type EnvironmentId,
  type ScopedThreadRef,
  type ServerConfig,
} from "@t3tools/contracts";
import type { Atom, AtomRegistry } from "effect/reactivity";
import { msg, type M } from "gt-i18n";

import { threadKey } from "./entities.ts";
import { threadRuntimeCanArchive } from "./models.ts";
import type { EnvironmentThreadShell } from "./shell.ts";
import type { createEnvironmentThreadShellAtoms } from "./threadShell.ts";
import { canSnooze, effectiveSnoozed } from "./threadSettled.ts";

type DelegateSelector = ReturnType<
  typeof createEnvironmentThreadShellAtoms
>["settledRemoteDelegates"];

/** Capture the candidates while the parent is visible. Only ask once its own archive succeeds. */
export function prepareDelegateArchive(options: {
  parent: EnvironmentThreadShell;
  registry: AtomRegistry.AtomRegistry;
  configs: Atom.Atom<ReadonlyMap<EnvironmentId, ServerConfig>>;
  hasScope: (id: EnvironmentId, scope: typeof AuthOrchestrationOperateScope) => boolean;
  select: DelegateSelector;
  refreshArchive?: (environmentId: EnvironmentId) => void;
  m: M;
}) {
  const { parent, registry, configs, hasScope, select, m } = options;
  // An older server would ignore the precondition and archive an active task.
  const supported = (id: EnvironmentId) =>
    registry.get(configs).get(id)?.environment.capabilities.settledDelegateArchive === true &&
    hasScope(id, AuthOrchestrationOperateScope);
  const ref = { environmentId: parent.environmentId, threadId: parent.id };
  const targets = select(registry, ref, supported);
  if (targets.length === 0) return null;
  return {
    question: m(msg`Also archive settled tasks on other machines (${{ count: targets.length }})?`),
    detail: m(
      msg`“${{ title: parent.title }}” is archived. Only tasks it delegated directly to connected machines are included.`,
    ),
    async run(
      archive: (
        target: (typeof targets)[number],
      ) => Promise<{ readonly _tag: "Success" | "Failure" }>,
      onArchived: (ref: ScopedThreadRef) => void,
    ) {
      const current = new Set(
        select(registry, ref, supported).map(({ environmentId, input }) =>
          threadKey({ environmentId, threadId: input.threadId }),
        ),
      );
      const results = await Promise.allSettled(
        targets.map(async (target) => {
          const { environmentId, input } = target;
          const child = { environmentId, threadId: input.threadId };
          if (!current.has(threadKey(child))) return null;
          const result = await archive(target);
          return result._tag === "Success" ? child : null;
        }),
      );
      const archived = results.flatMap((result) =>
        result.status === "fulfilled" && result.value !== null ? [result.value] : [],
      );
      for (const child of archived) onArchived(child);
      for (const id of new Set(archived.map((child) => child.environmentId))) {
        options.refreshArchive?.(id);
      }
      const count = targets.length - archived.length;
      return count === 0
        ? null
        : m(msg`Some remote tasks were skipped (${{ count }}). Check their status and connection.`);
    },
  };
}

export type ThreadSelectionState =
  | { readonly active: false }
  | {
      readonly active: true;
      readonly phase: "selecting" | "deleting";
      readonly selectedKeys: ReadonlySet<string>;
    };

export const IDLE_THREAD_SELECTION: ThreadSelectionState = { active: false };

export function threadSelectionKey(
  thread: Pick<EnvironmentThreadShell, "environmentId" | "id">,
): string {
  return `${thread.environmentId}:${thread.id}`;
}

export function enterThreadSelection(initialKey?: string): ThreadSelectionState {
  return {
    active: true,
    phase: "selecting",
    selectedKeys: initialKey === undefined ? new Set<string>() : new Set<string>([initialKey]),
  };
}

export function exitThreadSelection(): ThreadSelectionState {
  return IDLE_THREAD_SELECTION;
}

export function beginThreadSelectionDelete(state: ThreadSelectionState): ThreadSelectionState {
  if (!state.active || state.phase === "deleting") return state;
  return { active: true, phase: "deleting", selectedKeys: state.selectedKeys };
}

export function finishThreadSelectionDelete(
  state: ThreadSelectionState,
  deletedKeys: ReadonlySet<string>,
  availableKeys?: ReadonlySet<string>,
): ThreadSelectionState {
  if (!state.active) return state;
  const base = availableKeys === undefined ? state : pruneThreadSelection(state, availableKeys);
  if (!base.active) return base;
  if (deletedKeys.size === 0) {
    return base.phase === "selecting"
      ? base
      : { active: true, phase: "selecting", selectedKeys: base.selectedKeys };
  }
  const remaining = new Set<string>();
  for (const key of base.selectedKeys) {
    if (!deletedKeys.has(key)) remaining.add(key);
  }
  return remaining.size === 0
    ? IDLE_THREAD_SELECTION
    : { active: true, phase: "selecting", selectedKeys: remaining };
}

export function toggleThreadSelection(
  state: ThreadSelectionState,
  key: string,
): ThreadSelectionState {
  if (!state.active || state.phase === "deleting") return state;
  const next = new Set(state.selectedKeys);
  if (next.has(key)) next.delete(key);
  else next.add(key);
  return { active: true, phase: "selecting", selectedKeys: next };
}

export function areAllVisibleThreadsSelected(
  state: ThreadSelectionState,
  visibleKeys: ReadonlyArray<string>,
): boolean {
  return (
    state.active &&
    visibleKeys.length > 0 &&
    visibleKeys.every((key) => state.selectedKeys.has(key))
  );
}

export function toggleSelectAllThreads(
  state: ThreadSelectionState,
  visibleKeys: ReadonlyArray<string>,
): ThreadSelectionState {
  if (!state.active || state.phase === "deleting") return state;
  if (areAllVisibleThreadsSelected(state, visibleKeys)) {
    return { active: true, phase: "selecting", selectedKeys: new Set() };
  }
  return { active: true, phase: "selecting", selectedKeys: new Set(visibleKeys) };
}

export function removeSelectedThreadKeys(
  state: ThreadSelectionState,
  removedKeys: ReadonlySet<string>,
  availableKeys?: ReadonlySet<string>,
): ThreadSelectionState {
  if (!state.active || removedKeys.size === 0) return state;
  const base = availableKeys === undefined ? state : pruneThreadSelection(state, availableKeys);
  if (!base.active) return base;
  let changed = base !== state;
  const next = new Set<string>();
  for (const key of base.selectedKeys) {
    if (removedKeys.has(key)) changed = true;
    else next.add(key);
  }
  if (next.size === 0) return IDLE_THREAD_SELECTION;
  return changed ? { active: true, phase: base.phase, selectedKeys: next } : state;
}

export function pruneThreadSelection(
  state: ThreadSelectionState,
  availableKeys: ReadonlySet<string>,
): ThreadSelectionState {
  if (!state.active || state.selectedKeys.size === 0) return state;
  let changed = false;
  const next = new Set<string>();
  for (const key of state.selectedKeys) {
    if (availableKeys.has(key)) next.add(key);
    else changed = true;
  }
  return changed ? { active: true, phase: state.phase, selectedKeys: next } : state;
}

export type BulkPrimaryThreadAction = "settle" | "unsettle" | "archive" | null;
export type BulkSecondaryThreadAction = "snooze" | "unsnooze";

export interface BulkThreadActionsPlan {
  readonly selectedThreads: ReadonlyArray<EnvironmentThreadShell>;
  readonly settle: ReadonlyArray<EnvironmentThreadShell>;
  readonly unsettle: ReadonlyArray<EnvironmentThreadShell>;
  readonly snooze: ReadonlyArray<EnvironmentThreadShell>;
  readonly unsnooze: ReadonlyArray<EnvironmentThreadShell>;
  readonly pin: ReadonlyArray<EnvironmentThreadShell>;
  readonly unpin: ReadonlyArray<EnvironmentThreadShell>;
  readonly regenerateTitle: ReadonlyArray<EnvironmentThreadShell>;
  readonly markUnread: ReadonlyArray<EnvironmentThreadShell>;
  readonly archive: ReadonlyArray<EnvironmentThreadShell>;
  readonly delete: ReadonlyArray<EnvironmentThreadShell>;
  readonly primaryAction: BulkPrimaryThreadAction;
  readonly secondaryAction: BulkSecondaryThreadAction;
}

export function resolveBulkThreadActions(input: {
  readonly threads: ReadonlyArray<EnvironmentThreadShell>;
  readonly now: string;
  readonly settlementEnvironmentIds: ReadonlySet<EnvironmentId>;
  readonly snoozeEnvironmentIds: ReadonlySet<EnvironmentId>;
  readonly pinningEnvironmentIds: ReadonlySet<EnvironmentId>;
  readonly titleRegenerationEnvironmentIds: ReadonlySet<EnvironmentId>;
  readonly canOperateEnvironment: (environmentId: EnvironmentId) => boolean;
  readonly isTriageAllowed: (environmentId: EnvironmentId) => boolean;
  readonly queuedThreadKeys?: ReadonlySet<string>;
}): BulkThreadActionsPlan {
  const settle: EnvironmentThreadShell[] = [];
  const unsettle: EnvironmentThreadShell[] = [];
  const snooze: EnvironmentThreadShell[] = [];
  const unsnooze: EnvironmentThreadShell[] = [];
  const pin: EnvironmentThreadShell[] = [];
  const unpin: EnvironmentThreadShell[] = [];
  const regenerateTitle: EnvironmentThreadShell[] = [];
  const markUnread: EnvironmentThreadShell[] = [];
  const archive: EnvironmentThreadShell[] = [];
  const deleteTargets: EnvironmentThreadShell[] = [];

  for (const thread of input.threads) {
    const envId = thread.environmentId;
    const key = threadSelectionKey(thread);
    const canOperate = input.canOperateEnvironment(envId);
    const canTriage = canOperate || input.isTriageAllowed(envId);
    const settlementSupported = input.settlementEnvironmentIds.has(envId);
    const snoozeSupported = input.snoozeEnvironmentIds.has(envId);
    const pinningSupported = input.pinningEnvironmentIds.has(envId);
    const titleRegenSupported = input.titleRegenerationEnvironmentIds.has(envId);
    const isSnoozed = snoozeSupported && effectiveSnoozed(thread, { now: input.now });

    if (canTriage && settlementSupported) {
      if (thread.settledOverride === "settled") {
        if (input.queuedThreadKeys?.has(key) !== true) unsettle.push(thread);
      } else {
        settle.push(thread);
      }
    }
    if (canTriage && snoozeSupported) {
      if (isSnoozed) unsnooze.push(thread);
      if (canSnooze(thread, { now: input.now })) snooze.push(thread);
    }
    if (canOperate && pinningSupported) {
      if (thread.pinnedAt != null) unpin.push(thread);
      else pin.push(thread);
    }
    if (canOperate && titleRegenSupported && thread.titleRegeneration == null) {
      regenerateTitle.push(thread);
    }
    if (
      canOperate &&
      thread.latestRun?.completedAt != null &&
      threadRuntimeCanArchive(thread.runtime)
    ) {
      markUnread.push(thread);
    }
    if (canOperate && threadRuntimeCanArchive(thread.runtime)) {
      archive.push(thread);
    }
    if (canOperate) {
      deleteTargets.push(thread);
    }
  }

  const primaryAction: BulkPrimaryThreadAction =
    settle.length > 0
      ? "settle"
      : unsettle.length > 0
        ? "unsettle"
        : archive.length > 0 &&
            input.threads.every(
              (thread) => !input.settlementEnvironmentIds.has(thread.environmentId),
            )
          ? "archive"
          : null;

  const secondaryAction: BulkSecondaryThreadAction =
    input.threads.length > 0 && unsnooze.length === input.threads.length ? "unsnooze" : "snooze";

  return {
    selectedThreads: input.threads,
    settle,
    unsettle,
    snooze,
    unsnooze,
    pin,
    unpin,
    regenerateTitle,
    markUnread,
    archive,
    delete: deleteTargets,
    primaryAction,
    secondaryAction,
  };
}

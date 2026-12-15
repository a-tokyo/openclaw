// Msteams plugin module implements message handler mock support support behavior.
import { vi } from "vitest";
import { getMSTeamsTestRuntimeState } from "../monitor-handler.test-helpers.js";

export function getRuntimeApiMockState() {
  return getMSTeamsTestRuntimeState();
}

const replyDispatcherMock = vi.hoisted(() =>
  vi.fn((_params: Record<string, unknown>) => ({
    dispatcherOptions: {},
    delivery: { deliver: vi.fn(async () => undefined) },
    replyOptions: {},
  })),
);

export function getReplyDispatcherMock() {
  return replyDispatcherMock;
}

vi.mock("../reply-dispatcher.js", () => ({
  createMSTeamsReplyDispatcher: replyDispatcherMock,
}));

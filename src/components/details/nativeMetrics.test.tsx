import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { FleetChecks } from "../../bindings/FleetChecks";
import type { FleetView } from "../../bindings/FleetView";
import type { MachineView } from "../../bindings/MachineView";
import { previewChecks, previewFleet } from "../../lib/preview";
import { MachineDetail } from "./MachineDetail";
import { MachineTable } from "./MachineTable";
import { Overview } from "./Overview";

const GB = 1e9;
const ago = (secs: number) => new Date(Date.now() - secs * 1000).toISOString();

/** The demo's `studio`, onboarded: what the backend sends for a stream in this state. */
function onboarded(connection: MachineView["connection"], asOf: string | null): { view: FleetView; machine: MachineView } {
  const view = previewFleet();
  const demo = view.machines.find((m) => m.displayName === "studio")!;
  const stale = connection.kind !== "connected";
  const machine: MachineView = {
    ...demo,
    connection,
    health: null,
    diagnostics: null,
    warnings: [],
    native: { name: "studio.test", reading: asOf ? { asOf, stale, cpuPercent: 37, memoryAvailableBytes: 12 * 1024 ** 3, diskFreeBytes: 345 * GB } : null },
    desired: { ...demo.desired!, checkedAt: null, error: null, plan: [], pendingChanges: 0, checks: [], checksAt: null },
  };
  return { view: { ...view, issues: [], machines: view.machines.map((m) => (m === demo ? machine : m)) }, machine };
}

function text(node: ReactNode, view: FleetView, checks?: FleetChecks): string {
  const client = new QueryClient();
  if (checks) client.setQueryData(["checks", view.settingsRevision], checks);
  return renderToStaticMarkup(<QueryClientProvider client={client}>{node}</QueryClientProvider>);
}
const plain = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/&#x27;/g, "'").replace(/\s+/g, " ");
const card = (html: string) => html.split("<article").find((part) => part.includes('data-machine="studio"'))!;

describe("a machine on Fleet's own connection", () => {
  it("shows live free space without inventing a percentage, apart from health and drift", async () => {
    const { view, machine } = onboarded({ kind: "connected", checkedAt: ago(1) }, ago(1));
    const html = card(text(<Overview view={view} />, view, await previewChecks()));
    expect(plain(html)).toMatch(/CPU 37% Memory 12(\.0)? GB free Disk 345 GB free/);
    expect(plain(html)).not.toContain("Old usage");
    // Health and configuration still come from the saved checks, which the stream can't change.
    expect([...html.matchAll(/data-state="(\w+)"/g)].map((m) => m[1])).toEqual(["clean", "clean"]);
    const none = card(text(<Overview view={view} />, view, { state: "missing", path: "/fake" }));
    expect([...none.matchAll(/data-state="(\w+)"/g)].map((m) => m[1])).toEqual(["missing", "missing"]);

    const page = plain(text(<MachineDetail machine={machine} view={view} />, view));
    expect(page).toContain("Fleet connection Connected");
    expect(page).toContain("Not checked");
    expect(page).toContain("Disk alerts need the disk's size");
    expect(page).not.toContain("disk space below 10%");
    expect(page).not.toMatch(/In sync|No warnings|read over SSH every/);
    expect(plain(text(<MachineTable machines={[machine]} runnerLists="read" />, view))).toMatch(/37% 12(\.0)? GB free 345 GB free/);
  });

  it("marks the last reading old when the stream stops, on every page", () => {
    const { view, machine } = onboarded({ kind: "stale", checkedAt: ago(90), reason: "Fleet's own connection isn't working: disconnected." }, ago(90));
    expect(plain(card(text(<Overview view={view} />, view, { state: "missing", path: "/fake" })))).toContain("Old usage, read 1m ago");
    const page = plain(text(<MachineDetail machine={machine} view={view} />, view));
    expect(page).toContain("Showing the last reading, from 1m ago");
    expect(page).toContain("isn't working: disconnected.");
    expect(plain(text(<MachineTable machines={[machine]} runnerLists="read" />, view))).toContain("as of 1m ago");
  });

  it("shows no numbers before the first reading, and never names SSH as the source", () => {
    const { view, machine } = onboarded({ kind: "error", detail: "Fleet's own connection isn't working: connection timed out." }, null);
    const overview = plain(card(text(<Overview view={view} />, view, { state: "missing", path: "/fake" })));
    expect(overview).toContain("No usage read yet");
    expect(overview).not.toMatch(/\d+%/);
    const page = plain(text(<MachineDetail machine={machine} view={view} />, view));
    expect(page).toContain("Couldn't read this machine over Fleet's own connection");
    expect(page).not.toMatch(/over SSH, from|SSH unavailable|this machine over SSH/);
  });
});

import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import { createMockClient } from "../../api/mockClient";
import { ApiError, type ApiClient, type Composition } from "../../api/types";
import { renderApp } from "../../test/utils";
import { describeConfig } from "./RunsPage";

const composition: Composition = {
  name: "Ward 6 mix",
  totalBuildings: 40,
  seeds: {},
  maxRuns: 50,
  convergence: false,
  entries: [
    { typeId: "sf", mode: "fraction", minFraction: 0, maxFraction: 1 },
    { typeId: "office", mode: "count", count: 2 },
  ],
};

describe("My runs page (L1-6b)", () => {
  it("is reachable from the navigation", async () => {
    const user = userEvent.setup();
    await renderApp({ route: "/composition", role: "client" });
    await user.click(screen.getByRole("link", { name: /my runs/i }));
    expect(await screen.findByRole("heading", { name: /my runs/i })).toBeInTheDocument();
  });

  it("shows a loading indicator, then an empty state with a way to start a run", async () => {
    await renderApp({ route: "/runs", role: "client" });
    expect(screen.getByRole("progressbar", { name: /loading your runs/i })).toBeInTheDocument();
    expect(await screen.findByText(/you have not started any runs yet/i)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /compose a neighbourhood/i })).toHaveAttribute("href", "/composition");
  });

  it("lists runs newest first with when, a description, the state and the right link", async () => {
    const client = createMockClient({ runsPerTick: 100, tickMs: 1, pointsPerYear: 96 * 4 });
    await client.login("client");
    const first = await client.startRun({ kind: "custom", composition });
    await client.watchRun(first.runId, () => undefined, new AbortController().signal); // finishes
    const second = await client.startRun({ kind: "custom", composition: { ...composition, name: "Second" } });
    await renderApp({ route: "/runs", role: "client", client });
    const items = await screen.findAllByRole("listitem");
    expect(items).toHaveLength(2);
    expect(await within(items[0]).findByText(/^Second: 40 buildings/)).toBeInTheDocument();
    expect(items[0]).toHaveTextContent(/queued/i);
    expect(within(items[0]).getByRole("link", { name: /view progress/i })).toHaveAttribute("href", `/runs/${second.runId}`);
    expect(await within(items[1]).findByText(/Ward 6 mix: 40 buildings/)).toBeInTheDocument();
    expect(items[1]).toHaveTextContent(/finished/i);
    expect(within(items[1]).getByRole("link", { name: /view results/i })).toHaveAttribute("href", `/results/${first.runId}`);
    expect(items[1]).toHaveTextContent(/requested/i);
  });

  it("shows the server's error and lets the user retry", async () => {
    const user = userEvent.setup();
    const base = createMockClient({ pointsPerYear: 96 * 4 });
    let fail = true;
    const client: ApiClient = {
      ...base,
      listRuns: async (p) => {
        if (fail) throw new ApiError(500, "database unavailable");
        return base.listRuns(p);
      },
    };
    await renderApp({ route: "/runs", role: "client", client });
    expect(await screen.findByText(/database unavailable/)).toBeInTheDocument();
    fail = false;
    await user.click(screen.getByRole("button", { name: /try again/i }));
    expect(await screen.findByText(/you have not started any runs yet/i)).toBeInTheDocument();
  });

  it("pages through long lists with keyboard-operable buttons", async () => {
    const user = userEvent.setup();
    const client = createMockClient({ pointsPerYear: 96 * 4 });
    await client.login("client");
    for (let i = 0; i < 23; i++) await client.startRun({ kind: "custom", composition: { ...composition, name: `n${i}` } });
    await renderApp({ route: "/runs", role: "client", client });
    expect(await screen.findAllByRole("listitem")).toHaveLength(20);
    expect(screen.getByText(/runs 1 to 20 of 23/i)).toBeInTheDocument();
    const next = screen.getByRole("button", { name: /next page/i });
    next.focus();
    await user.keyboard("{Enter}");
    expect(await screen.findByText(/runs 21 to 23 of 23/i)).toBeInTheDocument();
    expect(screen.getAllByRole("listitem")).toHaveLength(3);
    expect(screen.getByRole("button", { name: /next page/i })).toBeDisabled();
  });
});

describe("mock GET /runs has the API's shape", () => {
  it("returns items, total, limit and offset, newest first, only after sign-in", async () => {
    const client = createMockClient({ pointsPerYear: 96 * 4 });
    await expect(client.listRuns()).rejects.toMatchObject({ status: 401 });
    await client.login("client");
    const a = await client.startRun({ kind: "custom", composition });
    const b = await client.startRun({ kind: "custom", composition });
    const page = await client.listRuns({ limit: 1, offset: 0 });
    expect(page).toMatchObject({ total: 2, limit: 1, offset: 0 });
    expect(page.items.map((i) => i.runId)).toEqual([b.runId]);
    expect(page.items[0]).toEqual({ runId: b.runId, state: "queued", createdAt: expect.any(String), finishedAt: null, owner: "demo-data-client", errorMessage: null });
    expect((await client.listRuns({ offset: 1 })).items.map((i) => i.runId)).toEqual([a.runId]);
  });
});

describe("describeConfig: a short plain description of the stored neighbourhood", () => {
  it("uses the scenario name, building count and building types", () => {
    expect(describeConfig({ scenario: { name: "Ward 6" }, composition: { total_buildings: 40, categories: { sf: {}, office: {} } } }, (id) => (id === "sf" ? "Single-family detached" : id))).toBe(
      "Ward 6: 40 buildings (Single-family detached, office)",
    );
  });
  it("copes with a predefined composition and with nothing recorded", () => {
    expect(describeConfig({ scenario: { name: ["dc_small_mixed"] } }, (x) => x)).toBe("dc_small_mixed");
    expect(describeConfig(null, (x) => x)).toBe("No description recorded for this run");
  });
});

// QA L2-2 (FR-WEB-4): the "Download the numbers" section under hostile timing (double clicks, failures, unmount).
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createMockClient } from "../api/mockClient";
import { ApiError, type ApiClient, type CsvFile } from "../api/types";
import { renderApp } from "../test/utils";

vi.mock("../charts/EChart", () => ({ EChart: (p: { ariaLabel: string }) => <div role="img" aria-label={p.ariaLabel} /> }));

let created: string[];
let revoked: string[];
let clicks: string[];

beforeEach(() => {
  created = [];
  revoked = [];
  clicks = [];
  let n = 0;
  vi.stubGlobal(
    "URL",
    Object.assign(URL, {
      createObjectURL: vi.fn(() => {
        const u = `blob:qa/${++n}`;
        created.push(u);
        return u;
      }),
      revokeObjectURL: vi.fn((u: string) => void revoked.push(u)),
    }),
  );
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (this: HTMLAnchorElement) {
    clicks.push(this.download);
  });
});
afterEach(() => vi.restoreAllMocks());

const section = async () => within(await screen.findByRole("region", { name: /download the numbers/i }));

function deferredClient() {
  const base = createMockClient({ pointsPerYear: 96 * 20 });
  const pending: { res: string; resolve: (f: CsvFile) => void; reject: (e: unknown) => void }[] = [];
  const client: ApiClient = {
    ...base,
    downloadCsv: (_id, res) => new Promise<CsvFile>((resolve, reject) => void pending.push({ res, resolve, reject })),
  };
  return { client, pending };
}

describe("QA L2-2: download section timing and failure", () => {
  it("a double click starts one download, not two", async () => {
    const { client, pending } = deferredClient();
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    const btn = s.getByRole("button", { name: "Hourly (CSV)" });
    fireEvent.click(btn);
    fireEvent.click(btn);
    expect(pending).toHaveLength(1);
  });

  it("after a failure the button is enabled again (not stuck in 'Preparing')", async () => {
    const { client, pending } = deferredClient();
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    fireEvent.click(s.getByRole("button", { name: "Hourly (CSV)" }));
    await act(async () => pending[0].reject(new ApiError(0, "Cannot reach the API. Check that it is running and try again.")));
    expect(await s.findByRole("alert")).toHaveTextContent("The hourly file could not be downloaded: Cannot reach the API.");
    expect(s.getByRole("button", { name: "Hourly (CSV)" })).toBeEnabled();
    expect(s.queryByRole("progressbar")).toBeNull();
    expect(s.getByRole("status")).toHaveTextContent("");
  });

  it("a failure of one resolution does not block the other", async () => {
    const { client, pending } = deferredClient();
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    fireEvent.click(s.getByRole("button", { name: "15-minute (CSV)" }));
    await act(async () => pending[0].reject(new ApiError(404, "this run has no 15-minute results to download")));
    fireEvent.click(s.getByRole("button", { name: "Hourly (CSV)" }));
    await act(async () => pending[1].resolve({ blob: new Blob(["x"]), filename: "run-demo-run-hourly.csv" }));
    expect(clicks).toEqual(["run-demo-run-hourly.csv"]);
    expect(s.getByRole("status")).toHaveTextContent(/saved run-demo-run-hourly\.csv/i);
  });

  it("every object URL is revoked, even when the page is left while a download is in flight", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      const { client, pending } = deferredClient();
      const errors = vi.spyOn(console, "error");
      const view = await renderApp({ route: "/results/demo-run", role: "client", client });
      const s = await section();
      fireEvent.click(s.getByRole("button", { name: "Hourly (CSV)" }));
      view.unmount();
      await act(async () => pending[0].resolve({ blob: new Blob(["x"]), filename: "a.csv" }));
      await act(async () => void vi.advanceTimersByTime(5000));
      expect(revoked.sort()).toEqual(created.sort());
      expect(errors.mock.calls.filter((c) => /unmounted/i.test(String(c[0])))).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("keyboard focus stays in the section after 'Try again' (not dropped to the page body)", async () => {
    const user = userEvent.setup();
    let fail = true;
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const client: ApiClient = {
      ...base,
      downloadCsv: async (id, res) => {
        if (fail) throw new ApiError(404, "results not available");
        return base.downloadCsv(id, res);
      },
    };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    s.getByRole("button", { name: "Hourly (CSV)" }).focus();
    await user.keyboard("{Enter}");
    const alert = await s.findByRole("alert");
    fail = false;
    within(alert).getByRole("button", { name: /try again/i }).focus();
    await user.keyboard("{Enter}");
    await waitFor(() => expect(clicks).toEqual(["run-demo-run-hourly.csv"]));
    const region = screen.getByRole("region", { name: /download the numbers/i });
    expect(document.activeElement).not.toBe(document.body);
    expect(region.contains(document.activeElement)).toBe(true);
  });
});

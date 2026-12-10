// L2-2 (FR-WEB-4): "Download the numbers" on the results screen.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createMockClient } from "../../api/mockClient";
import { ApiError, type ApiClient, type CsvFile } from "../../api/types";
import { renderApp } from "../../test/utils";

// ECharts needs a real canvas; jsdom has none (as in ResultsPage.test.tsx).
vi.mock("../../charts/EChart", () => ({ EChart: (p: { ariaLabel: string }) => <div role="img" aria-label={p.ariaLabel} /> }));

let saved:{ href: string; download: string }[];
let revoked: string[];

beforeEach(() => {
  saved = [];
  revoked = [];
  let n = 0;
  vi.stubGlobal("URL", Object.assign(URL, {
    createObjectURL: vi.fn(() => `blob:test/${++n}`),
    revokeObjectURL: vi.fn((u: string) => void revoked.push(u)),
  }));
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (this: HTMLAnchorElement) {
    saved.push({ href: this.href, download: this.download });
  });
});
afterEach(() => vi.restoreAllMocks());

const section = async () => within(await screen.findByRole("region", { name: /download the numbers/i }));

describe("Download the numbers", () => {
  it("saves the hourly and 15-minute files under the server's names and frees the object URL", async () => {
    const user = userEvent.setup();
    await renderApp({ route: "/results/demo-run", role: "client" });
    const s = await section();
    await user.click(s.getByRole("button", { name: "Hourly (CSV)" }));
    await waitFor(() => expect(saved).toEqual([{ href: "blob:test/1", download: "run-demo-run-hourly.csv" }]));
    expect(revoked).toEqual([]); // not before the browser has had time to read it
    await waitFor(() => expect(revoked).toEqual(["blob:test/1"]), { timeout: 3000 });
    expect(s.getByRole("status")).toHaveTextContent(/saved run-demo-run-hourly\.csv/i);
    await user.click(s.getByRole("button", { name: "15-minute (CSV)" }));
    await waitFor(() => expect(saved.at(-1)).toEqual({ href: "blob:test/2", download: "run-demo-run-15min.csv" }));
    expect(document.querySelector("a[download]")).toBeNull(); // the temporary link is removed again
  });

  it("explains what is in the file", async () => {
    await renderApp({ route: "/results/demo-run", role: "client" });
    const s = await section();
    expect(s.getByText(/each file starts with lines beginning with # that describe the run \(seeds, building mix, data used, weather year, accuracy note\)\. spreadsheet programs show them as the first rows\./i)).toBeInTheDocument();
    expect(s.getByText(/mean, P10, P50 and P90 in kW for total, residential and commercial load/i)).toBeInTheDocument();
    expect(s.getByText(/hourly file also has them for each building type/i)).toBeInTheDocument();
  });

  it("shows progress and disables the button while the file is prepared", async () => {
    const user = userEvent.setup();
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    let finish: (f: CsvFile) => void = () => undefined;
    const started = vi.fn();
    const client: ApiClient = { ...base, downloadCsv: () => (started(), new Promise<CsvFile>((r) => (finish = r))) };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    await user.click(s.getByRole("button", { name: "Hourly (CSV)" }));
    // Busy = aria-disabled, not disabled: the button keeps keyboard focus (a disabled button would drop it).
    const busy = s.getByRole("button", { name: /preparing file/i });
    expect(busy).toHaveAttribute("aria-disabled", "true");
    expect(busy).toHaveFocus();
    await user.click(busy);
    expect(s.getByRole("status")).toHaveTextContent(/preparing the hourly file/i);
    expect(s.getByRole("progressbar")).toBeInTheDocument();
    expect(started).toHaveBeenCalledTimes(1); // the second click while busy did nothing
    finish({ blob: new Blob(["x"]), filename: "a.csv" });
    await waitFor(() => expect(s.getByRole("button", { name: "Hourly (CSV)" })).toBeEnabled());
  });

  it("shows the server's reason in plain words and lets the person try again", async () => {
    const user = userEvent.setup();
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const calls = vi.fn();
    let fail = true;
    const client: ApiClient = {
      ...base,
      downloadCsv: async (id, res) => {
        calls(res);
        if (fail) throw new ApiError(404, "this run has no 15-minute results to download");
        return base.downloadCsv(id, res);
      },
    };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    await user.click(s.getByRole("button", { name: "15-minute (CSV)" }));
    const alert = await s.findByRole("alert");
    expect(alert).toHaveTextContent("The 15-minute file could not be downloaded: This run has no 15-minute results to download.");
    fail = false;
    await user.click(within(alert).getByRole("button", { name: /try again/i }));
    await waitFor(() => expect(saved.at(-1)?.download).toBe("run-demo-run-15min.csv"));
    expect(calls.mock.calls).toEqual([["15min"], ["15min"]]);
    expect(s.queryByRole("alert")).toBeNull();
  });

  it("disables the 15-minute button with a reason when the results have no 15-minute data", async () => {
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const client: ApiClient = { ...base, getResults: async (id) => ({ ...(await base.getResults(id)), quarterHour: null }) };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    const btn = s.getByRole("button", { name: "15-minute (CSV)" });
    expect(btn).toBeDisabled();
    expect(btn).toHaveAccessibleDescription(/this run has no 15-minute results, so there is no 15-minute file/i);
    expect(s.getByRole("button", { name: "Hourly (CSV)" })).toBeEnabled();
  });

  it("saves under the name the client reports (the server's), not a name made up in the browser", async () => {
    const user = userEvent.setup();
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const client: ApiClient = { ...base, downloadCsv: async () => ({ blob: new Blob(["x"]), filename: "community-load-hourly.csv" }) };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    await user.click(s.getByRole("button", { name: "Hourly (CSV)" }));
    await waitFor(() => expect(saved.map((f) => f.download)).toEqual(["community-load-hourly.csv"]));
  });

  it("a 401 during the download signs the person out (the app's usual path back to the sign-in page)", async () => {
    const user = userEvent.setup();
    const base = createMockClient({ pointsPerYear: 96 * 20 });
    const listeners = new Set<() => void>();
    const client: ApiClient = {
      ...base,
      onSignedOut: (l) => (listeners.add(l), () => void listeners.delete(l)),
      downloadCsv: async () => {
        for (const l of [...listeners]) l(); // what HttpApiClient.send does on a 401
        throw new ApiError(401, "Your API key was not accepted. Check it and sign in again.");
      },
    };
    await renderApp({ route: "/results/demo-run", role: "client", client });
    const s = await section();
    await user.click(s.getByRole("button", { name: "Hourly (CSV)" }));
    expect(await screen.findByRole("heading", { name: /sign in/i })).toBeInTheDocument();
    expect(screen.queryByRole("region", { name: /download the numbers/i })).toBeNull();
    expect(saved).toEqual([]);
  });

  it("is operable from the keyboard", async () => {
    const user = userEvent.setup();
    await renderApp({ route: "/results/demo-run", role: "client" });
    const s = await section();
    const btn = s.getByRole("button", { name: "Hourly (CSV)" });
    btn.focus();
    await user.keyboard("{Enter}");
    await waitFor(() => expect(saved.map((f) => f.download)).toEqual(["run-demo-run-hourly.csv"]));
  });
});

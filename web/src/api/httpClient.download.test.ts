// L2-2 (FR-WEB-4): GET /runs/{id}/download through the authenticated client (the key travels in a header only).
import { describe, expect, it, vi } from "vitest";
import { HttpApiClient } from "./httpClient";
import { ApiError } from "./types";

const RUN_ID = "7c0f2a2e-1111-4222-8333-444455556666";
const KEY = "secret-key-123";

function client(handler: (url: string, init: RequestInit) => Response) {
  const calls: { url: string; init: RequestInit }[] = [];
  const fetch = vi.fn(async (input: RequestInfo | URL, init: RequestInit = {}) => {
    calls.push({ url: String(input), init });
    return handler(String(input), init);
  }) as unknown as typeof globalThis.fetch;
  const storage = new Map<string, string>([["microgrid.apiKey", KEY]]);
  const store = {
    getItem: (k: string) => storage.get(k) ?? null,
    setItem: (k: string, v: string) => void storage.set(k, v),
    removeItem: (k: string) => void storage.delete(k),
  } as unknown as Storage;
  return { c: new HttpApiClient({ fetch, storage: store }), calls };
}

const csv = (body: string, headers: Record<string, string> = {}) =>
  new Response(body, { status: 200, headers: { "content-type": "text/csv; charset=utf-8", ...headers } });

describe("HttpApiClient.downloadCsv", () => {
  it("asks for the resolution with the key in the Authorization header, never in the URL", async () => {
    const { c, calls } = client(() => csv("# run_id: x\r\n", { "content-disposition": `attachment; filename="run-${RUN_ID}-15min.csv"` }));
    const file = await c.downloadCsv(RUN_ID, "15min");
    expect(calls).toHaveLength(1);
    expect(calls[0].url).toBe(`/api/v1/runs/${RUN_ID}/download?resolution=15min`);
    expect(calls[0].url).not.toContain(KEY);
    expect(new Headers(calls[0].init.headers).get("Authorization")).toBe(`Bearer ${KEY}`);
    expect(file.filename).toBe(`run-${RUN_ID}-15min.csv`);
    expect(await file.blob.text()).toBe("# run_id: x\r\n");
  });

  it("uses the server's file name when it differs from the fallback", async () => {
    const { c } = client(() => csv("x", { "content-disposition": 'attachment; filename="community-load-hourly.csv"' }));
    expect((await c.downloadCsv(RUN_ID, "hourly")).filename).toBe("community-load-hourly.csv");
  });

  it.each(["text/html; charset=utf-8", "application/json", "text/plain"])("refuses a 200 that is %s, not a data file", async (type) => {
    const { c } = client(() => new Response("<html>sign in</html>", { status: 200, headers: { "content-type": type } }));
    await expect(c.downloadCsv(RUN_ID, "hourly")).rejects.toMatchObject({
      message: "The server did not return a data file. Please try again; if it keeps happening, tell whoever runs this service.",
    });
  });

  it("falls back to run-<id>-<resolution>.csv when the server does not name the file", async () => {
    const { c } = client(() => csv("x"));
    expect((await c.downloadCsv(RUN_ID, "hourly")).filename).toBe(`run-${RUN_ID}-hourly.csv`);
  });

  it("passes on the server's reason for a 404", async () => {
    const { c } = client(() => new Response(JSON.stringify({ detail: "this run has no 15-minute results to download" }), { status: 404 }));
    const err = await c.downloadCsv(RUN_ID, "15min").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(404);
    expect((err as ApiError).message).toBe("this run has no 15-minute results to download");
  });

  it("signs out on 401 like every other call", async () => {
    const { c } = client(() => new Response(JSON.stringify({ detail: "authentication required" }), { status: 401 }));
    const signedOut = vi.fn();
    c.onSignedOut(signedOut);
    await expect(c.downloadCsv(RUN_ID, "hourly")).rejects.toMatchObject({ status: 401 });
    expect(signedOut).toHaveBeenCalledTimes(1);
  });

  it("says so when the body cannot be read", async () => {
    const { c } = client(() => {
      const r = csv("x");
      vi.spyOn(r, "blob").mockRejectedValue(new TypeError("network error"));
      return r;
    });
    await expect(c.downloadCsv(RUN_ID, "hourly")).rejects.toMatchObject({ status: 0, message: expect.stringMatching(/download was interrupted/i) });
  });
});

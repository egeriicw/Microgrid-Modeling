// QA L2-2 (FR-WEB-4): hostile inputs for the CSV download through the authenticated client.
// Independent of the builder's tests: file-name safety, non-JSON errors, network errors, a proxy's HTML page.
import { describe, expect, it, vi } from "vitest";
import { csvFallbackName, filenameFromDisposition } from "../api/csvFormat";
import { HttpApiClient } from "../api/httpClient";
import { ApiError } from "../api/types";

const RUN_ID = "7c0f2a2e-1111-4222-8333-444455556666";
const KEY = "qa-secret-key-zz9";
const FALLBACK = csvFallbackName(RUN_ID, "hourly");

function client(handler: (url: string, init: RequestInit) => Response | Promise<Response>) {
  const calls: { url: string; init: RequestInit }[] = [];
  const fetch = vi.fn(async (input: RequestInfo | URL, init: RequestInit = {}) => {
    calls.push({ url: String(input), init });
    return handler(String(input), init);
  }) as unknown as typeof globalThis.fetch;
  const map = new Map<string, string>([["microgrid.apiKey", KEY]]);
  const storage = {
    getItem: (k: string) => map.get(k) ?? null,
    setItem: (k: string, v: string) => void map.set(k, v),
    removeItem: (k: string) => void map.delete(k),
  } as unknown as Storage;
  return { c: new HttpApiClient({ fetch, storage }), calls };
}

const csvResponse = (headers: Record<string, string> = {}, body = "# run_id: x\r\ntimestamp\r\n") =>
  new Response(body, { status: 200, headers: { "content-type": "text/csv; charset=utf-8", ...headers } });

describe("QA L2-2: file name from Content-Disposition is only ever a plain file name", () => {
  const hostile: [string, string][] = [
    ["unix path", 'attachment; filename="../../etc/passwd"'],
    ["windows path", 'attachment; filename="..\\..\\boot.ini"'],
    ["dot-dot alone", 'attachment; filename=".."'],
    ["hidden file", 'attachment; filename=".bashrc"'],
    ["encoded slash in filename*", "attachment; filename*=UTF-8''..%2F..%2Fevil.csv"],
    ["encoded backslash in filename*", "attachment; filename*=UTF-8''a%5Cb.csv"],
    ["newline in filename*", "attachment; filename*=UTF-8''a%0Ab.csv"],
    ["NUL in filename*", "attachment; filename*=UTF-8''a%00b.csv"],
    ["tab in quoted name", 'attachment; filename="a\tb.csv"'],
    ["DEL character", 'attachment; filename="a\u007fb.csv"'],
    ["empty quoted name", 'attachment; filename=""'],
    ["broken percent escape falls through to nothing", "attachment; filename*=UTF-8''%E0%A4%A"],
  ];
  it.each(hostile)("%s -> fallback name", (_label, header) => {
    expect(filenameFromDisposition(header, FALLBACK)).toBe(FALLBACK);
  });

  it("no header at all -> fallback", () => {
    expect(filenameFromDisposition(null, FALLBACK)).toBe(FALLBACK);
    expect(filenameFromDisposition("", FALLBACK)).toBe(FALLBACK);
    expect(filenameFromDisposition("attachment", FALLBACK)).toBe(FALLBACK);
  });

  it("prefers filename* (UTF-8) over filename and decodes it", () => {
    expect(filenameFromDisposition(`attachment; filename="plain.csv"; filename*=UTF-8''caf%C3%A9.csv`, FALLBACK)).toBe("café.csv");
  });

  it("the server's exact form gives the server's name", () => {
    expect(filenameFromDisposition(`attachment; filename="run-${RUN_ID}-hourly.csv"`, FALLBACK)).toBe(`run-${RUN_ID}-hourly.csv`);
  });

  it("never returns a name containing a path separator or control character, whatever the header", () => {
    const pieces = ["/", "\\", "..", "\n", "\r", "\u0000", "%2F", "%5C", "%0A", '"', ";", " ", "a", ".csv", "filename=", "filename*=UTF-8''"];
    let seed = 7;
    const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
    for (let i = 0; i < 2000; i++) {
      let h = "attachment; ";
      for (let j = 0; j < 8; j++) h += pieces[Math.floor(rnd() * pieces.length)];
      const name = filenameFromDisposition(h, FALLBACK);
      expect(name, h).not.toMatch(/[/\\\p{Cc}]/u);
      expect(name.startsWith("."), h).toBe(false);
      expect(name.length, h).toBeGreaterThan(0);
    }
  });
});

describe("QA L2-2: download failures through the real client", () => {
  it("a 404 whose body is not JSON gives a plain message, not a parser error", async () => {
    const { c } = client(() => new Response("<html>Not Found</html>", { status: 404, headers: { "content-type": "text/html" } }));
    const err = (await c.downloadCsv(RUN_ID, "hourly").catch((e: unknown) => e)) as ApiError;
    expect(err).toBeInstanceOf(ApiError);
    expect(err.status).toBe(404);
    expect(err.message).toBe("Not found.");
  });

  it("a network error says the API cannot be reached and never repeats the key", async () => {
    const { c } = client(() => {
      throw new TypeError(`fetch failed for Bearer ${KEY}`);
    });
    const err = (await c.downloadCsv(RUN_ID, "15min").catch((e: unknown) => e)) as ApiError;
    expect(err).toBeInstanceOf(ApiError);
    expect(err.status).toBe(0);
    expect(err.message).toMatch(/cannot reach the api/i);
    expect(err.message).not.toContain(KEY);
  });

  it("the key is never in the URL for either resolution, and only the Authorization header carries it", async () => {
    const { c, calls } = client(() => csvResponse());
    await c.downloadCsv(RUN_ID, "hourly");
    await c.downloadCsv(RUN_ID, "15min");
    for (const call of calls) {
      expect(call.url).not.toContain(KEY);
      expect(decodeURIComponent(call.url)).not.toContain(KEY);
      const h = new Headers(call.init.headers);
      for (const [name, value] of h) if (name !== "authorization") expect(value).not.toContain(KEY);
    }
  });

  it("a run id with URL-significant characters stays inside the run path", async () => {
    const { c, calls } = client(() => csvResponse());
    await c.downloadCsv("../../me?x=1#", "hourly");
    expect(calls[0].url.startsWith("/api/v1/runs/")).toBe(true);
    expect(calls[0].url).not.toContain("/../");
    expect(calls[0].url).toMatch(/\/download\?resolution=hourly$/);
  });

  it("a 503 with a JSON detail passes the server's words on", async () => {
    const { c } = client(() => new Response(JSON.stringify({ detail: "results store is busy" }), { status: 503 }));
    await expect(c.downloadCsv(RUN_ID, "hourly")).rejects.toMatchObject({ status: 503, message: "results store is busy" });
  });

  // Defect probe: a 200 that is not CSV (e.g. a proxy's HTML sign-in or error page) should not be saved as a .csv.
  it("refuses a 200 whose content type is not CSV (a proxy's HTML page is not the numbers)", async () => {
    const { c } = client(() => new Response("<!doctype html><title>Gateway</title>", { status: 200, headers: { "content-type": "text/html" } }));
    await expect(c.downloadCsv(RUN_ID, "hourly")).rejects.toBeInstanceOf(ApiError);
  });

  it("handles a full-year 15-minute file (35,040 rows) without changing a byte", async () => {
    const row = "2018-01-01T00:00:00," + Array.from({ length: 13 }, () => "123456.78901234568").join(",") + "\r\n";
    const body = "# run_id: x\r\ntimestamp\r\n" + row.repeat(35_040);
    const { c } = client(() => csvResponse({}, body));
    const file = await c.downloadCsv(RUN_ID, "15min");
    expect(file.blob.size).toBe(new TextEncoder().encode(body).length);
    expect(await file.blob.text()).toBe(body);
  });
});

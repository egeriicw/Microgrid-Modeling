// @vitest-environment node
// The mock's GET /runs bounds are the API contract's (api/openapi.json), not a guess.
import { describe, expect, it } from "vitest";
import { RUNS_LIMIT_MAX, RUNS_LIMIT_MIN, RUNS_OFFSET_MAX } from "./mockClient";

type Param = { name: string; schema: { minimum?: number; maximum?: number } };
const nodeImport = (name: string) => import(/* @vite-ignore */ `node:${name}`);

describe("GET /runs bounds", () => {
  it("match api/openapi.json", async () => {
    const { readFileSync } = (await nodeImport("fs")) as { readFileSync(p: string, e: "utf8"): string };
    const { fileURLToPath } = (await nodeImport("url")) as { fileURLToPath(u: string): string };
    const spec = JSON.parse(readFileSync(fileURLToPath(new URL("../../../api/openapi.json", import.meta.url).href), "utf8"));
    const params = spec.paths["/api/v1/runs"].get.parameters as Param[];
    const p = (n: string) => params.find((x) => x.name === n)!.schema;
    expect([RUNS_LIMIT_MIN, RUNS_LIMIT_MAX]).toEqual([p("limit").minimum, p("limit").maximum]);
    expect(RUNS_OFFSET_MAX).toBe(p("offset").maximum);
  });
});

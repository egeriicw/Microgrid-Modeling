// Browser test against the REAL containers (story L2-3): the web image behind nginx, the API, the worker and the
// database, started by Docker Compose on synthetic fixture data. No dev server, no mock client.
// Normally run by ./deploy/tests/test_browser_e2e.sh (CI and `make e2e`), which checks the stack is up and passes:
//   E2E_REAL_STACK=1        the spec skips without it (so `npm run e2e`, the mock suite, never picks it up)
//   E2E_CLIENT_KEY=<key>    a `client` key from API_KEYS (the script reads it from the env file; never hard-coded here)
//   E2E_BASE_URL            default http://127.0.0.1:3000 (the web container, WEB_PORT)
//   E2E_TRACE=1             record a Playwright trace (off by default: traces hold screenshots and are large)
//   PW_CHROMIUM_EXECUTABLE  optional path to an already-installed Chromium
// Report: web/playwright-report/real-stack/ (git-ignored); CI uploads it when the test fails.
import { defineConfig } from "@playwright/test";

// Node globals without @types/node (the web tsconfig has no node types).
const env = (globalThis as unknown as { process: { env: Record<string, string | undefined> } }).process.env;
const exe = env.PW_CHROMIUM_EXECUTABLE;

export default defineConfig({
  testDir: ".",
  testMatch: /real-stack\.spec\.ts$/,
  timeout: 300_000,
  expect: { timeout: 15_000 },
  workers: 1,
  retries: 0,
  forbidOnly: true,
  outputDir: "../test-results/real-stack",
  reporter: [["list"], ["html", { outputFolder: "../playwright-report/real-stack", open: "never" }]],
  use: {
    baseURL: env.E2E_BASE_URL ?? "http://127.0.0.1:3000",
    actionTimeout: 30_000,
    navigationTimeout: 30_000,
    trace: env.E2E_TRACE === "1" ? "on" : "off",
    screenshot: "only-on-failure",
    ...(exe ? { launchOptions: { executablePath: exe } } : {}),
  },
});

// QA L1-6: keyboard, layout, console and timing checks of My runs and Results on the BUILT app in mock mode.
//   cd web && VITE_API_MODE=mock npx vite build --outDir /tmp/l1-6-dist
//   QA_DIST=/tmp/l1-6-dist [PW_CHROMIUM_EXECUTABLE=/opt/pw-browsers/chromium-1243/chrome-linux64/chrome] npx playwright test -c e2e/l1-6-qa.config.ts
// Screenshots go to web/test-results/qa-l1-6/.
import { defineConfig } from "@playwright/test";

const env = (globalThis as unknown as { process: { env: Record<string, string | undefined> } }).process.env;
const exe = env.PW_CHROMIUM_EXECUTABLE;
export default defineConfig({
  testDir: ".",
  testMatch: /l1-6-qa\.spec\.ts$/,
  timeout: 180_000,
  workers: 1,
  webServer: { command: `npx vite preview --port 4179 --strictPort${env.QA_DIST ? ` --outDir ${env.QA_DIST}` : ""}`, url: "http://localhost:4179", reuseExistingServer: true },
  use: { baseURL: "http://localhost:4179", deviceScaleFactor: 1, ...(exe ? { launchOptions: { executablePath: exe } } : {}) },
});

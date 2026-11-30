import { defineConfig } from '@playwright/test';
export default defineConfig({
  testDir: './tests/browser', workers: 1, timeout: 60000,
  use: {
    baseURL: process.env.WORKSHOP_URL || 'http://localhost:18088',
    viewport: { width: 1440, height: 960 },
    ...(process.env.BROWSER_CHANNEL ? { channel: process.env.BROWSER_CHANNEL } : {}),
  },
});

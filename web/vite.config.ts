import vue from "@vitejs/plugin-vue";
import { defineConfig } from "vitest/config";
import { dashboardGateway } from "./server/gateway.mjs";

export default defineConfig({
  plugins: [
    vue(),
    {
      name: "quarry-dashboard-proxy",
      apply: (_, env) => env.command === "serve" && env.mode !== "test",
      configureServer(server) {
        const gateway = dashboardGateway();
        server.middlewares.use((req, res, next) => gateway(req, res, next));
      },
    },
  ],
  server: {
    host: "127.0.0.1",
    strictPort: true,
  },
  test: { environment: "jsdom", include: ["tests/*.test.ts"] },
});

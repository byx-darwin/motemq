import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// The live app always uses the real admin API, including in development.
const apiTarget = process.env.MOTEMQ_ADMIN_API_TARGET ?? "http://127.0.0.1:18083";

export default defineConfig({
  plugins: [react()],
  publicDir: false,
  resolve: { alias: [{ find: /^buffer$/, replacement: "buffer/" }], dedupe: ["react", "react-dom", "@astryxdesign/core", "@astryxdesign/theme-neutral"] },
  server: {
    host: "127.0.0.1",
    port: 5178,
    strictPort: true,
    proxy: { "/api": apiTarget },
  },
  preview: {
    host: "127.0.0.1",
    port: 4178,
    strictPort: true,
    proxy: { "/api": apiTarget },
  },
  build: {
    outDir: "dist",
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks: {
          react: ["react", "react-dom/client", "react-router-dom", "@tanstack/react-query"],
          astryx: ["@astryxdesign/core/theme", "@astryxdesign/core/i18n", "@astryxdesign/core/Button", "@astryxdesign/theme-neutral/built"],
        },
      },
    },
  },
});

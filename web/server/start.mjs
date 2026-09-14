import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { createServer } from "node:http";
import { extname, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { dashboardGateway } from "./gateway.mjs";

const root = fileURLToPath(new URL("../dist", import.meta.url));
const mime = {
  ".html": "text/html; charset=UTF-8",
  ".js": "text/javascript; charset=UTF-8",
  ".css": "text/css; charset=UTF-8",
  ".woff2": "font/woff2",
  ".woff": "font/woff",
  ".ttf": "font/ttf",
  ".svg": "image/svg+xml",
};
const gateway = dashboardGateway();
const server = createServer(
  { requestTimeout: 20000, headersTimeout: 10000 },
  (req, res) => {
    if (
      req.method === "GET" &&
      req.url === "/healthz" &&
      req.headers.host === "127.0.0.1"
    ) {
      res.end("ok");
      return;
    }
    gateway(req, res, async () => {
      try {
        const path = decodeURIComponent(
          new URL(req.url, "http://localhost").pathname,
        );
        const asset = path.startsWith("/assets/");
        const file = resolve(root, asset ? "." + path : "index.html");
        if (
          !file.startsWith(root + sep) ||
          !["GET", "HEAD"].includes(req.method)
        ) {
          res.writeHead(404).end();
          return;
        }
        const info = await stat(file);
        if (!info.isFile()) {
          res.writeHead(404).end();
          return;
        }
        res.writeHead(200, {
          "Content-Type": mime[extname(file)] || "application/octet-stream",
          "Content-Length": info.size,
          "X-Content-Type-Options": "nosniff",
          "Cache-Control": asset
            ? "public, max-age=31536000, immutable"
            : "no-store",
          "Content-Security-Policy":
            "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'self'",
        });
        if (req.method === "HEAD") res.end();
        else
          createReadStream(file)
            .on("error", () => res.destroy())
            .pipe(res);
      } catch {
        if (!res.headersSent) res.writeHead(404);
        res.end();
      }
    });
  },
);
server.listen(
  Number(process.env.PORT || 8081),
  process.env.HOST || "127.0.0.1",
);

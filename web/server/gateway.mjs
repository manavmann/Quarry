import { timingSafeEqual } from "node:crypto";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";

const hostPattern = /^(?:127\.0\.0\.1|localhost)(?::[0-9]{1,5})?$/;
const reads =
  /^\/api\/(?:overview|runs(?:\/[^/]+(?:\/(?:jobs|events))?)?|jobs\/[^/]+(?:\/(?:attempts|logs|artifacts(?:\/.*)?))?|runners(?:\/[^/]+\/jobs)?)$/;
const retries = /^\/api\/jobs\/[^/]+\/retry$/;

function reject(res, status, error) {
  res.writeHead(status, {
    "Content-Type": "application/json",
    "Cache-Control": "no-store",
  });
  res.end(JSON.stringify({ error }));
}

export function dashboardGateway(settings = process.env) {
  const token = settings.QUARRY_API_TOKEN;
  const password = settings.QUARRY_DASHBOARD_PASSWORD;
  if (!token || !password || password.length < 16 || password === token) {
    throw new Error(
      "Set QUARRY_API_TOKEN and a separate QUARRY_DASHBOARD_PASSWORD of at least 16 characters.",
    );
  }
  const target = new URL(settings.QUARRY_API_ORIGIN || "http://127.0.0.1:8080");
  if (
    !["http:", "https:"].includes(target.protocol) ||
    target.pathname !== "/" ||
    target.search ||
    target.hash ||
    target.username ||
    target.password
  ) {
    throw new Error("QUARRY_API_ORIGIN must be an HTTP or HTTPS origin.");
  }
  const expected = Buffer.from(
    "Basic " + Buffer.from("quarry:" + password).toString("base64"),
  );
  return function gateway(req, res, next) {
    const host = req.headers.host || "";
    if (!hostPattern.test(host))
      return reject(res, 403, "Use the loopback dashboard address.");
    if (req.method === "GET" && req.url === "/healthz") {
      res.writeHead(200, { "Content-Type": "text/plain" });
      return res.end("ok");
    }
    const origin = req.headers.origin;
    if (
      (origin && origin !== `http://${host}`) ||
      (req.headers["sec-fetch-site"] &&
        !["none", "same-origin"].includes(req.headers["sec-fetch-site"]))
    ) {
      return reject(res, 403, "Dashboard requests must be same-origin.");
    }
    const actual = Buffer.from(req.headers.authorization || "");
    if (
      actual.length !== expected.length ||
      !timingSafeEqual(actual, expected)
    ) {
      res.setHeader(
        "WWW-Authenticate",
        'Basic realm="Quarry dashboard", charset="UTF-8"',
      );
      return reject(res, 401, "Sign in to Quarry.");
    }
    const raw = req.url || "/";
    const url = new URL(raw, "http://" + host);
    if (!url.pathname.startsWith("/api/")) return next();
    if (url.host !== host || raw.startsWith("//"))
      return reject(res, 400, "Invalid request URL.");
    const read = req.method === "GET" && reads.test(url.pathname);
    const retry = req.method === "POST" && retries.test(url.pathname);
    if (!read && !retry) return reject(res, 404, "Dashboard route not found.");
    if (
      retry &&
      (origin !== `http://${host}` ||
        req.headers["x-quarry-request"] !== "dashboard")
    ) {
      return reject(res, 403, "Retry requests must come from the dashboard.");
    }
    const headers = { Authorization: "Bearer " + token };
    for (const key of ["idempotency-key", "content-length", "content-type"]) {
      if (req.headers[key]) headers[key] = req.headers[key];
    }
    const endpoint = new URL(url.pathname + url.search, target);
    const request = target.protocol === "https:" ? httpsRequest : httpRequest;
    const upstream = request(
      endpoint,
      { method: req.method, headers, timeout: 15000 },
      (reply) => {
        const forwarded = {
          "Cache-Control": "no-store",
          "X-Content-Type-Options": "nosniff",
        };
        for (const key of [
          "content-type",
          "content-length",
          "content-disposition",
          "etag",
          "x-quarry-clock",
          "x-request-id",
        ]) {
          if (reply.headers[key]) forwarded[key] = reply.headers[key];
        }
        if (
          /^\/api\/jobs\/[^/]+\/artifacts\//.test(url.pathname) &&
          reply.statusCode === 200
        ) {
          forwarded["content-type"] = "application/octet-stream";
          forwarded["content-disposition"] = "attachment";
        }
        res.writeHead(reply.statusCode || 502, forwarded);
        reply.on("error", () => res.destroy());
        reply.pipe(res);
      },
    );
    upstream.once("timeout", () => upstream.destroy());
    upstream.once("error", () => {
      if (!res.headersSent) reject(res, 502, "Control plane is unavailable.");
      else res.destroy();
    });
    res.once("close", () => upstream.destroy());
    req.pipe(upstream);
  };
}

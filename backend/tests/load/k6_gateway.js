import http from "k6/http";
import { check, sleep } from "k6";

export const options = {
  stages: [
    { duration: "10s", target: 20 },
    { duration: "20s", target: 50 },
    { duration: "10s", target: 0 },
  ],
  thresholds: {
    http_req_duration: ["p(99)<250"],
    http_req_failed: ["rate<0.05"],
  },
};

const GATEWAY_URL = __ENV.GATEWAY_URL || "http://localhost:8000";
const API_KEY = __ENV.TAURUS_API_KEY || "";

export default function () {
  const headers = {
    "Content-Type": "application/json",
    "X-Mock-Tokens": "8",
  };
  if (API_KEY) {
    headers["Authorization"] = `Bearer ${API_KEY}`;
  }

  const payload = JSON.stringify({
    model: "gpt-4o-mini",
    max_tokens: 32,
    stream: false,
    messages: [{ role: "user", content: "k6 load test prompt" }],
  });

  const res = http.post(`${GATEWAY_URL}/v1/chat/completions`, payload, { headers });
  check(res, {
    "status is 200 or 429 or 402": (r) =>
      r.status === 200 || r.status === 429 || r.status === 402,
    "has request id header": (r) => Boolean(r.headers["X-Taurus-Request-Id"]),
  });
  sleep(0.05);
}

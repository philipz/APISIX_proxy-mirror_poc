import http from "k6/http";
import { check } from "k6";

export const options = {
  vus: 20,
  duration: "30s",
  thresholds: {
    http_req_failed: ["rate==0"],
    http_req_duration: ["p(99)<200"],
  },
};

export default function () {
  const id = Math.floor(Math.random() * 1000) + 1;
  const res = http.get(`http://127.0.0.1:9080/legacy/api/orders/${id}`);
  check(res, {
    "status is 200": (r) => r.status === 200,
    "has X-Request-Id": (r) => Boolean(r.headers["X-Request-Id"]),
  });
}

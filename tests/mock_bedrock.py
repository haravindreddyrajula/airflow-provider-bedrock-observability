"""Mock Bedrock Runtime endpoint with a ground-truth ledger and seeded fault injection.

Every HTTP request that reaches the server is appended to LEDGER, so telemetry
produced by a client library can be compared with what was really sent.
Call identity is carried in the prompt text as "call=<id>;" and is echoed in the ledger.
"""
from __future__ import annotations
import json, random, re, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CALL_RE = re.compile(r"call=([\w.:-]+);")


class MockBedrock:
    def __init__(self, p_throttle=0.0, seed=0, latency_s=0.0, cache=(0, 0)):
        self.p, self.latency_s, self.cache = p_throttle, latency_s, cache
        self.seed = seed
        self.ledger, self.lock, self.seen = [], threading.Lock(), {}
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def log_message(self, *a):
                pass

            def do_POST(self):
                outer.handle(self)

        class S(ThreadingHTTPServer):
            daemon_threads = True
            request_queue_size = 512

        self.httpd = S(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def handle(self, h):
        t0 = time.time()
        raw = h.rfile.read(int(h.headers.get("content-length", 0))).decode()
        _, _, model, op = h.path.split("/", 3)
        model = urllib.parse.unquote(model)
        m = CALL_RE.search(raw)
        call = m.group(1) if m else "none"
        with self.lock:
            k = self.seen[call] = self.seen.get(call, 0) + 1
        # Per-(seed, call, attempt) stream: fault plan is independent of thread timing
        # and identical for every client variant under test.
        rng = random.Random(f"{self.seed}|{call}|{k}")
        throttled = rng.random() < self.p
        tok = random.Random(f"{self.seed}|{call}|tokens")
        tin, tout = tok.randint(200, 4000), tok.randint(50, 800)
        if self.latency_s:
            time.sleep(self.latency_s)
        cr, cw = self.cache
        if throttled:
            status, body = 429, {"message": "Too many requests, please wait before trying again."}
        else:
            status, body = 200, self.shape(model, op, tin, tout, cr, cw)
        data = json.dumps(body).encode()
        with self.lock:
            self.ledger.append(dict(call=call, model=model, op=op, attempt=k, status=status, t=t0,
                                    input=0 if throttled else tin, output=0 if throttled else tout,
                                    cache_read=0 if throttled else cr, cache_write=0 if throttled else cw))
        h.send_response(status)
        h.send_header("content-type", "application/json")
        h.send_header("content-length", str(len(data)))
        h.send_header("x-amzn-requestid", f"{call}-{k}")
        if throttled:
            h.send_header("x-amzn-errortype", "ThrottlingException")
        h.end_headers()
        h.wfile.write(data)

    @staticmethod
    def shape(model, op, tin, tout, cr, cw):
        if op == "converse":
            return {"output": {"message": {"role": "assistant", "content": [{"text": "ok"}]}},
                    "stopReason": "end_turn", "metrics": {"latencyMs": 1},
                    "usage": {"inputTokens": tin, "outputTokens": tout, "totalTokens": tin + tout,
                              "cacheReadInputTokens": cr, "cacheWriteInputTokens": cw}}
        if "anthropic" in model:
            return {"type": "message", "role": "assistant", "content": [{"type": "text", "text": "ok"}],
                    "usage": {"input_tokens": tin, "output_tokens": tout,
                              "cache_read_input_tokens": cr, "cache_creation_input_tokens": cw}}
        if "titan" in model:
            return {"inputTextTokenCount": tin, "results": [{"tokenCount": tout, "outputText": "ok"}]}
        if "nova" in model:
            return {"output": {"message": {"role": "assistant", "content": [{"text": "ok"}]}},
                    "usage": {"inputTokens": tin, "outputTokens": tout,
                              "cacheReadInputTokenCount": cr, "cacheWriteInputTokenCount": cw}}
        if "llama" in model:
            return {"generation": "ok", "prompt_token_count": tin, "generation_token_count": tout}
        if "mistral" in model:
            return {"choices": [{"message": {"content": "ok"}}],
                    "usage": {"prompt_tokens": tin, "completion_tokens": tout}}
        return {}

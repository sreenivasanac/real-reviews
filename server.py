"""Web app. Stdlib only: uv run python server.py  (PORT, default 8040)

Flow: search or paste -> POST /api/place (find the business on each review site, server pays)
      -> visitor confirms sources, sees the cost, enters keys -> POST /api/analyze (read reviews, judge, summarise)
      -> result, saved and shareable.
Visitor keys live only in the worker thread's memory: never logged, never written.
"""
import json
import os
import re
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pipeline as p
import sources as s

# --- config -------------------------------------------------------------------
# ponytail: stdlib server with in-memory jobs, one process. Move to a real queue if traffic ever needs >1 worker.
PORT = int(os.environ.get("PORT", "8040"))
ROOT = os.path.dirname(os.path.abspath(__file__))
CACHE_DIR, RESULT_DIR = os.path.join(ROOT, "data", "cache"), os.path.join(ROOT, "data", "results")
CACHE_SECONDS = 7 * 24 * 3600       # re-use fetched reviews and reviewer profiles for a week
JOB_TTL_SECONDS = 3 * 3600
MAX_ACTIVE_JOBS = 4
MAX_BODY = 20_000
PER_SITE_CHOICES = (100, 200, 500, 1500)   # reviews read per site; visitor picks
PER_SITE_DEFAULT, TOTAL_CAP = 500, 1500
PROBE_REVIEWS = 100                 # Google reviews read up front, to size the Pangram estimate
PANGRAM_BUDGET_MARGIN = 1.25        # Pangram may spend up to this x the estimate shown, then stops
RECENT_SHOWN = 12
RESULT_VERSION = 2                  # bump when the saved result shape changes; older files are ignored
SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": "default-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
                               "font-src https://fonts.gstatic.com; script-src 'self' 'unsafe-inline'; img-src 'self' data: https:",
}

jobs, lock, recent = {}, threading.Lock(), []


def safe_name(text):
    return re.sub(r"[^A-Za-z0-9_-]", "_", text)[:200]


def read_json(path):
    try:
        return json.load(open(path))
    except (OSError, json.JSONDecodeError):
        return None


def cached(name, fresh_for=CACHE_SECONDS):
    hit = read_json(os.path.join(CACHE_DIR, safe_name(name) + ".json"))
    return hit if hit and time.time() - hit.get("t", 0) < fresh_for else None


def store(name, payload):
    json.dump({"t": time.time(), **payload}, open(os.path.join(CACHE_DIR, safe_name(name) + ".json"), "w"), ensure_ascii=False)


def text(value, limit=300):
    return str(value)[:limit] if isinstance(value, (str, int, float)) and value != "" else None


def meta_of(result):
    """The card shown under 'Recently audited'."""
    n, pl = result["numbers"], result["place"]
    return {"key": result["key"], "name": pl.get("name"), "address": pl.get("address"), "category": pl.get("category"),
            "google_rating": (n["sources"].get("google") or {}).get("rating"), "fair_rating": result["summary"].get("fair_rating"),
            "reviews": n["reviews"], "sources": list(n["sources"]), "generated": result["generated"]}


def load_recent():
    found = []
    for f in os.listdir(RESULT_DIR):
        res = read_json(os.path.join(RESULT_DIR, f))
        if res and res.get("version") == RESULT_VERSION:
            found.append(meta_of(res))
    recent[:] = sorted(found, key=lambda m: m["generated"], reverse=True)


def public(job):
    """What the browser may see of a job."""
    return {k: job.get(k) for k in ("id", "stage", "label", "done", "total", "error", "place", "sources", "pricing",
                                    "sample", "per_site", "key", "saved", "result", "unsearched", "searching")}


def run(job, work, back_to=None):
    """Run one stage in a thread; any failure becomes a message on the job."""
    def wrapped():
        try:
            work()
        except s.UserError as e:
            job.update(stage=back_to or "error", error=str(e))
        except Exception as e:  # noqa: BLE001 - surface provider failures to the visitor
            job.update(stage=back_to or "error", error=f"Something failed upstream: {str(e)[:200]}")
    threading.Thread(target=wrapped, daemon=True).start()


def start_place(body):
    """Find the business on every review site and size the job. Costs the server a few search calls."""
    pick, pasted = body.get("pick"), s.resolve_pasted(body.get("q"))
    if isinstance(pick, dict) and s.PLACE_ID.match(str(pick.get("id") or "")):
        ident = {"place_id": pick["id"]}
        # an autocomplete pick carries only name and address; the site matching needs phone and website
        pick = {**pick, **{k: v for k, v in (s.place_details(pick["id"], text(body.get("st"))) or {}).items() if v is not None}}
        place = {k: text(pick.get(k)) for k in ("name", "address", "category", "phone", "website", "link", "city")}
        place.update({k: pick.get(k) for k in ("lat", "lon") if isinstance(pick.get(k), (int, float))})
    elif pasted:
        ident, place = pasted, {}
    else:
        raise s.UserError("Pick a business from the suggestions, or paste a Google Maps link.")
    key = safe_name(ident.get("place_id") or ident["data_id"])
    with lock:
        now = time.time()
        for jid in [j for j, v in jobs.items() if now - v["t"] > JOB_TTL_SECONDS]:
            del jobs[jid]
        if sum(j["stage"] in ("matching", "working") for j in jobs.values()) >= MAX_ACTIVE_JOBS:
            raise s.UserError("The server is busy with other audits. Try again in a few minutes.")
        job = {"id": uuid.uuid4().hex, "key": key, "stage": "matching", "label": "Finding this business on each review site",
               "done": 0, "total": 0, "t": now, "pricing": p.PRICING, "per_site": {"choices": PER_SITE_CHOICES, "default": PER_SITE_DEFAULT, "total_cap": TOTAL_CAP}}
        jobs[job["id"]] = job
    saved = read_json(os.path.join(RESULT_DIR, key + ".json"))
    job["saved"] = saved.get("generated") if saved and saved.get("version") == RESULT_VERSION else None

    google = {"source": "google", "id": ident.get("place_id") or ident["data_id"], "name": place.get("name"), "address": place.get("address"),
              "rating": pick.get("rating") if isinstance(pick, dict) and isinstance(pick.get("rating"), (int, float)) else None,
              "reviews": pick.get("reviews") if isinstance(pick, dict) and isinstance(pick.get("reviews"), int) else None,
              "link": place.get("link"), "selected": True, "why": "The listing you picked"}
    job.update(_ident=ident, _sized=threading.Event(), place=place, sources=[google], searching=[], unsearched=[], sample=None)

    def search_sites():
        """Each review site is searched in its own thread and appears on the page the moment it answers."""
        searchers = s.site_searchers(dict(place))
        job["searching"] = list(searchers)

        def one(name):
            try:
                found = searchers[name]()
            except (RuntimeError, s.UserError, KeyError, TypeError):
                found = None
            with lock:
                if found is None:
                    job["unsearched"] = job["unsearched"] + [name]
                else:
                    job["sources"] = job["sources"] + found
                job["searching"] = [x for x in job["searching"] if x != name]
        for name in searchers:
            threading.Thread(target=one, args=(name,), daemon=True).start()

    def work():
        try:
            probe = cached(f"google_{key}") or {}
            if len(probe.get("reviews") or []) < PROBE_REVIEWS and not probe.get("complete"):
                probe = s.fetch_google(ident, PROBE_REVIEWS)
                store(f"google_{key}", probe)
            info = probe["info"]
            for k in ("name", "address", "category"):
                place[k] = place.get(k) or info.get(k)
            google.update(name=place["name"], address=place["address"], rating=info.get("rating"), reviews=info.get("reviews"))
            sample = probe["reviews"][:PROBE_REVIEWS]
            job["sample"] = {"pangram_usd_per_review": round(p.pangram_units(sample) * p.PRICING["pangram_usd_per_100_words"] / max(len(sample), 1), 5),
                             "long_share": round(sum(p.words(r) >= p.PANGRAM_MIN_WORDS for r in sample) / max(len(sample), 1), 3)}
            if job["stage"] == "matching":  # pasted link: only now is the name known, so look up phone and website, then search
                hits = s.search_google(f"{place['name']}, {place['address']}")
                if hits:
                    place.update({k: hits[0].get(k) for k in ("phone", "website", "lat", "lon", "link")})
                    google["link"] = place.get("link")
                job["stage"] = "ready"
                search_sites()
        finally:
            job["_sized"].set()

    if place.get("name"):  # a picked suggestion: show the page at once and fill the sites in as they answer
        job["stage"] = "ready"
        search_sites()
    run(job, work)
    return job


def read_source(key, src, cap, progress):
    """Reviews of one listing, from cache when it already holds enough."""
    name = f"{src['source']}_{key if src['source'] == 'google' else src['id']}"
    hit = cached(name)
    if hit and (len(hit["reviews"]) >= cap or hit.get("complete")):
        progress(min(len(hit["reviews"]), cap), min(len(hit["reviews"]), cap))
        return {"info": hit["info"], "reviews": hit["reviews"][:cap]}
    got = s.fetch(src["source"], src["_ident"] if src["source"] == "google" else src["id"], cap, progress)
    store(name, got)
    return got


def start_analyze(body):
    job = jobs.get(str(body.get("job")))
    if not job or job["stage"] != "ready":
        raise s.UserError("That audit has expired. Search for the business again.")
    wanted = {(str(x.get("source")), str(x.get("id"))) for x in body.get("sources") or [] if isinstance(x, dict)}
    chosen = [dict(c) for c in job["sources"] if (c["source"], str(c["id"])) in wanted]  # only listings this job offered
    if not chosen:
        raise s.UserError("Choose at least one review site to read.")
    if len({c["source"] for c in chosen}) < len(chosen):
        raise s.UserError("Choose one listing per review site.")
    per_site = body.get("per_site") if body.get("per_site") in PER_SITE_CHOICES else PER_SITE_DEFAULT
    cap = min(per_site, TOTAL_CAP // len(chosen))
    jev, grok = str(body.get("jev_key") or "").strip(), str(body.get("grok_key") or "").strip()
    pangram = str(body.get("pangram_key") or "").strip() or None
    if not jev or not grok:
        raise s.UserError("A Jev key and a Grok key are both needed to run the audit.")
    p.check_keys(jev, grok, pangram)
    with lock:  # checked and changed together, so a double click cannot start (and bill) the same audit twice
        if job["stage"] != "ready":
            raise s.UserError("This audit is already running.")
        if sum(j["stage"] in ("matching", "working") for j in jobs.values()) >= MAX_ACTIVE_JOBS:
            raise s.UserError("The server is busy with other audits. Try again in a few minutes.")
        job.update(stage="working", label="Reading reviews", done=0, total=0, error=None)

    def work():
        job["_sized"].wait(120)  # the Google reading that sizes the Pangram budget may still be running
        if not job.get("sample"):
            raise s.UserError("Google Maps did not return this listing's reviews. Nothing was charged; search again in a minute.")
        counts = {c["source"]: [0, min(c.get("reviews") or cap, cap)] for c in chosen}

        def one(c):
            def prog(done, total):
                counts[c["source"]] = [done, total]
                job.update(label="Reading reviews", done=sum(v[0] for v in counts.values()), total=sum(v[1] for v in counts.values()))
            try:
                return read_source(job["key"], {**c, "_ident": job["_ident"]}, cap, prog)
            except RuntimeError:  # one site failing must not sink the audit; the result says which was skipped
                counts[c["source"]] = [0, 0]
                return {"info": {}, "reviews": [], "failed": True}

        with ThreadPoolExecutor(len(chosen)) as ex:
            fetched = list(ex.map(one, chosen))
        reviews = [r for got in fetched for r in got["reviews"]]
        skipped = [c["source"] for c, got in zip(chosen, fetched) if got.get("failed") or not got["reviews"]]
        if not reviews:
            raise s.UserError("The review sites did not answer just now. Nothing was charged; try again in a minute.")
        listings = {c["source"]: {"name": c["name"], "link": c.get("link"), "rating": got["info"].get("rating") or c.get("rating"),
                                  "reviews": got["info"].get("reviews") or c.get("reviews")} for c, got in zip(chosen, fetched)}
        hist_cache = cached(f"hist_{job['key']}") or {}
        hist = hist_cache.get("hist") or {}
        if not hist:
            hist = s.histories(reviews, lambda d, t: job.update(label="Reading reviewer profiles", done=d, total=t))
            store(f"hist_{job['key']}", {"hist": hist})
        budget = max(0.5, len(reviews) * job["sample"]["pangram_usd_per_review"] * PANGRAM_BUDGET_MARGIN)
        result = p.analyze(job["place"], listings, json.loads(json.dumps(reviews)), hist, jev, grok, pangram, budget,
                           lambda label, d, t: job.update(label=label, done=d, total=t))
        result.update(key=job["key"], version=RESULT_VERSION, skipped=skipped)
        json.dump(result, open(os.path.join(RESULT_DIR, job["key"] + ".json"), "w"), ensure_ascii=False)
        with lock:
            recent[:] = [meta_of(result)] + [m for m in recent if m["key"] != job["key"]]
        job.update(stage="done", result=result)
    run(job, work, back_to="ready")
    return job


def reviewer(source, author_id):
    """A reviewer's profile for the side panel; cached so repeat opens cost nothing."""
    name = f"reviewer_{source}_{author_id}"
    hit = cached(name)
    if hit:
        return hit["profile"]
    profile = s.reviewer(source, author_id)
    store(name, {"profile": profile})
    return profile


class Handler(BaseHTTPRequestHandler):
    def send(self, code, payload, ctype="application/json"):
        body = payload if isinstance(payload, bytes) else json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(code)
        for k, v in {"Content-Type": ctype + "; charset=utf-8", "Content-Length": str(len(body)), "Cache-Control": "no-store", **SECURITY_HEADERS}.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        path, q = url.path, {k: v[0] for k, v in urllib.parse.parse_qs(url.query).items()}
        try:
            if path == "/":
                return self.send(200, open(os.path.join(ROOT, "static", "index.html"), "rb").read(), "text/html")
            if path == "/api/suggest":
                return self.send(200, {"results": s.search_google(q.get("q", ""), q.get("near", ""), q.get("st", ""))})
            if path == "/api/recent":
                return self.send(200, {"results": recent[:RECENT_SHOWN]})
            if path == "/api/reviewer":
                return self.send(200, reviewer(q.get("source", ""), q.get("id", "")))
            if m := re.fullmatch(r"/api/job/([0-9a-f]{32})", path):
                job = jobs.get(m.group(1))
                return self.send(200, public(job)) if job else self.send(404, {"error": "That audit has expired. Search for the business again."})
            if m := re.fullmatch(r"/api/result/([A-Za-z0-9_-]{5,220})", path):
                saved = read_json(os.path.join(RESULT_DIR, m.group(1) + ".json"))
                ok = saved and saved.get("version") == RESULT_VERSION
                return self.send(200, saved) if ok else self.send(404, {"error": "No saved audit for that business."})
            self.send(404, {"error": "Not found"})
        except s.UserError as e:
            self.send(400, {"error": str(e)})
        except RuntimeError:
            self.send(502, {"error": "A review site did not answer. Try again in a moment."})

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY:
                return self.send(413, {"error": "Request too large."})
            body = json.loads(self.rfile.read(length) or b"{}")
            if self.path == "/api/place":
                return self.send(200, public(start_place(body)))
            if self.path == "/api/analyze":
                return self.send(200, public(start_analyze(body)))
            self.send(404, {"error": "Not found"})
        except s.UserError as e:
            self.send(400, {"error": str(e)})
        except (ValueError, AttributeError, TypeError):
            self.send(400, {"error": "Bad request."})

    def log_message(self, format, *args):  # request path only, without the query; bodies (which carry keys) are never logged
        print(f"{self.address_string()} {str(args[0]).split('?')[0] if args else ''}", flush=True)


def load_env(path):
    """Minimal .env reader so the project needs no dependencies."""
    if os.path.exists(path):
        for line in open(path):
            if "=" in line and not line.startswith("#"):
                k, v = line.strip().split("=", 1)
                os.environ.setdefault(k, v)


if __name__ == "__main__":
    s.demo()
    p.demo()
    load_env(os.path.join(ROOT, ".env"))
    os.makedirs(CACHE_DIR, exist_ok=True)
    os.makedirs(RESULT_DIR, exist_ok=True)
    load_recent()
    print(f"real-reviews on http://127.0.0.1:{PORT}", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()

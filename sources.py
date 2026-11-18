"""Review sources behind one shape: Google Maps, Yelp, Tripadvisor, Trustpilot. All calls go through treg.

Every source gives: search (find the business), fetch (newest reviews, normalised), and for Google a
reviewer's other reviews. The server's treg token pays for everything in this file.

Normalised review:
  {id, source, date, stars, title, text, author{name,id,url,avatar,reviews,photos,facts{}}, photos[], likes,
   owner_reply{text,date}|None, link, facts{}}
`facts` are source-specific plain facts (Local Guide, Yelp friends, Trustpilot verified, trip type) that are
shown to the reader and to the judging model as they are.
"""
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from http.client import HTTPException

# --- config -------------------------------------------------------------------
TREG_URL = "https://treg.to/call"
TREG_DAILY_CALL_CAP = int(os.environ.get("TREG_DAILY_CALL_CAP", "6000"))  # ceiling on the server's balance, ~$1/day
EP = {
    "google_search": "crawl4ai.google.serp.maps",
    "google_reviews": "litescrape.google.maps.reviews",
    "google_reviewer": "litescrape.google.maps.contributor_reviews",
    "yelp_search": "litescrape.yelp.business.search",
    "yelp_reviews": "litescrape.yelp.business.reviews",
    "tripadvisor_search": "litescrape.tripadvisor.search.general",
    "tripadvisor_reviews": "litescrape.tripadvisor.business.reviews",
    "trustpilot_post": "dataforseo.x.business-data-trustpilot-reviews-task-post",
    "trustpilot_get": "dataforseo.x.business-data-trustpilot-reviews-task-get",
}
SOURCES = {  # display names; order = display order
    "google": "Google Maps", "yelp": "Yelp", "tripadvisor": "Tripadvisor", "trustpilot": "Trustpilot",
}
SUGGEST_LIMIT, CANDIDATE_LIMIT = 6, 4
SUGGEST_CACHE_SECONDS = 24 * 3600
# Google Places API (New): prefix autocomplete for the search box, and phone/website of the picked place.
# Used when GOOGLE_PLACES_API_KEY is set; without it suggestions fall back to treg's Maps keyword search.
PLACES_URL = "https://places.googleapis.com/v1"
PLACES_DAILY_CALL_CAP = int(os.environ.get("PLACES_DAILY_CALL_CAP", "3000"))  # ceiling on the Google bill
PLACES_FIELDS = "id,displayName,formattedAddress,nationalPhoneNumber,websiteUri,location,rating,userRatingCount,googleMapsUri,primaryTypeDisplayName,addressComponents"
SESSION_TOKEN = re.compile(r"^[A-Za-z0-9_-]{8,36}$")  # groups one typing session's requests into one billed unit
HISTORY_MAX, HISTORY_LIMIT, HISTORY_WORKERS = 120, 15, 16
TRUSTPILOT_PROBE_DEPTH, TRUSTPILOT_PROBE_WAIT_SECONDS, TRUSTPILOT_WAIT_SECONDS = 20, 35, 150
ALLOWED_LINK_HOSTS = {"maps.app.goo.gl", "goo.gl", "g.co", "google.com", "www.google.com", "maps.google.com"}
DATA_ID = re.compile(r"0x[0-9a-f]{6,20}:0x[0-9a-f]{6,20}")
PLACE_ID = re.compile(r"^ChIJ[A-Za-z0-9_-]{10,200}$")
YELP_LINK = re.compile(r"yelp\.[a-z.]+/biz/([A-Za-z0-9_%-]{2,200})")


class UserError(Exception):
    """A problem the visitor can fix or should be told about; the message is shown to them as is."""


def http(url, headers=None, body=None, tries=4, timeout=120):
    """JSON request with backoff on rate limits and server errors. Error text never includes headers."""
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json", "User-Agent": "real-reviews/0.3", **(headers or {})}
    host = urllib.parse.urlsplit(url).netloc
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data, headers), timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504) or attempt == tries - 1:
                raise RuntimeError(f"{host} returned {e.code}: {e.read()[:200].decode(errors='replace')}") from None
        except (OSError, HTTPException, json.JSONDecodeError):  # OSError covers URLError, timeouts and dropped connections
            if attempt == tries - 1:
                raise RuntimeError(f"{host} did not answer") from None
        time.sleep(2 ** attempt)
    raise RuntimeError(f"{host} did not answer")


_lock, _day, _calls = threading.Lock(), None, 0


def treg(endpoint, body=None, tries=2, timeout=45, **params):
    """One catalog call through treg's HTTP API (POST when `body` is given), counted against the daily cap."""
    global _day, _calls
    with _lock:
        if _day != date.today():
            _day, _calls = date.today(), 0
        if _calls >= TREG_DAILY_CALL_CAP:
            raise UserError("This server has reached its daily limit for reading reviews. Try again tomorrow.")
        _calls += 1
    token, org = os.environ.get("TREG_TOKEN"), os.environ.get("TREG_ORG")
    if not token:  # local development: reuse the signed-in CLI's token
        cfg_path = os.path.expanduser("~/.treg/config.json")
        if not os.path.exists(cfg_path):
            raise UserError("This server is not set up to read reviews yet (no TREG_TOKEN). Saved audits still open.")
        cfg = json.load(open(cfg_path))
        token, org = cfg["token"], cfg.get("active_org")
    headers = {"X-Treg-Token": token, **({"X-Treg-Org": org} if org else {})}
    query = "?" + urllib.parse.urlencode(params) if params else ""
    return http(f"{TREG_URL}/{EP[endpoint]}{query}", headers, body, tries=tries, timeout=timeout)


def digits(phone):
    """Last 10 digits of a phone number, for exact comparison between sources."""
    return re.sub(r"\D", "", phone or "")[-10:]


def domain_of(url):
    host = (urllib.parse.urlsplit(url if "//" in (url or "") else "//" + (url or "")).hostname or "").lower()
    return host[4:] if host.startswith("www.") else host


# --- search ---------------------------------------------------------------------
_suggest_cache = {}


_places_used = [None, 0]  # day, calls


def places(path, body=None, session="", fields=""):
    """One Google Places call, or None when there is no key, the daily cap is reached, or Google fails."""
    key = os.environ.get("GOOGLE_PLACES_API_KEY")
    with _lock:
        if _places_used[0] != date.today():
            _places_used[:] = [date.today(), 0]
        if not key or _places_used[1] >= PLACES_DAILY_CALL_CAP:
            return None
        _places_used[1] += 1
    session = session if SESSION_TOKEN.match(session or "") else ""
    if body is not None and session:
        body = {**body, "sessionToken": session}
    elif session:
        path += "?" + urllib.parse.urlencode({"sessionToken": session})
    try:
        return http(f"{PLACES_URL}/{path}", {"X-Goog-Api-Key": key, **({"X-Goog-FieldMask": fields} if fields else {})}, body, tries=2, timeout=10)
    except RuntimeError:
        return None


def place_details(place_id, session=""):
    """Phone, website, position and rating of a picked suggestion (autocomplete returns only name and address)."""
    r = places(f"places/{place_id}", session=session, fields=PLACES_FIELDS)
    if not r:
        return None
    loc = r.get("location") or {}
    city = next((c.get("longText") for c in r.get("addressComponents") or [] if "locality" in (c.get("types") or [])), None)
    return {"city": city, "name": (r.get("displayName") or {}).get("text"), "address": r.get("formattedAddress"),
            "category": (r.get("primaryTypeDisplayName") or {}).get("text"), "phone": r.get("nationalPhoneNumber"),
            "website": r.get("websiteUri"), "lat": loc.get("latitude"), "lon": loc.get("longitude"),
            "link": r.get("googleMapsUri"), "rating": r.get("rating"), "reviews": r.get("userRatingCount")}


def search_google(q, near="", session=""):
    """Businesses matching what the visitor typed: Google's own autocomplete, else a Maps keyword search."""
    q, near = (q or "").strip()[:200], (near or "").strip()[:100]
    if len(q) < 3:
        return []
    # Google ranks and completes the prefix; "Near" rides along as text because the API takes no place name as a bias
    res = places("places:autocomplete", {"input": f"{q} {near}".strip()}, session)
    if res is not None:
        return [{"source": "google", "id": p["placeId"], "name": p["structuredFormat"]["mainText"]["text"],
                 "address": (p["structuredFormat"].get("secondaryText") or {}).get("text")}
                for s in res.get("suggestions") or []
                if "establishment" in (p := s.get("placePrediction") or {}).get("types", [])][:SUGGEST_LIMIT]
    key = (q.lower(), near.lower())
    hit = _suggest_cache.get(key)
    if hit and time.time() - hit[0] < SUGGEST_CACHE_SECONDS:
        return hit[1]
    res = treg("google_search", body={"query": q, "limit": SUGGEST_LIMIT, **({"location": near} if near else {})}, timeout=30)
    out = [{"source": "google", "id": r.get("place_id"), "name": r.get("name"), "address": r.get("address"),
            "category": r.get("category"), "rating": r.get("rating"), "reviews": r.get("review_count"),
            "phone": r.get("phone"), "website": r.get("website"), "lat": r.get("latitude"), "lon": r.get("longitude"),
            "link": r.get("url")} for r in (res.get("rows") or []) if r.get("place_id")]
    if len(_suggest_cache) > 5000:
        _suggest_cache.clear()
    _suggest_cache[key] = (time.time(), out)
    return out


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def resolve_pasted(text):
    """A pasted Google Maps link or id -> the identifier the Google reviews API takes, or None if it is not one.

    Links are followed by hand, at most 4 hops, and only on Google hosts (never fetches arbitrary URLs).
    """
    text = (text or "").strip()[:2000]
    if m := DATA_ID.search(text):
        return {"data_id": m.group(0)}
    if PLACE_ID.match(text):
        return {"place_id": text}
    if "." not in text or " " in text:
        return None
    url = text if text.startswith("http") else "https://" + text
    opener = urllib.request.build_opener(_NoRedirect)
    for _ in range(4):
        parts = urllib.parse.urlsplit(url)
        if parts.scheme != "https" or (parts.hostname or "").lower() not in ALLOWED_LINK_HOSTS:
            return None
        try:
            resp = opener.open(urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"}), timeout=10)
            url = resp.headers.get("Location") or ""
        except urllib.error.HTTPError as e:
            url = e.headers.get("Location") or ""
        except (urllib.error.URLError, TimeoutError):
            return None
        if m := DATA_ID.search(urllib.parse.unquote(url)):
            return {"data_id": m.group(0)}
    return None


def site_searchers(place):
    """The same business on the other sites: one search function per site, so each can report as soon as it is back.

    Each function returns candidates for the visitor to confirm, or raises when the site does not answer.

    A Yelp candidate with the identical phone number is pre-selected (an exact identifier, not a guess);
    everything else is left for the visitor to tick.
    """
    name, address = place.get("name") or "", place.get("address") or ""
    parts = [p.strip() for p in address.split(",") if p.strip()]
    city = place.get("city") or (parts[-2] if len(parts) >= 2 else "")  # Google names the city; else read it from the address
    phone = digits(place.get("phone"))

    def yelp():
        res = {}
        for _ in range(2):  # Yelp search sometimes answers with an empty page; ask once more before giving up
            res = treg("yelp_search", tries=3, find_desc=name, find_loc=address or city or name, timeout=40)
            if res.get("organic_results"):
                break
        out = []
        for r in (res.get("organic_results") or [])[:CANDIDATE_LIMIT]:
            same = bool(phone) and digits(r.get("phone")) == phone
            out.append({"source": "yelp", "id": r.get("place_id"), "name": r.get("title"),
                        "address": ", ".join(x for x in (r.get("address"), r.get("city"), r.get("state")) if x),
                        "rating": r.get("rating"), "reviews": r.get("reviews"), "link": r.get("link"),
                        "thumbnail": r.get("thumbnail"), "selected": same,
                        "why": "Same phone number as the Google listing" if same else None})
        exact = [c for c in out if c["selected"]]
        return exact[:1] or out  # an exact phone match makes the other candidates noise

    def tripadvisor():
        geo = {"lat": place["lat"], "lon": place["lon"]} if place.get("lat") and place.get("lon") else {}
        res = treg("tripadvisor_search", q=f"{name} {city}".strip(), num=8, timeout=40, **geo)
        return [{"source": "tripadvisor", "id": r.get("place_id"), "name": r.get("title"), "address": r.get("location"),
                 "rating": r.get("rating"), "reviews": r.get("reviews"), "link": r.get("link"),
                 "thumbnail": r.get("thumbnail"), "selected": False, "why": None}
                for r in (res.get("search_results") or [])
                # Tripadvisor search is worldwide: keep only listings in the same city as the Google listing
                if r.get("type") != "GEO" and r.get("reviews") and city and city.lower() in (r.get("location") or "").lower()][:CANDIDATE_LIMIT]

    def trustpilot():
        dom = domain_of(place.get("website"))
        if not dom:
            return []
        info = _trustpilot_task(dom, TRUSTPILOT_PROBE_DEPTH, wait=TRUSTPILOT_PROBE_WAIT_SECONDS)
        if not info or not info.get("reviews_count"):
            return []
        return [{"source": "trustpilot", "id": dom, "name": info.get("title") or dom, "address": f"Company-wide reviews for {dom}",
                 "rating": (info.get("rating") or {}).get("value"), "reviews": info.get("reviews_count"),
                 "link": info.get("check_url"), "thumbnail": None, "selected": False, "why": None}]

    return {"yelp": yelp, "tripadvisor": tripadvisor, "trustpilot": trustpilot}


# --- normalising ----------------------------------------------------------------
def _photos(items):
    out = []
    for x in items or []:
        url = x if isinstance(x, str) else (x.get("thumbnail") or x.get("url") or x.get("image") or x.get("link"))
        if isinstance(url, str) and url.startswith("https://"):
            out.append(url)
    return out[:12]


def _norm_google(r):
    u, resp = r.get("user") or {}, r.get("response") or {}
    return {
        "id": "google:" + r["review_id"], "source": "google", "date": (r.get("iso_date") or "")[:10], "stars": int(r.get("rating") or 0),
        "title": None, "text": r.get("snippet"),
        "author": {"name": u.get("name"), "id": u.get("contributor_id"), "url": u.get("link"), "avatar": u.get("thumbnail"),
                   "reviews": u.get("reviews"), "photos": u.get("photos"), "facts": {"Local Guide": True} if u.get("local_guide") else {}},
        "photos": _photos(r.get("images")), "likes": r.get("likes") or 0,
        "owner_reply": {"text": resp.get("snippet"), "date": resp.get("date")} if resp.get("snippet") else None,
        "link": r.get("link"), "facts": {k.replace("_", " "): v for k, v in (r.get("details") or {}).items() if isinstance(v, (str, int, float))},
        "time": r.get("iso_date"),
    }


def _norm_yelp(r):
    u, fb = r.get("user") or {}, r.get("feedback") or {}
    resp = (r.get("owner_replies") or r.get("responses") or [None])[0] or {}
    facts = {k: v for k, v in (("Yelp friends", u.get("friends")), ("Elite", u.get("elite")), ("From", u.get("address"))) if v}
    return {
        "id": "yelp:" + r["id"], "source": "yelp", "date": (r.get("date") or "")[:10], "stars": int(r.get("rating") or 0),
        "title": None, "text": (r.get("comment") or {}).get("text"),
        "author": {"name": u.get("name"), "id": u.get("user_id"), "url": u.get("link"), "avatar": u.get("thumbnail"),
                   "reviews": u.get("reviews"), "photos": u.get("photos"), "facts": facts},
        "photos": _photos(r.get("photos") or r.get("images")), "likes": fb.get("useful") or 0,
        "owner_reply": {"text": resp.get("text") or resp.get("comment"), "date": (resp.get("date") or "")[:10]} if resp else None,
        "link": r.get("link"), "facts": {}, "time": r.get("date"),
    }


def _norm_tripadvisor(r):
    u, trip = r.get("user") or {}, r.get("trip") or {}
    resp = r.get("owner_response") or r.get("management_response") or {}
    facts = {k: v for k, v in (("Trip type", (trip.get("type") or "").title()), ("Visited", (trip.get("date") or "")[:7])) if v}
    for a in r.get("additional_ratings") or []:
        if isinstance(a, dict) and a.get("label") and a.get("rating"):
            facts[a["label"]] = a["rating"]
    return {
        "id": "tripadvisor:" + str(r["id"]), "source": "tripadvisor", "date": (r.get("published_date") or "")[:10],
        "stars": int(r.get("rating") or 0), "title": r.get("title"), "text": r.get("text"),
        "author": {"name": u.get("name"), "id": u.get("username"), "url": u.get("link"), "avatar": u.get("thumbnail"),
                   "reviews": u.get("contributions"), "photos": None, "facts": {"Verified": True} if u.get("verified") else {}},
        "photos": _photos(r.get("photos")), "likes": r.get("helpful_votes") or 0,
        "owner_reply": {"text": resp.get("text"), "date": (resp.get("published_date") or "")[:10]} if resp.get("text") else None,
        "link": r.get("link"), "facts": facts, "time": r.get("published_date"),
    }


def _norm_trustpilot(r):
    u = r.get("user_profile") or {}
    resp = (r.get("responses") or [None])[0] or {}
    ts = (r.get("timestamp") or "").replace(" +00:00", "Z").replace(" ", "T")
    return {
        "id": "trustpilot:" + (r.get("url") or "").rsplit("/", 1)[-1], "source": "trustpilot", "date": ts[:10],
        "stars": int((r.get("rating") or {}).get("value") or 0), "title": r.get("title"), "text": r.get("review_text"),
        "author": {"name": u.get("name"), "id": (u.get("url") or "").rsplit("/", 1)[-1], "url": u.get("url"), "avatar": u.get("image_url"),
                   "reviews": u.get("reviews_count"), "photos": None, "facts": {"From": u["location"]} if u.get("location") else {}},
        "photos": _photos(r.get("review_images")), "likes": 0,
        "owner_reply": {"text": resp.get("text"), "date": (resp.get("timestamp") or "")[:10]} if resp.get("text") else None,
        "link": r.get("url"), "facts": {"Verified by Trustpilot": True} if r.get("verified") else {}, "time": ts,
    }


# --- fetching -------------------------------------------------------------------
def _dedupe(reviews, cap):
    seen, out = set(), []
    for r in reviews:
        if r["id"] not in seen and r["stars"]:
            seen.add(r["id"])
            out.append(r)
    return out[:cap]


def fetch_google(ident, cap, progress=lambda d, t: None):
    """ident is {"place_id": ...} or {"data_id": ...}. First page is 100 reviews, later pages 20."""
    reviews, token, info, complete = [], None, None, False
    while len(reviews) < cap:
        params = {**ident, "sort_by": "newestFirst", "num": 20 if token else min(100, cap)}
        if token:
            params["next_page_token"] = token
        page = treg("google_reviews", **params)
        if not page or not page.get("reviews"):
            complete = True
            break
        info = info or page.get("place_info") or {}
        reviews += [_norm_google(r) for r in page["reviews"]]
        progress(len(reviews), min(info.get("reviews") or cap, cap))
        token = (page.get("pagination") or {}).get("next_page_token")
        if not token:
            complete = True
            break
    if info is None:
        raise UserError("Google Maps returned no reviews for that place.")
    return {"info": {"name": info.get("title"), "address": info.get("address"), "category": info.get("type"),
                     "rating": info.get("rating"), "reviews": info.get("reviews")}, "reviews": _dedupe(reviews, cap), "complete": complete}


def _fetch_offset(endpoint, norm, page_size, cap, progress, **params):
    """Sources that page by offset (Yelp, Tripadvisor)."""
    reviews, info, complete = [], {}, False
    while len(reviews) < cap:
        page = treg(endpoint, start=len(reviews), num=min(page_size, cap - len(reviews)), **params)
        rows = (page or {}).get("reviews") or []
        info = info or (page or {}).get("search_information") or {}
        if not rows:
            complete = True
            break
        reviews += [norm(r) for r in rows]
        total = info.get("total_results") or cap
        progress(len(reviews), min(total, cap))
        if len(reviews) >= total:
            complete = True
            break
    return {"info": {"rating": info.get("rating"), "reviews": info.get("total_results")}, "reviews": _dedupe(reviews, cap), "complete": complete}


def _trustpilot_task(domain, depth, wait=TRUSTPILOT_WAIT_SECONDS):
    """Trustpilot is an asynchronous job: post it, then poll until the result is ready."""
    posted = treg("trustpilot_post", body=[{"domain": domain, "depth": depth, "sort_by": "recency"}])
    task_id = ((posted.get("tasks") or [{}])[0]).get("id")
    if not task_id:
        return None
    deadline = time.time() + wait
    while time.time() < deadline:
        time.sleep(5)
        try:
            res = treg("trustpilot_get", tries=1, id=task_id)
        except RuntimeError:
            continue
        task = (res.get("tasks") or [{}])[0]
        if task.get("status_code") == 20000:
            return (task.get("result") or [None])[0]
        if task.get("status_code") not in (20100, 40601, 40602):
            return None
    return None


def fetch(source, ident, cap, progress=lambda d, t: None):
    """Newest reviews of one business on one source, normalised. `ident` is the id find_matches returned."""
    if source == "google":
        return fetch_google(ident if isinstance(ident, dict) else ({"place_id": ident} if PLACE_ID.match(ident) else {"data_id": ident}), cap, progress)
    if source == "yelp":
        return _fetch_offset("yelp_reviews", _norm_yelp, 49, cap, progress, place_id=ident, sortby="date_desc")
    if source == "tripadvisor":
        return _fetch_offset("tripadvisor_reviews", _norm_tripadvisor, 20, cap, progress, place_id=ident, sort_by="recent")
    if source == "trustpilot":
        res = _trustpilot_task(ident, cap) or {}
        reviews = _dedupe([_norm_trustpilot(r) for r in res.get("items") or []], cap)
        progress(len(reviews), len(reviews))
        return {"info": {"rating": (res.get("rating") or {}).get("value"), "reviews": res.get("reviews_count")}, "reviews": reviews,
                "complete": len(reviews) >= (res.get("reviews_count") or 0)}
    raise UserError("Unknown review source.")


def reviewer(source, author_id):
    """A reviewer's public profile and other reviews. Only Google exposes this through the API."""
    if source != "google" or not re.fullmatch(r"\d{10,32}", author_id or ""):
        raise UserError("This reviewer's history is only available on the review site itself.")
    try:
        res = treg("google_reviewer", tries=2, timeout=30, contributor_id=author_id, limit=40)
    except RuntimeError:
        raise UserError("Google did not return this reviewer's history just now. Try again in a moment.") from None
    c = res.get("contributor") or {}
    return {
        "name": c.get("name"), "avatar": c.get("thumbnail"), "level": c.get("level"), "local_guide": c.get("local_guide"),
        "points": c.get("points"), "contributions": c.get("contributions") or {},
        "reviews": [{"place": (x.get("place_info") or {}).get("title"), "type": (x.get("place_info") or {}).get("type"),
                     "address": (x.get("place_info") or {}).get("address"), "stars": x.get("rating"), "when": x.get("date"),
                     "text": x.get("snippet"), "link": x.get("link")} for x in res.get("reviews") or []],
    }


def histories(reviews, progress=lambda d, t: None):
    """Other reviews by the Google reviewers of the newest reviews, for the judging model. Misses are skipped."""
    ids = []
    for r in reviews:
        a = r["author"]
        if r["source"] == "google" and a.get("id") and (a.get("reviews") or 0) >= 2 and a["id"] not in ids:
            ids.append(a["id"])
    ids, out, done = ids[:HISTORY_MAX], {}, 0

    def one(cid):
        try:
            res = treg("google_reviewer", tries=1, timeout=25, contributor_id=cid, limit=HISTORY_LIMIT)
            return cid, [{"place": (x.get("place_info") or {}).get("title"), "type": (x.get("place_info") or {}).get("type"),
                          "stars": x.get("rating"), "when": x.get("date")} for x in res.get("reviews") or []]
        except (RuntimeError, UserError):
            return cid, None

    with ThreadPoolExecutor(HISTORY_WORKERS) as ex:
        for cid, revs in ex.map(one, ids):
            done += 1
            progress(done, len(ids))
            if revs:
                out[cid] = revs
    return out


def demo():
    """Self-check: identifiers, phone and domain comparison, and normalising without optional fields."""
    assert resolve_pasted("x !1s0x8091e3270d81b339:0x9fde261ccb5c799e!8m2") == {"data_id": "0x8091e3270d81b339:0x9fde261ccb5c799e"}
    assert resolve_pasted("ChIJObOBDSfjkYARnnlcyxwm3p8") == {"place_id": "ChIJObOBDSfjkYARnnlcyxwm3p8"}
    assert resolve_pasted("https://evil.example.com/maps") is None and resolve_pasted("nissan gilroy") is None
    assert digits("+1 408-842-1777") == digits("(408) 842-1777") == "4088421777"
    assert domain_of("https://www.nissanofgilroy.com/?utm=x") == "nissanofgilroy.com"
    n = _norm_yelp({"id": "a", "rating": 4, "date": "2026-01-02T00:00:00Z", "comment": {"text": "ok"}})
    assert n["stars"] == 4 and n["owner_reply"] is None and n["photos"] == []
    assert _dedupe([n, n, {**n, "id": "b", "stars": 0}], 5) == [n]


if __name__ == "__main__":
    demo()
    print("ok")

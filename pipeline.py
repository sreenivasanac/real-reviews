"""Model stages: Pangram (optional) -> Jev per review -> Grok verdict. Runs on the visitor's keys.

Jev (cheap) judges every review. Grok (expensive) reads only the reviews Jev tagged genuine.

All judging is done by models. Code only moves data and does averages.
Reviews arrive already normalised by sources.py, from any mix of review sites.
"""
import collections
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from sources import SOURCES, UserError, http

# --- config -------------------------------------------------------------------
JEV_URL, JEV_MODEL = "https://api.typesafe.ai/v1", "jev-latest"
GROK_URL, GROK_MODEL = "https://api.x.ai/v1", "grok-4.7"
PANGRAM_URL, PANGRAM_MODEL = "https://text.external-api.pangram.com", "pangram-4"
PANGRAM_MIN_WORDS = 50      # Pangram's own floor: it does not predict below this
JEV_WORKERS, PANGRAM_WORKERS = 8, 4

# prices behind the estimate shown before a run (measured on real runs; providers bill the visitor's key)
PRICING = {
    "jev_usd_per_review": 2400 * 0.042 / 1e6,       # ~2,400 input tokens per review across 11 questions
    "grok_usd_per_review": 170 * 2.00 / 1e6,        # ~170 prompt tokens per review Grok reads
    "genuine_share_estimate": 0.55,                 # Grok reads only reviews Jev tags genuine; 49-68% on test audits
    "grok_usd_fixed": 10000 * 6.00 / 1e6,           # output + reasoning tokens
    "pangram_usd_per_100_words": 0.05,
    "pangram_min_words": PANGRAM_MIN_WORDS,
}

# What makes a review count, in words. Shared by the Jev questions that need it.
GUIDANCE = (
    "Judge like an experienced local who has read thousands of online reviews. "
    "Four-star and mixed reviews that name both good and bad points are usually honest. "
    "Five-star reviews are credible when they give specifics of the visit (what was bought or done, what happened, "
    "prices, timing) or attach photos; short generic praise with no specifics tells a reader almost nothing, and "
    "praise that mostly names staff reads as written because staff asked. "
    "Low-star reviews are credible when they describe a concrete incident, less so when they are a vague rant. "
    "An account with a varied history of other places is a real person; a single-review account is not evidence "
    "of fakery by itself. `source` is the review site: Yelp and Tripadvisor filter reviews themselves, Trustpilot "
    "marks invited or verified ones, Google does neither. Never doubt a review only because the product seems "
    "unusual for the business (for example a car dealer selling used cars of other brands)."
)

# Jev questions: each is one narrow judgment. `verdict` tags the review, `weight` drives the weighted rating,
# and the yes/no signals are what the page shows when a reader asks why a review got its tag.
QUESTIONS = {
    "verdict": {
        "type": "choice",
        "instructions": {"guidance": GUIDANCE, "question": "Which description fits this review of `business` best?"},
        "criteria": {
            "genuine_detailed": "A real customer's first-hand account with concrete details of their own visit, or photos",
            "genuine_brief": "Plausibly a real customer; short, but says something specific or gives an honest mixed opinion",
            "generic": "Has text but nothing a reader can use: stock praise or a vague complaint with no specifics, "
                       "often written because staff asked",
            "empty": "Star rating only, or text with no content to judge",
            "suspicious": "There is positive evidence it is fabricated, paid for, machine-written, copied, or written by the "
                          "business or a competitor: template text that fits any business, details that cannot be true, "
                          "a bot-like account. Not merely short, glowing, naming staff, or about an unexpected product; "
                          "those are `generic` or genuine",
        },
    },
    "weight": {
        "type": "score",
        "instructions": {"guidance": GUIDANCE,
                         "question": "How much should this review count when estimating the true quality of `business` "
                                     "for a future customer? Use the text, photos, the `reviewer` account and its other "
                                     "reviews, the `timing` and the `ai_text_detector` result together."},
        "criteria": [
            "Should not count: fabricated, paid, written by the business, or machine-written filler",
            "Counts very little: star-only or empty praise with nothing to verify",
            "Counts somewhat: plausible real customer but generic, or clearly written because staff asked",
            "Counts well: real customer describing their own experience with some concrete detail",
            "Counts fully: detailed, specific first-hand account, mixed or photo-backed, from a credible reviewer",
        ],
    },
    "genuine": {"type": "noul", "instructions": {"guidance": GUIDANCE, "question": "Was this review written by a real customer about their own actual experience at `business`?"}},
    "specifics": {"type": "noul", "instructions": "Does the review give specific, checkable details of the reviewer's own visit (what was bought or done, what happened, prices, dates, timing)?"},
    "balanced": {"type": "noul", "instructions": "Does the review mention both positive and negative points?"},
    "reviewer_credible": {"type": "noul", "instructions": "Do the `reviewer` account's facts and other reviews look like an ordinary real person's (a varied history of places and ratings)? Answer near 0.5 when there is too little to tell."},
    "surge": {"type": "noul", "instructions": "Using `timing`, was this review posted during an unusual surge of reviews for this business compared with its typical week?"},
    "solicited": {"type": "noul", "instructions": "Was this review most likely written because staff asked for it or offered something in return?"},
    "ai_written": {"type": "noul", "instructions": "Was the review text generated or heavily rewritten by an AI model?"},
    "reports_problem": {"type": "noul", "instructions": "Does this review mention a concrete problem, caveat or disappointment that a future customer should know about, even if the overall rating is positive?"},
    "topic": {
        "type": "choice",
        "instructions": "What is this review mainly about?",
        "criteria": {
            "staff_and_service": "How staff treated the customer, attentiveness, communication",
            "quality": "How good the product, treatment, food or repair actually was",
            "price_and_billing": "Prices, fees, upselling, billing, contract terms",
            "waiting_and_scheduling": "Wait times, appointments, delays",
            "cleanliness_and_premises": "Cleanliness, hygiene, pests, the premises",
            "no_detail": "Star-only, or praise or complaint with no subject",
            "other": None,
        },
    },
}
SIGNALS = ("genuine", "specifics", "balanced", "reviewer_credible", "surge", "solicited", "ai_written", "reports_problem")
GENUINE_VERDICTS = ("genuine_detailed", "genuine_brief")

GROK_PROMPT = """You are auditing the online reviews of one business for a person deciding whether to go there.
A decision model already judged every review. You are given ONLY the reviews it tagged genuine
(`genuine_detailed` or `genuine_brief`), from one or more review sites (`source`); `weight` (0-1) is how much
each should count and `problem` is the probability it mentions a concrete problem. The reviews it tagged
generic, empty or suspicious are not shown to you: NUMBERS says how many there were per site.
Four-star and mixed reviews are usually the most honest criticism: mine their caveats, not only the 1-3 star
reviews. Photo-backed and specific 5-star reviews count.

Return ONLY a JSON object with these keys:
- "verdict": 2-3 plain sentences: what this place is really like and how far to trust its star ratings.
- "fair_rating": number 1-5 with one decimal, your estimate of the honest rating.
- "fair_rating_reason": one sentence.
- "problems_to_watch": list of {"problem", "how_often", "recent": true/false, "example_dates": ["YYYY-MM-DD", ...]},
  most serious for a new customer first. Only problems reviewers actually reported. Up to 7.
- "strengths": list of up to 6 short strings backed by high-weight reviews.
- "manipulation_patterns": list of {"pattern", "evidence"} about how far the listed ratings are inflated, drawn
  from NUMBERS (share of generic, empty and suspicious reviews per site, listed rating versus the genuine-only
  average). Empty list if the listed ratings look fair.
- "source_comparison": one or two sentences on how the review sites differ for this business and which to
  believe, or null when there is only one source.
- "who_it_suits": one sentence on who will be happy here and who should look elsewhere.

BUSINESS: {business}
NUMBERS: {numbers}
REVIEWS (JSON lines):
{reviews}
"""


def words(r):
    return len((r.get("text") or "").split())


def pangram_units(reviews):
    """Billing units Pangram would charge for these reviews (per started 100 words, long reviews only)."""
    return sum(math.ceil(words(r) / 100) for r in reviews if words(r) >= PANGRAM_MIN_WORDS)


def check_keys(jev_key, grok_key, pangram_key=None):
    """Cheap authenticated calls that tell the visitor which key is wrong before any money is spent."""
    checks = [("Jev", f"{JEV_URL}/models", {"Authorization": f"Bearer {jev_key}"}),
              ("Grok", f"{GROK_URL}/models", {"Authorization": f"Bearer {grok_key}"})]
    if pangram_key:
        checks.append(("Pangram", f"{PANGRAM_URL}/models", {"x-api-key": pangram_key}))
    for name, url, headers in checks:
        try:
            http(url, headers, tries=1, timeout=20)
        except RuntimeError as e:
            raise UserError(f"The {name} key was not accepted ({str(e)[:60]}). Check it and try again.") from None


def pangram_one(text, key):
    h = {"x-api-key": key}
    task = http(f"{PANGRAM_URL}/task", h, {"text": text, "model": PANGRAM_MODEL})
    for _ in range(90):
        res = http(f"{PANGRAM_URL}/task/{task['task_id']}", h)
        if res.get("stage") == "STAGE_SUCCESS":
            return {k: res.get(k) for k in ("prediction_short", "fraction_ai", "fraction_ai_assisted", "fraction_human")}
        if res.get("stage") == "STAGE_FAILED":
            return None
        time.sleep(1)
    return None


def week(r):
    try:
        return datetime.fromisoformat(r["date"]).strftime("%G-W%V")
    except ValueError:
        return "unknown"


def jev_state(r, place, hist, per_week, typical_week):
    """Everything Jev may see about one review. Plain facts only; all judging is the model's."""
    a = r["author"]
    return {
        "business": {"name": place.get("name"), "type": place.get("category")},
        "source": SOURCES[r["source"]],
        "review": {"stars": r["stars"], "title": r.get("title"), "text": r.get("text"), "posted": r.get("time") or r["date"],
                   "photos_attached": len(r["photos"]), "found_helpful_by": r["likes"], "owner_replied": bool(r["owner_reply"]),
                   **r.get("facts", {})},
        "reviewer": {"total_reviews": a.get("reviews"), "photos_posted": a.get("photos"), **a.get("facts", {}),
                     "other_reviews": hist.get(a.get("id")) or "not available"},
        "timing": {"reviews_this_business_got_that_week_on_this_site": per_week[(r["source"], week(r))],
                   "typical_reviews_per_week_on_this_site": typical_week[r["source"]]},
        "ai_text_detector": r.get("pangram") or "not run",
    }


def jev_one(state, key):
    a = http(f"{JEV_URL}/systemone", {"Authorization": f"Bearer {key}"},
             {"state": state, "model": JEV_MODEL, "questions": QUESTIONS})["answers"]
    out = {"verdict": a["verdict"]["choice"], "verdict_confidence": a["verdict"].get("confidence"),
           "weight": round(a["weight"]["score"] / (len(QUESTIONS["weight"]["criteria"]) - 1), 3), "topic": a["topic"]["choice"]}
    out.update({k: round(a[k]["noul"], 2) for k in SIGNALS})
    return out


def weighted(reviews):
    total = sum(r["jev"]["weight"] for r in reviews)
    return round(sum(r["jev"]["weight"] * r["stars"] for r in reviews) / total, 2) if total else None


def mean_stars(reviews):
    return round(sum(r["stars"] for r in reviews) / len(reviews), 2) if reviews else None


def analyze(place, listings, reviews, hist, jev_key, grok_key, pangram_key=None, pangram_budget_usd=0, progress=lambda *a: None):
    """Run Pangram (optional), Jev and Grok over normalised reviews. Returns what the page renders.

    `listings` is {source: {rating, reviews, link, name}} as each site reports it.
    Pangram stops once `pangram_budget_usd` is spent, so the visitor never pays more than they were shown.
    """
    R = sorted(reviews, key=lambda r: r["date"], reverse=True)

    if pangram_key:
        todo, units = [], 0
        for r in R:  # newest first, until the agreed budget is used up
            if words(r) >= PANGRAM_MIN_WORDS:
                units += math.ceil(words(r) / 100)
                if units * PRICING["pangram_usd_per_100_words"] > pangram_budget_usd:
                    break
                todo.append(r)
        with ThreadPoolExecutor(PANGRAM_WORKERS) as ex:
            for i, (r, res) in enumerate(zip(todo, ex.map(lambda r: pangram_one(r["text"], pangram_key), todo)), 1):
                r["pangram"] = res
                progress("Checking long reviews for AI text", i, len(todo))

    per_week = collections.Counter((r["source"], week(r)) for r in R)
    typical_week = {}
    for s in {r["source"] for r in R}:
        counts = sorted(v for (src, _), v in per_week.items() if src == s)
        typical_week[s] = counts[len(counts) // 2]
    states = [jev_state(r, place, hist, per_week, typical_week) for r in R]
    with ThreadPoolExecutor(JEV_WORKERS) as ex:
        for i, (r, answers) in enumerate(zip(R, ex.map(lambda s: jev_one(s, jev_key), states)), 1):
            r["jev"] = answers
            progress("Judging each review", i, len(R))

    def is_genuine(r):
        return r["jev"]["verdict"] in GENUINE_VERDICTS

    by_source = {}
    for s in SOURCES:
        rs = [r for r in R if r["source"] == s]
        if rs:
            by_source[s] = {**listings.get(s, {}), "read": len(rs), "genuine": sum(map(is_genuine, rs)),
                            "genuine_only_rating": mean_stars([r for r in rs if is_genuine(r)]), "weighted_rating": weighted(rs)}
    numbers = {
        "reviews": len(R),
        "raw_rating": mean_stars(R),
        "weighted_rating": weighted(R),
        "genuine_only_rating": mean_stars([r for r in R if is_genuine(r)]),
        "verdicts": dict(collections.Counter(r["jev"]["verdict"] for r in R)),
        "stars": {str(s): sum(1 for r in R if r["stars"] == s) for s in range(1, 6)},
        "sources": by_source,
        "pangram_checked": sum(1 for r in R if r.get("pangram")),
    }
    progress("Writing the verdict", 0, 0)
    # Grok tokens are spent only on reviews Jev tagged genuine; the rest reach it as counts in `numbers`
    lines = "\n".join(json.dumps({
        "source": r["source"], "date": r["date"], "stars": r["stars"], "verdict": r["jev"]["verdict"], "weight": r["jev"]["weight"],
        "problem": r["jev"]["reports_problem"], "photos": len(r["photos"]),
        "text": " ".join(x for x in (r.get("title"), r.get("text")) if x) or None,
    }, ensure_ascii=False) for r in R if is_genuine(r))
    numbers["read_by_grok"] = sum(map(is_genuine, R))
    prompt = GROK_PROMPT.replace("{business}", json.dumps(place)).replace("{numbers}", json.dumps(numbers)).replace("{reviews}", lines)
    res = http(f"{GROK_URL}/chat/completions", {"Authorization": f"Bearer {grok_key}"},
               {"model": GROK_MODEL, "messages": [{"role": "user", "content": prompt}],
                "response_format": {"type": "json_object"}}, timeout=600)
    summary = json.loads(res["choices"][0]["message"]["content"])
    for r in R:
        r.pop("time", None)
    return {"place": place, "numbers": numbers, "summary": summary, "reviews": R,
            "generated": datetime.now().isoformat(timespec="seconds")}


def demo():
    """Self-check: the weighted rating follows model weights, Pangram bills per started 100 words."""
    rs = [{"stars": 5, "jev": {"weight": 0.0}}, {"stars": 1, "jev": {"weight": 1.0}}]
    assert weighted(rs) == 1.0 and weighted(rs[:1]) is None and mean_stars(rs) == 3.0
    assert pangram_units([{"text": "w " * 101}, {"text": "short"}]) == 2
    assert week({"date": "2026-11-16"}) == "2026-W47" and week({"date": ""}) == "unknown"
    assert set(SIGNALS) < set(QUESTIONS)


if __name__ == "__main__":
    demo()
    print("ok")

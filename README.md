# Review Sieve (real-reviews)

Search for a business; its reviews on Google Maps, Yelp, Tripadvisor and Trustpilot are read and judged by models, and you get an honest rating, the problems to watch for, and every review tagged genuine, generic, empty or suspicious with the reasons. Live at https://reviews.pragnyalabs.com.

| Search | Setup and cost | Audit |
|---|---|---|
| ![Search suggestions](docs/screenshots/search.jpg) | ![Sites and cost before running](docs/screenshots/setup.jpg) | ![Audit result](docs/screenshots/result.jpg) |

No hand-written rules: all judging is done by models. Code moves data and computes averages.

| Stage | Through | Who pays |
|---|---|---|
| Search suggestions, phone and website of the picked business | Google Places API (New) | the server's `GOOGLE_PLACES_API_KEY`, capped per day |
| Matching across sites, reviews, reviewer profiles | treg (Litescrape, Crawl4AI, DataForSEO) | the server's `TREG_TOKEN`, capped per day |
| AI-text detector, optional | Pangram | visitor's key |
| Per-review tag, weight and signals, for every review | Jev (typesafe.ai) | visitor's key |
| Verdict, fair rating, problems, source comparison, from the genuine-tagged reviews only | Grok | visitor's key |

Jev is the cheap filter and Grok the expensive reader: Grok is sent only the reviews Jev tags `genuine_detailed` or `genuine_brief`, plus counts of the rest. Reviews tagged generic, empty or suspicious cost no Grok tokens; they stay viewable on the page through the tag filters.

Visitors see the cost before running. Their keys are used for one run, held in memory only, never logged or stored.

## Files

- `sources.py` the four review sites behind one shape: search, match, fetch, reviewer history. Endpoints and limits are constants at the top.
- `pipeline.py` Jev questions, Grok prompt, Pangram, prices for the estimate.
- `server.py` stdlib web server, in-memory jobs, disk cache and saved audits in `data/`.
- `static/index.html` the whole page. `APP_NAME`, tag labels and signal names are constants at the top of the script.
- `deploy/` systemd unit, nginx site, and `set-token.sh`; `deploy.sh` copies code and restarts.

## Run locally

```bash
uv run python server.py            # http://127.0.0.1:8040
```

Locally the fetch uses the signed-in `treg` CLI's token.

## Deploy

```bash
./deploy.sh
```

```bash
./deploy/set-token.sh
```

The second script asks for a treg token with hidden input and writes it to `~/apps/real-reviews/.env` on the server. `GOOGLE_PLACES_API_KEY` (a Google Cloud key restricted to the Places API (New)) goes in the same file. Optional there: `TREG_DAILY_CALL_CAP` (default 6000 calls, about $1 a day) and `PLACES_DAILY_CALL_CAP` (default 3000 calls).

## Limits and known gaps

- Suggestions come from Google's Places Autocomplete (New), and the picked place's phone and website from Place Details, when `GOOGLE_PLACES_API_KEY` is set (capped by `PLACES_DAILY_CALL_CAP`, default 3000 calls a day). "Near" is added to the typed text. Without the key, or past the cap, suggestions fall back to treg's Google Maps keyword search, which does not complete partial words.
- The setup page opens as soon as the Google listing is known; Yelp, Tripadvisor and Trustpilot rows show a spinner and fill in as each answers.

- Up to 500 reviews per site by default (visitor can pick 100, 200, 500 or as many as possible), 1,500 in total; reviewer histories for up to 120 Google reviewers.
- Fetched reviews and reviewer profiles are reused for 7 days. The last audit of each business is saved and shareable as `/?place=<id>`.
- A Yelp listing is selected automatically only when its phone number equals the Google listing's. Tripadvisor and Trustpilot listings are offered for the visitor to tick. Trustpilot reviews are company-wide, not per branch.
- Yelp's search provider fails at times; the page then says Yelp is not offered. A pasted Yelp link cannot be used: the reviews API needs Yelp's internal business id.
- Only Google exposes a reviewer's other reviews; other sites link out to the profile.
- "Near" is typed by the visitor (remembered in the browser); there is no IP-based location.

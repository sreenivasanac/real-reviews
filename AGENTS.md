# Review Sieve (real-reviews): notes for coding agents and reviewers

Search for a business; its reviews on Google Maps, Yelp, Tripadvisor and Trustpilot are fetched, each is tagged by a model, and a second model writes the verdict from the genuine ones.

## Where things are not obvious

- `pipeline.py` holds the prices behind the cost estimate, beside the Jev questions and the Grok prompt.
- Tag labels, signal names and `APP_NAME` are constants at the top of the script in `static/index.html`, which is the whole page.

## Commands

```bash
uv run python server.py    # http://127.0.0.1:8040
```

There is no test suite. Check a change by running the server and an audit in a browser.

## Rules to hold in review

- All judging is done by models. No regular expressions, keyword lists or hand-set heuristics decide whether a review is genuine; code only moves data and computes averages.
- Visitors' keys are used for one run, held in memory only, and never logged, cached or written to `data/`.
- The server's own paid calls stay under the daily caps (`TREG_DAILY_CALL_CAP`, `PLACES_DAILY_CALL_CAP`); a new paid call counts against a cap.
- The cheap model filters before the costly one: only reviews tagged genuine are sent to Grok.
- The visitor sees the cost before a run; a change to what a run fetches or calls updates the estimate in `pipeline.py`.
- No web framework and no new dependency without a reason stated in the change. Endpoints, limits and labels stay as constants at the top of their file.
- `.env` and `data/` are never committed.

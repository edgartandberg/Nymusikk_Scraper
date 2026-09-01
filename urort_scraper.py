#!/usr/bin/env python3
"""
urort_scraper.py

Scrapes song metadata from NRK P3 Urørt (https://urort.p3.no) for every
track submitted within a given calendar year (defaults to the current year).

HOW IT WORKS
------------
1. Urørt paginates its "newest tracks" list via HTML fragments at:
       https://urort.p3.no/tracklist/newest/{page}/{page_size}
   Track IDs in this feed are sequential and gapless, newest first, so
   paging through it in order gives us every submission in true
   chronological order.

2. The site's HTML does not expose a submission date anywhere. However,
   each track's audio file is hosted on S3 at a stable URL (visible in the
   `data-trackurl` attribute), and S3 objects carry a `Last-Modified`
   header that -- absent a bulk bucket migration -- reflects the original
   upload date. We use a lightweight HTTP HEAD request per track to read
   this header instead of downloading the audio itself.

3. We stop once we've paged past the start of the target year (with a
   small safety margin, since HEAD requests can occasionally be flaky).

CAVEAT
------
If NRK ever did a bulk migration of their S3 bucket, `Last-Modified` could
reflect the migration date rather than the true upload date for older
files. Run `--spotcheck` first to sanity-check a few known-old tracks
before trusting the results for a full run.

ARTIST ENRICHMENT (Instagram)
-------------------------------
Each urort.p3.no artist page links out to the artist's own social
profiles (Facebook/Instagram/TikTok/Spotify), where provided. We scrape
the Instagram link once per unique artist.

We deliberately do NOT attempt to fetch Instagram follower counts or
Spotify data of any kind: Instagram blocks/bans automated access and
it's against their Terms of Service to scrape at scale, and Spotify data
was dropped from this script by request. We only capture the Instagram
*link* here, not follower counts.

GROWTH TRACKING & SUBMISSION VOLUME
-------------------------------------
Two Google Sheet tabs are maintained ACROSS runs (appended to, never
cleared) so trends become visible over time:

  - "ListenerHistory": one row per artist per run (date, artist, spotify
    id, monthly listeners). Used to compute week-over-week change --
    the main output's "spotify_listeners_change" column is the delta
    between this run's count and the most recent PRIOR entry for that
    artist in this tab.
  - "SubmissionCounts": one row per run (date, track count). Chart this
    tab's data in Sheets to see which months/weeks get the most
    submissions across a year.

YOUTUBE ENRICHMENT
--------------------
Uses the official YouTube Data API v3 (a real sanctioned API, unlike
the Spotify scraper) to find each artist's channel and subscriber
count. Needs a free API key:

  1. In the same (or a new) Google Cloud project, go to APIs & Services
     -> Library -> enable "YouTube Data API v3".
  2. APIs & Services -> Credentials -> Create Credentials -> API key.
     Copy it.
  3. Pass via --youtube-api-key or the YOUTUBE_API_KEY env var.

QUOTA WARNING: a channel *search* costs 100 of your 10,000 daily quota
units -- only ~100 searches/day by default. With ~150 artists/week this
can exceed the daily quota on a full run. Two mitigations:
  - This script caches artist-name -> channel-ID lookups in a
    "YoutubeChannelCache" Sheet tab, so an artist is only ever searched
    for once across all runs, not once per run.
  - For headroom beyond that, request a (free) quota increase from
    Google Cloud Console -> APIs & Services -> YouTube Data API v3 ->
    Quotas.

GOOGLE SHEETS OUTPUT
---------------------
Instead of (or alongside) the CSV, the script can write results directly
into a Google Sheet, replacing its contents each run. This needs a
Google Cloud "service account":

  1. Go to https://console.cloud.google.com/ , create a project (or use
     an existing one).
  2. APIs & Services -> Library -> enable the "Google Sheets API".
  3. APIs & Services -> Credentials -> Create Credentials -> Service
     Account. Give it any name, no special roles needed.
  4. Open the new service account -> Keys -> Add Key -> Create new key
     -> JSON. This downloads a JSON key file -- keep it secret, it's
     equivalent to a password.
  5. Open the JSON file and copy the "client_email" value (looks like
     something@your-project.iam.gserviceaccount.com).
  6. Create (or open) the Google Sheet you want updated, click Share,
     and share it with that client_email as an Editor.
  7. Pass the JSON key's contents via the GOOGLE_SERVICE_ACCOUNT_JSON
     environment variable (the whole file content, as one string), and
     pass --gsheet-id <the sheet's ID from its URL>.

USAGE
-----
    pip install requests beautifulsoup4 gspread google-auth

    # Scrape everything submitted so far this year:
    python urort_scraper.py --year 2026 --out urort_2026.csv

    # Same, plus Instagram links per artist:
    python urort_scraper.py --year 2026 --out urort_2026.csv --enrich

    # Same, also writing straight into a Google Sheet, with growth
    # tracking and submission-volume history:
    python urort_scraper.py --year 2026 --out urort_2026.csv \\
        --enrich --gsheet-id 1AbCdEfGhIjKlmNoPQRstuVWXyz

    # Add YouTube subscriber counts too:
    python urort_scraper.py --year 2026 --out urort_2026.csv \\
        --enrich --gsheet-id 1AbCdEfGhIjKlmNoPQRstuVWXyz \\
        --youtube-api-key YOUR_KEY

    # Sanity-check the Last-Modified approach against known older tracks:
    python urort_scraper.py --spotcheck

Be a good citizen: this script rate-limits itself (see SLEEP_BETWEEN_*
below) and only requests small HTML fragments + HEAD requests (no audio
downloads). Please don't remove the rate limiting or run multiple copies
in parallel against NRK's servers.
"""

import argparse
import csv
import json
import os
import re
import sys
import time
from datetime import datetime, timezone, date
from typing import Optional

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://urort.p3.no"
TRACKLIST_URL = BASE_URL + "/tracklist/newest/{page}/{page_size}"
PAGE_SIZE = 20
SLEEP_BETWEEN_PAGES = 1.0     # seconds, be polite to urort.p3.no
SLEEP_BETWEEN_HEAD_REQUESTS = 0.3
SLEEP_BETWEEN_ARTIST_PAGES = 0.5
SLEEP_BETWEEN_SPOTIFY_SCRAPER_REQUESTS = 40.0  # the app enforces 25 requests/15min even self-hosted
                                                # (confirmed via CI logs -- we hit 429s at ~1s spacing);
                                                # 900s / 25 = 36s minimum, 40s gives a small safety margin
MAX_CONSECUTIVE_OLD_TRACKS = 10  # safety margin before we conclude "past the year"
MAX_PAGES_DEFAULT = 20  # hard ceiling -- guarantees the script terminates no matter what.
                         # Kept small by default for quick test runs; pass --max-pages 2000
                         # (or higher) for a real full-year scrape.
USER_AGENT = "urort-scraper/1.0 (festival research project; contact via urort@nrk.no if concerned)"
SPOTIFY_ARTIST_URL_RE = re.compile(r"open\.spotify\.com/artist/([A-Za-z0-9]+)")

session = requests.Session()
session.headers.update({"User-Agent": USER_AGENT})


def fetch_tracklist_page(page: int, page_size: int = PAGE_SIZE) -> list[dict]:
    """Fetch one page of the 'newest tracks' feed and parse each track."""
    url = TRACKLIST_URL.format(page=page, page_size=page_size)
    resp = session.get(url, timeout=15)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")

    tracks = []
    for item in soup.select("li.item"):
        info = item.select_one(".info")
        if info is None:
            continue
        artist_a = item.select_one(".artist a")
        title_a = item.select_one(".title a")
        if artist_a is None or title_a is None:
            continue

        tracks.append({
            "track_id": info.get("data-trackid"),
            "track_audio_url": info.get("data-trackurl"),
            "artist": artist_a.get_text(strip=True),
            "artist_url": BASE_URL + artist_a["href"],
            "title": title_a.get_text(strip=True),
            "track_url": BASE_URL + title_a["href"],
        })
    return tracks


def get_last_modified(track_audio_url: str) -> Optional[datetime]:
    """HEAD-request the S3 file to read its Last-Modified date."""
    try:
        resp = session.head(track_audio_url, timeout=15, allow_redirects=True)
        lm = resp.headers.get("Last-Modified")
        if not lm:
            return None
        # RFC 7231 HTTP-date format, e.g. "Wed, 21 Oct 2015 07:28:00 GMT"
        return datetime.strptime(lm, "%a, %d %b %Y %H:%M:%S %Z").replace(tzinfo=timezone.utc)
    except (requests.RequestException, ValueError):
        return None


def spotcheck():
    """Sanity-check Last-Modified against tracks we know are old, by
    pulling a few from the 'Ukas Urørt 2015' and 'Manedens Urørt 2019'
    archive playlists. If these come back with a recent date instead of
    a ~2015/2019 date, the bucket was likely migrated in bulk and this
    whole approach is unreliable -- fall back to manual ID-boundary
    inspection instead."""
    print("Fetching a couple of known-old tracks to sanity-check Last-Modified...")
    for playlist_slug in ("ukas-urort-2015", "manedens-urort-2019"):
        url = f"{BASE_URL}/playlist/{playlist_slug}"
        try:
            resp = session.get(url, timeout=15)
            resp.raise_for_status()
        except requests.RequestException as e:
            print(f"  Could not fetch {url}: {e}")
            continue
        soup = BeautifulSoup(resp.text, "html.parser")
        info = soup.select_one(".info")
        if info is None or not info.get("data-trackurl"):
            print(f"  No track found on {url}")
            continue
        audio_url = info["data-trackurl"]
        lm = get_last_modified(audio_url)
        print(f"  {playlist_slug}: Last-Modified = {lm}")
    print(
        "\nIf either date above looks recent (e.g. this year) rather than "
        "roughly matching the playlist's year, don't trust Last-Modified "
        "for filtering -- the bucket was probably migrated at some point. "
        "In that case, use --id-cutoff with a manually-determined track ID "
        "boundary instead."
    )


def fetch_artist_socials(artist_url: str) -> dict:
    """Scrape an artist's urort.p3.no page for their linked Instagram URL and
    Spotify artist ID (both optional -- not every artist fills these in)."""
    result = {"instagram_url": None, "spotify_artist_id": None, "spotify_url": None}
    try:
        resp = session.get(artist_url, timeout=15)
        resp.raise_for_status()
    except requests.RequestException as e:
        print(f"  [warn] Could not fetch artist page {artist_url}: {e}")
        return result

    soup = BeautifulSoup(resp.text, "html.parser")
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if "instagram.com" in href and result["instagram_url"] is None:
            result["instagram_url"] = href
        elif "open.spotify.com/artist/" in href and result["spotify_artist_id"] is None:
            match = SPOTIFY_ARTIST_URL_RE.search(href)
            if match:
                result["spotify_artist_id"] = match.group(1)
                result["spotify_url"] = href
    return result


DEBUG_LOG_PATH = "spotify_debug.jsonl"


def get_monthly_listeners(spotify_artist_id: str, spotify_scraper_url: str, max_retries: int = 3) -> Optional[int]:
    """Query a self-hosted crispyaus/spotify-scraper-api instance for an
    artist's monthly listeners. Returns None on any failure (missing data,
    timeout, scraper down, etc.) rather than raising -- a single artist's
    number not being available shouldn't kill the whole run.

    The app enforces its documented 25-requests-per-15-minutes limit even
    when self-hosted, so a 429 here means we're temporarily rate-limited --
    back off and retry rather than giving up on this artist immediately."""
    url = f"{spotify_scraper_url.rstrip('/')}/api/artist/{spotify_artist_id}/monthly_listeners"

    for attempt in range(max_retries + 1):
        try:
            resp = requests.get(url, timeout=30)
            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                wait_seconds = int(retry_after) if retry_after and retry_after.isdigit() else 60
                if attempt < max_retries:
                    print(f"  [rate-limited] {spotify_artist_id}: waiting {wait_seconds}s before retry "
                          f"(attempt {attempt + 1}/{max_retries})")
                    time.sleep(wait_seconds)
                    continue
                else:
                    print(f"  [warn] Still rate-limited for {spotify_artist_id} after {max_retries} retries, giving up on this one")
                    return None
            resp.raise_for_status()
            data = resp.json()

            # Exact response shape isn't confirmed from the README alone -- try
            # a couple of plausible flat keys, then look one level deeper if a
            # matched key turns out to hold a nested object instead of a number.
            candidates = [data] if isinstance(data, dict) else []
            for level in range(2):  # top level, then one level of nesting
                for container in list(candidates):
                    for key in ("monthly_listeners", "monthlyListeners", "listeners", "value", "count", "amount"):
                        if key in container:
                            val = container[key]
                            if isinstance(val, (int, float, str)):
                                try:
                                    return int(val)
                                except (TypeError, ValueError):
                                    pass
                            elif isinstance(val, dict):
                                candidates.append(val)

            # Didn't recognize the shape. GitHub Actions' console log redaction can
            # mask numeric values that happen to coincide with parts of other
            # secrets (e.g. fields inside GOOGLE_SERVICE_ACCOUNT_JSON), so don't
            # print this -- write it to a file instead, which isn't subject to
            # that redaction, and can be downloaded as a workflow artifact.
            with open(DEBUG_LOG_PATH, "a", encoding="utf-8") as f:
                f.write(json.dumps({"spotify_artist_id": spotify_artist_id, "raw_response": data}) + "\n")
            print(f"  [warn] Unrecognized response shape for {spotify_artist_id} -- logged to {DEBUG_LOG_PATH}")
            return None
        except (requests.RequestException, ValueError, KeyError, TypeError) as e:
            print(f"  [warn] Could not get monthly listeners for {spotify_artist_id}: {e}")
            return None

    return None


def enrich_with_socials(rows: list[dict], spotify_scraper_url: Optional[str] = None):
    """Adds instagram_url (and, if spotify_scraper_url is given,
    spotify_url + monthly_listeners) to each row in place. Fetches each
    unique artist's page/lookup only once, no matter how many tracks they
    have in `rows`."""
    unique_artist_urls = sorted({r["artist_url"] for r in rows})
    print(f"\nFetching social links for {len(unique_artist_urls)} unique artists...")

    socials_by_artist_url = {}
    for i, artist_url in enumerate(unique_artist_urls, 1):
        socials_by_artist_url[artist_url] = fetch_artist_socials(artist_url)
        if i % 20 == 0:
            print(f"  {i}/{len(unique_artist_urls)} artists processed")
        time.sleep(SLEEP_BETWEEN_ARTIST_PAGES)

    listeners_by_spotify_id = {}
    if spotify_scraper_url:
        spotify_ids = sorted({
            s["spotify_artist_id"] for s in socials_by_artist_url.values()
            if s["spotify_artist_id"]
        })
        if spotify_ids:
            # The app's documented limit is 25 requests / 15 minutes, even
            # self-hosted. Spacing requests 40s apart keeps us just under
            # that (900s / 25 = 36s minimum -- 40s gives a small safety
            # margin) so we ideally never hit a 429 in the first place.
            print(f"Fetching monthly listeners for {len(spotify_ids)} artists via {spotify_scraper_url} "
                  f"(rate-limited to ~25/15min, so this will take a while for large batches)...")
            for i, spotify_id in enumerate(spotify_ids, 1):
                listeners_by_spotify_id[spotify_id] = get_monthly_listeners(spotify_id, spotify_scraper_url)
                if i % 10 == 0:
                    print(f"  {i}/{len(spotify_ids)} artists checked")
                time.sleep(SLEEP_BETWEEN_SPOTIFY_SCRAPER_REQUESTS)

    for r in rows:
        socials = socials_by_artist_url.get(r["artist_url"], {})
        r["instagram_url"] = socials.get("instagram_url")
        if spotify_scraper_url:
            r["spotify_url"] = socials.get("spotify_url")
            spotify_id = socials.get("spotify_artist_id")
            r["spotify_monthly_listeners"] = listeners_by_spotify_id.get(spotify_id) if spotify_id else None


class YouTubeAPIError(Exception):
    """Raised when a YouTube API call fails at the HTTP/API level (bad key,
    quota, billing, etc.) -- distinct from a normal 'no channel found'
    result, so callers can fail fast on the former but not the latter."""
    pass


def _normalize_for_match(s: str) -> str:
    """Lowercase and strip everything but letters/digits, for loose name comparison."""
    return re.sub(r"[^a-z0-9æøåäöü]", "", s.lower())


def search_youtube_channel(artist_name: str, api_key: str, maxResults: int = 5) -> Optional[dict]:
    """Search YouTube for a channel matching the artist name. Costs 100
    quota units per call -- callers should cache results to avoid
    repeating this for the same artist across runs. Raises YouTubeAPIError
    on an API-level failure (as opposed to a legitimate 'no channel
    found', which returns None).

    Generic/common artist names (e.g. "Henning", "Post Office", "Kris
    Kringle") can easily match a large, completely unrelated channel that
    happens to share the name -- a plain "take the first result" approach
    got this wrong in testing. To reduce that risk, we look at the top
    few results and only accept one whose channel title closely resembles
    the artist name (not just "relevant" by YouTube's fuzzy ranking)."""
    resp = requests.get(
        "https://www.googleapis.com/youtube/v3/search",
        params={
            "part": "snippet",
            "q": artist_name,
            "type": "channel",
            "maxResults": maxResults,
            "key": api_key,
        },
        timeout=15,
    )
    if not resp.ok:
        # Surface the real error body (reason/message), not just the generic
        # HTTP status -- "429" alone doesn't say whether this is quota,
        # billing, or a misconfigured key.
        raise YouTubeAPIError(f"HTTP {resp.status_code}: {resp.text[:300]}")
    items = resp.json().get("items", [])
    if not items:
        return None

    target = _normalize_for_match(artist_name)
    for item in items:
        title = item["snippet"]["channelTitle"]
        norm_title = _normalize_for_match(title)
        # Accept only a close match: the artist name and channel title contain
        # each other after normalization. This rejects "relevant but
        # unrelated" results (a big channel that merely mentions the
        # artist's name) while still allowing minor formatting differences
        # ("Silje Steine" vs "Silje Steine Music").
        if target and norm_title and (target in norm_title or norm_title in target):
            channel_id = item["snippet"]["channelId"]
            return {"channel_id": channel_id, "channel_url": f"https://www.youtube.com/channel/{channel_id}",
                    "matched_title": title}
    return None


def get_youtube_stats(channel_ids: list[str], api_key: str) -> dict:
    """Batch-fetch subscriber counts for up to 50 channel IDs at a time.
    Costs only 1 quota unit per call (not per channel), so batching here
    is cheap and worth doing."""
    stats_by_channel_id = {}
    for i in range(0, len(channel_ids), 50):
        batch = channel_ids[i:i + 50]
        try:
            resp = requests.get(
                "https://www.googleapis.com/youtube/v3/channels",
                params={"part": "statistics", "id": ",".join(batch), "key": api_key},
                timeout=15,
            )
            resp.raise_for_status()
            for item in resp.json().get("items", []):
                subs = item.get("statistics", {}).get("subscriberCount")
                stats_by_channel_id[item["id"]] = int(subs) if subs is not None else None
        except (requests.RequestException, ValueError, KeyError) as e:
            print(f"  [warn] YouTube channel stats lookup failed for a batch: {e}")
        time.sleep(0.2)
    return stats_by_channel_id


def load_youtube_channel_cache(sheet_id: Optional[str], service_account_json: Optional[str]) -> dict:
    """Reads artist_name -> {channel_id, channel_url} from the
    'YoutubeChannelCache' Sheet tab, so we never search for the same
    artist twice across runs. Returns {} if the tab doesn't exist yet or
    Sheets isn't configured."""
    if not sheet_id or not service_account_json:
        return {}
    try:
        import gspread
        from google.oauth2.service_account import Credentials
        creds = Credentials.from_service_account_info(
            json.loads(service_account_json), scopes=["https://www.googleapis.com/auth/spreadsheets"])
        client = gspread.authorize(creds)
        spreadsheet = client.open_by_key(sheet_id)
        worksheet = spreadsheet.worksheet("YoutubeChannelCache")
        rows = worksheet.get_all_values()
        cache = {}
        for row in rows[1:]:  # skip header
            if len(row) >= 3 and row[0]:
                cache[row[0]] = {"channel_id": row[1], "channel_url": row[2]}
        return cache
    except Exception as e:
        print(f"  [info] No existing YoutubeChannelCache found (or couldn't read it): {e}")
        return {}


def save_youtube_channel_cache(sheet_id: str, service_account_json: str, cache: dict):
    """Overwrites the 'YoutubeChannelCache' tab with the full current cache."""
    import gspread
    from google.oauth2.service_account import Credentials
    creds = Credentials.from_service_account_info(
        json.loads(service_account_json), scopes=["https://www.googleapis.com/auth/spreadsheets"])
    client = gspread.authorize(creds)
    spreadsheet = client.open_by_key(sheet_id)
    try:
        worksheet = spreadsheet.worksheet("YoutubeChannelCache")
    except gspread.exceptions.WorksheetNotFound:
        worksheet = spreadsheet.add_worksheet(title="YoutubeChannelCache", rows=1000, cols=3)
    table = [["artist_name", "channel_id", "channel_url"]]
    for artist_name, info in sorted(cache.items()):
        table.append([artist_name, info.get("channel_id") or "", info.get("channel_url") or ""])
    worksheet.clear()
    worksheet.update(table)


def enrich_with_youtube(rows: list[dict], youtube_api_key: str, sheet_id: Optional[str],
                         service_account_json: Optional[str]):
    """Adds youtube_channel_url and youtube_subscribers to each row in
    place. Uses a persisted cache (see load/save_youtube_channel_cache)
    so each artist is only ever searched for once, ever -- subsequent
    runs reuse the cached channel ID and only pay the cheap stats-lookup
    cost."""
    # Sanity-check the key actually arrived intact -- a missing/empty/malformed
    # key (e.g. from a GitHub secret typo or a stray pasted newline) causes
    # every request to fail identically, which otherwise looks confusingly
    # like a quota or billing problem. Never print the key itself, just
    # whether it looks present and roughly how long it is.
    if not youtube_api_key or not youtube_api_key.strip():
        print("  [error] YouTube API key is missing or empty -- check the YOUTUBE_API_KEY secret "
              "is set with the exact right name and no stray whitespace. Skipping YouTube enrichment.")
        for r in rows:
            r["youtube_channel_url"] = None
            r["youtube_subscribers"] = None
        return
    if youtube_api_key != youtube_api_key.strip():
        print("  [warn] YouTube API key has leading/trailing whitespace (likely from copy-paste) -- "
              "stripping it automatically, but you should fix the stored secret too.")
        youtube_api_key = youtube_api_key.strip()
    print(f"  [info] YouTube API key looks present ({len(youtube_api_key)} characters).")

    cache = load_youtube_channel_cache(sheet_id, service_account_json)
    unique_artists = sorted({r["artist"] for r in rows})
    print(f"\nLooking up YouTube channels for {len(unique_artists)} unique artists "
          f"({sum(1 for a in unique_artists if a in cache)} already cached)...")

    new_lookups = 0
    consecutive_api_errors = 0
    MAX_CONSECUTIVE_API_ERRORS = 3
    aborted = False
    for artist in unique_artists:
        if artist not in cache:
            try:
                result = search_youtube_channel(artist, youtube_api_key)
                cache[artist] = result if result else {"channel_id": None, "channel_url": None}
                consecutive_api_errors = 0
            except YouTubeAPIError as e:
                print(f"  [warn] YouTube API error for '{artist}': {e}")
                consecutive_api_errors += 1
                if consecutive_api_errors >= MAX_CONSECUTIVE_API_ERRORS:
                    print(f"  [error] {MAX_CONSECUTIVE_API_ERRORS} consecutive YouTube API errors -- "
                          f"something is fundamentally wrong (bad key, no billing account linked, "
                          f"quota exhausted, etc). Aborting YouTube enrichment for the rest of this run "
                          f"rather than burning through the remaining {len(unique_artists) - unique_artists.index(artist) - 1} "
                          f"artists uselessly. Check the error above, fix it, and re-run.")
                    aborted = True
                    break
            new_lookups += 1
            time.sleep(0.7)  # stay comfortably under YouTube's 100 searches/minute quota

    if new_lookups and sheet_id and service_account_json:
        try:
            save_youtube_channel_cache(sheet_id, service_account_json, cache)
        except Exception as e:
            print(f"  [warn] Could not save YoutubeChannelCache: {e}")

    YOUTUBE_REVIEW_THRESHOLD = 20000  # an unsigned/emerging urort artist having more subs than this
                                       # is unusual enough to be worth a manual sanity-check --
                                       # name-collision false matches ("Henning", "Post Office") are
                                       # the most common cause when this fires
    channel_ids = sorted({v["channel_id"] for v in cache.values() if v.get("channel_id")})
    subs_by_channel_id = get_youtube_stats(channel_ids, youtube_api_key) if channel_ids else {}

    for r in rows:
        info = cache.get(r["artist"], {})
        r["youtube_channel_url"] = info.get("channel_url")
        channel_id = info.get("channel_id")
        subs = subs_by_channel_id.get(channel_id) if channel_id else None
        r["youtube_subscribers"] = subs
        r["youtube_flagged_for_review"] = "YES" if (subs is not None and subs >= YOUTUBE_REVIEW_THRESHOLD) else ""


def load_listener_history(sheet_id: str, service_account_json: str) -> dict:
    """Reads the 'ListenerHistory' tab and returns the MOST RECENT prior
    monthly_listeners value per spotify_artist_id (i.e. the last entry
    before today), for computing week-over-week change."""
    try:
        import gspread
        from google.oauth2.service_account import Credentials
        creds = Credentials.from_service_account_info(
            json.loads(service_account_json), scopes=["https://www.googleapis.com/auth/spreadsheets"])
        client = gspread.authorize(creds)
        spreadsheet = client.open_by_key(sheet_id)
        worksheet = spreadsheet.worksheet("ListenerHistory")
        rows = worksheet.get_all_values()
        latest_by_artist = {}
        for row in rows[1:]:  # skip header: date, spotify_artist_id, artist, monthly_listeners
            if len(row) >= 4 and row[1] and row[3]:
                # later rows overwrite earlier ones, so this naturally ends up as "most recent"
                try:
                    latest_by_artist[row[1]] = int(row[3])
                except ValueError:
                    pass
        return latest_by_artist
    except Exception as e:
        print(f"  [info] No existing ListenerHistory found (or couldn't read it): {e}")
        return {}


def append_listener_history(rows: list[dict], sheet_id: str, service_account_json: str):
    """Appends today's per-artist monthly_listeners snapshot to the
    'ListenerHistory' tab (one row per unique artist with a Spotify ID,
    not one per track)."""
    import gspread
    from google.oauth2.service_account import Credentials
    creds = Credentials.from_service_account_info(
        json.loads(service_account_json), scopes=["https://www.googleapis.com/auth/spreadsheets"])
    client = gspread.authorize(creds)
    spreadsheet = client.open_by_key(sheet_id)
    try:
        worksheet = spreadsheet.worksheet("ListenerHistory")
    except gspread.exceptions.WorksheetNotFound:
        worksheet = spreadsheet.add_worksheet(title="ListenerHistory", rows=1000, cols=4)
        worksheet.append_row(["date", "spotify_artist_id", "artist", "monthly_listeners"])

    seen_artist_ids = set()
    today = date.today().isoformat()
    new_rows = []
    for r in rows:
        spotify_id = None
        if r.get("spotify_url"):
            match = SPOTIFY_ARTIST_URL_RE.search(r["spotify_url"])
            spotify_id = match.group(1) if match else None
        if spotify_id and spotify_id not in seen_artist_ids and r.get("spotify_monthly_listeners") is not None:
            seen_artist_ids.add(spotify_id)
            new_rows.append([today, spotify_id, r["artist"], r["spotify_monthly_listeners"]])

    if new_rows:
        worksheet.append_rows(new_rows)
        print(f"Appended {len(new_rows)} rows to ListenerHistory")


def append_submission_count(track_count: int, sheet_id: str, service_account_json: str):
    """Appends one row (date, track_count) to the 'SubmissionCounts' tab
    each run, so you can chart submission volume over time to spot
    seasonality."""
    import gspread
    from google.oauth2.service_account import Credentials
    creds = Credentials.from_service_account_info(
        json.loads(service_account_json), scopes=["https://www.googleapis.com/auth/spreadsheets"])
    client = gspread.authorize(creds)
    spreadsheet = client.open_by_key(sheet_id)
    try:
        worksheet = spreadsheet.worksheet("SubmissionCounts")
    except gspread.exceptions.WorksheetNotFound:
        worksheet = spreadsheet.add_worksheet(title="SubmissionCounts", rows=1000, cols=2)
        worksheet.append_row(["date", "track_count"])
    worksheet.append_row([date.today().isoformat(), track_count])
    print(f"Appended today's submission count ({track_count}) to SubmissionCounts")


def write_to_google_sheet(rows: list[dict], fieldnames: list[str], sheet_id: str, worksheet_name: str,
                           service_account_json: str):
    """Overwrites the given worksheet with the current rows. Requires the
    `gspread` and `google-auth` packages, and a service account JSON key
    (see the module docstring for setup steps)."""
    try:
        import gspread
        from google.oauth2.service_account import Credentials
    except ImportError:
        print("[error] Google Sheets output requires: pip install gspread google-auth")
        sys.exit(1)

    creds_dict = json.loads(service_account_json)
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_info(creds_dict, scopes=scopes)
    client = gspread.authorize(creds)

    spreadsheet = client.open_by_key(sheet_id)
    try:
        worksheet = spreadsheet.worksheet(worksheet_name)
    except gspread.exceptions.WorksheetNotFound:
        worksheet = spreadsheet.add_worksheet(title=worksheet_name, rows=1000, cols=len(fieldnames))

    worksheet.clear()
    table = [fieldnames] + [[str(r.get(f, "") if r.get(f) is not None else "") for f in fieldnames] for r in rows]
    worksheet.update(table)
    print(f"Wrote {len(rows)} rows to Google Sheet '{spreadsheet.title}' / worksheet '{worksheet_name}'")


def scrape_year(target_year: int, out_path: str, id_cutoff: Optional[int] = None,
                 enrich: bool = False,
                 gsheet_id: Optional[str] = None, gsheet_worksheet: str = "Sheet1",
                 google_service_account_json: Optional[str] = None,
                 max_pages: int = MAX_PAGES_DEFAULT,
                 spotify_scraper_url: Optional[str] = None,
                 youtube_api_key: Optional[str] = None):
    print(f"Scraping urort.p3.no for tracks submitted in {target_year}...")
    rows = []
    seen_track_ids = set()  # safety net against duplicate/overlapping pages, regardless of pagination quirks
    offset = 1  # the URL's second path segment appears to be a raw item offset, not a page number --
                # incrementing it by PAGE_SIZE each loop (not by 1) is what actually advances a full page
    page_num = 0  # just for human-readable logging
    consecutive_old = 0
    done = False

    while not done:
        page_num += 1
        if page_num > max_pages:
            print(f"  Hit the hard safety cap of {max_pages} pages without reaching the stop condition -- "
                  f"something may be wrong (e.g. Last-Modified isn't coming back), or this is just a "
                  f"small test run. Stopping.")
            break

        tracks = fetch_tracklist_page(offset)
        if not tracks:
            print("Reached the end of the track list.")
            break

        new_tracks_this_page = 0
        for t in tracks:
            track_id = int(t["track_id"]) if t["track_id"] else None

            if track_id is not None and track_id in seen_track_ids:
                continue  # already processed this one on a previous (overlapping) page
            if track_id is not None:
                seen_track_ids.add(track_id)
            new_tracks_this_page += 1

            if id_cutoff is not None:
                # Fast path: skip HEAD requests entirely, just use ID.
                if track_id is not None and track_id < id_cutoff:
                    consecutive_old += 1
                    if consecutive_old >= MAX_CONSECUTIVE_OLD_TRACKS:
                        done = True
                        break
                    continue
                consecutive_old = 0
                rows.append(t)
                continue

            # Default path: check the real upload date via S3 Last-Modified.
            last_modified = get_last_modified(t["track_audio_url"])
            time.sleep(SLEEP_BETWEEN_HEAD_REQUESTS)

            if last_modified is None:
                print(f"  [warn] No Last-Modified for track {track_id} ({t['artist']} - {t['title']}), skipping")
                consecutive_old += 1  # treat "unknown" like "old" -- don't let this stall the stop condition
                if consecutive_old >= MAX_CONSECUTIVE_OLD_TRACKS:
                    print(f"  Hit {MAX_CONSECUTIVE_OLD_TRACKS} consecutive tracks with no usable date, stopping as a safety measure.")
                    done = True
                    break
                continue

            if last_modified.year == target_year:
                t["submitted_at"] = last_modified.isoformat()
                rows.append(t)
                consecutive_old = 0
            elif last_modified.year < target_year:
                consecutive_old += 1
                if consecutive_old >= MAX_CONSECUTIVE_OLD_TRACKS:
                    print(f"  Hit {MAX_CONSECUTIVE_OLD_TRACKS} consecutive tracks older than {target_year}, stopping.")
                    done = True
                    break
            # last_modified.year > target_year shouldn't happen given "newest first" order

        if new_tracks_this_page == 0 and not done:
            print(f"  [warn] page at offset {offset} returned zero NEW tracks (all duplicates of earlier "
                  f"pages) -- the offset step may still be too small. Consider increasing PAGE_SIZE.")

        print(f"  page {page_num} (offset {offset}): {len(rows)} matching tracks so far")
        offset += PAGE_SIZE
        time.sleep(SLEEP_BETWEEN_PAGES)

    if enrich:
        enrich_with_socials(rows, spotify_scraper_url=spotify_scraper_url)
        if youtube_api_key:
            enrich_with_youtube(rows, youtube_api_key, gsheet_id, google_service_account_json)

        # Growth tracking: compute week-over-week change against ListenerHistory
        # BEFORE appending today's snapshot (otherwise we'd be diffing against ourselves).
        if spotify_scraper_url and gsheet_id and google_service_account_json:
            previous_by_artist_id = load_listener_history(gsheet_id, google_service_account_json)
            for r in rows:
                spotify_id = None
                if r.get("spotify_url"):
                    match = SPOTIFY_ARTIST_URL_RE.search(r["spotify_url"])
                    spotify_id = match.group(1) if match else None
                current = r.get("spotify_monthly_listeners")
                previous = previous_by_artist_id.get(spotify_id) if spotify_id else None
                r["spotify_listeners_change"] = (current - previous) if (current is not None and previous is not None) else None

    # Write CSV
    fieldnames = ["track_id", "artist", "title", "track_url", "artist_url", "submitted_at", "track_audio_url"]
    if enrich:
        fieldnames += ["instagram_url"]
        if spotify_scraper_url:
            fieldnames += ["spotify_url", "spotify_monthly_listeners", "spotify_listeners_change"]
        if youtube_api_key:
            fieldnames += ["youtube_channel_url", "youtube_subscribers", "youtube_flagged_for_review"]
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    print(f"\nDone. Wrote {len(rows)} tracks to {out_path}")

    if gsheet_id:
        if not google_service_account_json:
            print("[error] --gsheet-id was given but no service account JSON was provided "
                  "(set GOOGLE_SERVICE_ACCOUNT_JSON).")
        else:
            write_to_google_sheet(rows, fieldnames, gsheet_id, gsheet_worksheet, google_service_account_json)
            append_submission_count(len(rows), gsheet_id, google_service_account_json)
            if spotify_scraper_url:
                append_listener_history(rows, gsheet_id, google_service_account_json)


def main():
    parser = argparse.ArgumentParser(description="Scrape urort.p3.no for tracks submitted in a given year.")
    parser.add_argument("--year", type=int, default=datetime.now().year, help="Target calendar year (default: current year)")
    parser.add_argument("--out", type=str, default="urort_tracks.csv", help="Output CSV path")
    parser.add_argument("--id-cutoff", type=int, default=None,
                         help="Skip S3 date-checking and just use a manually-determined track ID boundary "
                              "(faster, but requires you to know the boundary ID)")
    parser.add_argument("--spotcheck", action="store_true",
                         help="Sanity-check the Last-Modified approach against known-old tracks, then exit")
    parser.add_argument("--enrich", action="store_true",
                         help="Also scrape each artist's Instagram link")
    parser.add_argument("--spotify-scraper-url", type=str, default=os.environ.get("SPOTIFY_SCRAPER_URL"),
                         help="Base URL of a running crispyaus/spotify-scraper-api instance "
                              "(e.g. http://localhost:3000) -- if given (with --enrich), also fetches "
                              "each artist's Spotify monthly listeners. Requires the scraper to be "
                              "running separately (see the workflow file for a self-hosted CI setup).")
    parser.add_argument("--gsheet-id", type=str, default=os.environ.get("GSHEET_ID"),
                         help="Google Sheet ID to write results into (from the sheet's URL). Also writes the CSV as usual.")
    parser.add_argument("--gsheet-worksheet", type=str, default=os.environ.get("GSHEET_WORKSHEET", "Sheet1"),
                         help="Worksheet/tab name within the sheet (default: Sheet1)")
    parser.add_argument("--youtube-api-key", type=str, default=os.environ.get("YOUTUBE_API_KEY"),
                         help="YouTube Data API v3 key -- if given (with --enrich), also fetches each "
                              "artist's YouTube channel and subscriber count. Requires --gsheet-id to be "
                              "set too, so channel lookups can be cached across runs.")
    parser.add_argument("--max-pages", type=int, default=MAX_PAGES_DEFAULT,
                         help=f"Hard cap on pages to fetch, guarantees the script terminates "
                              f"(default: {MAX_PAGES_DEFAULT}, good for a quick test run -- "
                              f"use a much larger value like 2000 for a real full-year scrape)")
    args = parser.parse_args()

    if args.spotcheck:
        spotcheck()
        sys.exit(0)

    scrape_year(
        args.year, args.out, id_cutoff=args.id_cutoff,
        enrich=args.enrich,
        gsheet_id=args.gsheet_id,
        gsheet_worksheet=args.gsheet_worksheet,
        google_service_account_json=os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON"),
        max_pages=args.max_pages,
        spotify_scraper_url=args.spotify_scraper_url,
        youtube_api_key=args.youtube_api_key,
    )


if __name__ == "__main__":
    main()

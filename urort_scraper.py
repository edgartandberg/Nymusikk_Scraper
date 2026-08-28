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

ARTIST ENRICHMENT (Instagram + Spotify followers)
---------------------------------------------------
Each urort.p3.no artist page links out to the artist's own social
profiles (Facebook/Instagram/TikTok/Spotify), where provided. We scrape
those links once per unique artist, then batch-query the official
Spotify Web API for follower counts using the artist's own linked
Spotify ID (not a fuzzy name search, so it's exact).

To enable Spotify follower lookups you need free API credentials:
  1. Go to https://developer.spotify.com/dashboard, log in, "Create app"
  2. Grab the Client ID and Client Secret
  3. Pass them via --spotify-client-id/--spotify-client-secret, or set
     the SPOTIFY_CLIENT_ID / SPOTIFY_CLIENT_SECRET environment variables

We deliberately do NOT attempt to fetch Instagram follower counts or
Spotify monthly listeners: both require scraping pages that aren't
covered by an official API, Instagram in particular blocks/bans
automated access and it's against their Terms of Service to scrape at
scale. We only capture the Instagram *link* here, not follower counts.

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

    # Same, plus Instagram links + Spotify follower counts per artist:
    python urort_scraper.py --year 2026 --out urort_2026.csv \\
        --enrich --spotify-client-id XXXX --spotify-client-secret YYYY

    # Same, also writing straight into a Google Sheet:
    python urort_scraper.py --year 2026 --out urort_2026.csv \\
        --enrich --gsheet-id 1AbCdEfGhIjKlmNoPQRstuVWXyz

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
from datetime import datetime, timezone
from typing import Optional

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://urort.p3.no"
TRACKLIST_URL = BASE_URL + "/tracklist/newest/{page}/{page_size}"
PAGE_SIZE = 20
SLEEP_BETWEEN_PAGES = 1.0     # seconds, be polite to urort.p3.no
SLEEP_BETWEEN_HEAD_REQUESTS = 0.3
SLEEP_BETWEEN_ARTIST_PAGES = 0.5
MAX_CONSECUTIVE_OLD_TRACKS = 10  # safety margin before we conclude "past the year"
USER_AGENT = "urort-scraper/1.0 (festival research project; contact via urort@nrk.no if concerned)"

SPOTIFY_ARTIST_URL_RE = re.compile(r"open\.spotify\.com/artist/([A-Za-z0-9]+)")
INSTAGRAM_URL_RE = re.compile(r"instagram\.com/([A-Za-z0-9_.]+)")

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
    """Scrape an artist's urort.p3.no page for their linked Instagram and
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


def get_spotify_token(client_id: str, client_secret: str) -> str:
    """Client Credentials flow -- app-only auth, no user login needed."""
    resp = requests.post(
        "https://accounts.spotify.com/api/token",
        data={"grant_type": "client_credentials"},
        auth=(client_id, client_secret),
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def get_spotify_followers(spotify_ids: list[str], token: str) -> dict:
    """Batch-fetch follower counts for up to 50 Spotify artist IDs at a time."""
    followers_by_id = {}
    headers = {"Authorization": f"Bearer {token}"}
    for i in range(0, len(spotify_ids), 50):
        batch = spotify_ids[i:i + 50]
        resp = requests.get(
            "https://api.spotify.com/v1/artists",
            params={"ids": ",".join(batch)},
            headers=headers,
            timeout=15,
        )
        if resp.status_code == 401:
            raise RuntimeError("Spotify token expired or invalid -- check your credentials.")
        resp.raise_for_status()
        for artist in resp.json().get("artists", []):
            if artist:  # can be None if an ID was invalid/removed
                followers_by_id[artist["id"]] = artist["followers"]["total"]
        time.sleep(0.2)
    return followers_by_id


def enrich_with_socials(rows: list[dict], spotify_client_id: Optional[str], spotify_client_secret: Optional[str]):
    """Adds instagram_url, spotify_url, spotify_followers to each row in place.
    Fetches each unique artist's page only once, no matter how many tracks
    they have in `rows`."""
    unique_artist_urls = sorted({r["artist_url"] for r in rows})
    print(f"\nFetching social links for {len(unique_artist_urls)} unique artists...")

    socials_by_artist_url = {}
    for i, artist_url in enumerate(unique_artist_urls, 1):
        socials_by_artist_url[artist_url] = fetch_artist_socials(artist_url)
        if i % 20 == 0:
            print(f"  {i}/{len(unique_artist_urls)} artists processed")
        time.sleep(SLEEP_BETWEEN_ARTIST_PAGES)

    followers_by_spotify_id = {}
    if spotify_client_id and spotify_client_secret:
        spotify_ids = sorted({
            s["spotify_artist_id"] for s in socials_by_artist_url.values()
            if s["spotify_artist_id"]
        })
        if spotify_ids:
            print(f"Fetching Spotify follower counts for {len(spotify_ids)} artists...")
            token = get_spotify_token(spotify_client_id, spotify_client_secret)
            followers_by_spotify_id = get_spotify_followers(spotify_ids, token)
    else:
        print("  [info] No Spotify credentials provided -- skipping follower counts "
              "(Instagram/Spotify links will still be included).")

    for r in rows:
        socials = socials_by_artist_url.get(r["artist_url"], {})
        r["instagram_url"] = socials.get("instagram_url")
        r["spotify_url"] = socials.get("spotify_url")
        spotify_id = socials.get("spotify_artist_id")
        r["spotify_followers"] = followers_by_spotify_id.get(spotify_id) if spotify_id else None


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
                 enrich: bool = False, spotify_client_id: Optional[str] = None,
                 spotify_client_secret: Optional[str] = None,
                 gsheet_id: Optional[str] = None, gsheet_worksheet: str = "Sheet1",
                 google_service_account_json: Optional[str] = None):
    print(f"Scraping urort.p3.no for tracks submitted in {target_year}...")
    rows = []
    page = 1
    consecutive_old = 0
    done = False

    while not done:
        tracks = fetch_tracklist_page(page)
        if not tracks:
            print("Reached the end of the track list.")
            break

        for t in tracks:
            track_id = int(t["track_id"]) if t["track_id"] else None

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

        print(f"  page {page}: {len(rows)} matching tracks so far")
        page += 1
        time.sleep(SLEEP_BETWEEN_PAGES)

    if enrich:
        enrich_with_socials(rows, spotify_client_id, spotify_client_secret)

    # Write CSV
    fieldnames = ["track_id", "artist", "title", "track_url", "artist_url", "submitted_at", "track_audio_url"]
    if enrich:
        fieldnames += ["instagram_url", "spotify_url", "spotify_followers"]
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
                         help="Also scrape each artist's Instagram link and (with Spotify credentials) follower count")
    parser.add_argument("--spotify-client-id", type=str, default=os.environ.get("SPOTIFY_CLIENT_ID"),
                         help="Spotify API Client ID (or set SPOTIFY_CLIENT_ID env var)")
    parser.add_argument("--spotify-client-secret", type=str, default=os.environ.get("SPOTIFY_CLIENT_SECRET"),
                         help="Spotify API Client Secret (or set SPOTIFY_CLIENT_SECRET env var)")
    parser.add_argument("--gsheet-id", type=str, default=os.environ.get("GSHEET_ID"),
                         help="Google Sheet ID to write results into (from the sheet's URL). Also writes the CSV as usual.")
    parser.add_argument("--gsheet-worksheet", type=str, default=os.environ.get("GSHEET_WORKSHEET", "Sheet1"),
                         help="Worksheet/tab name within the sheet (default: Sheet1)")
    args = parser.parse_args()

    if args.spotcheck:
        spotcheck()
        sys.exit(0)

    scrape_year(
        args.year, args.out, id_cutoff=args.id_cutoff,
        enrich=args.enrich,
        spotify_client_id=args.spotify_client_id,
        spotify_client_secret=args.spotify_client_secret,
        gsheet_id=args.gsheet_id,
        gsheet_worksheet=args.gsheet_worksheet,
        google_service_account_json=os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON"),
    )


if __name__ == "__main__":
    main()

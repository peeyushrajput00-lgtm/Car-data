"""Where can each Best Picture winner be streamed in the US?

Data: The Movie Database (TMDB) API; watch-provider data supplied to TMDB by JustWatch.
Output: data/oscars/best_picture_streaming.csv and .json plus a run log.
"""
import csv, datetime, json, os, sys, time, urllib.error, urllib.parse, urllib.request

KEY = os.environ.get("TMDB_KEY", "").strip()
OUT = "data/oscars"
os.makedirs(OUT, exist_ok=True)
WINNERS = """1927|Wings
1929|The Broadway Melody
1930|All Quiet on the Western Front
1931|Cimarron
1932|Grand Hotel
1933|Cavalcade
1934|It Happened One Night
1935|Mutiny on the Bounty
1936|The Great Ziegfeld
1937|The Life of Emile Zola
1938|You Can't Take It with You
1939|Gone with the Wind
1940|Rebecca
1941|How Green Was My Valley
1942|Mrs. Miniver
1942|Casablanca
1944|Going My Way
1945|The Lost Weekend
1946|The Best Years of Our Lives
1947|Gentleman's Agreement
1948|Hamlet
1949|All the King's Men
1950|All About Eve
1951|An American in Paris
1952|The Greatest Show on Earth
1953|From Here to Eternity
1954|On the Waterfront
1955|Marty
1956|Around the World in 80 Days
1957|The Bridge on the River Kwai
1958|Gigi
1959|Ben-Hur
1960|The Apartment
1961|West Side Story
1962|Lawrence of Arabia
1963|Tom Jones
1964|My Fair Lady
1965|The Sound of Music
1966|A Man for All Seasons
1967|In the Heat of the Night
1968|Oliver!
1969|Midnight Cowboy
1970|Patton
1971|The French Connection
1972|The Godfather
1973|The Sting
1974|The Godfather Part II
1975|One Flew Over the Cuckoo's Nest
1976|Rocky
1977|Annie Hall
1978|The Deer Hunter
1979|Kramer vs. Kramer
1980|Ordinary People
1981|Chariots of Fire
1982|Gandhi
1983|Terms of Endearment
1984|Amadeus
1985|Out of Africa
1986|Platoon
1987|The Last Emperor
1988|Rain Man
1989|Driving Miss Daisy
1990|Dances with Wolves
1991|The Silence of the Lambs
1992|Unforgiven
1993|Schindler's List
1994|Forrest Gump
1995|Braveheart
1996|The English Patient
1997|Titanic
1998|Shakespeare in Love
1999|American Beauty
2000|Gladiator
2001|A Beautiful Mind
2002|Chicago
2003|The Lord of the Rings: The Return of the King
2004|Million Dollar Baby
2005|Crash
2006|The Departed
2007|No Country for Old Men
2008|Slumdog Millionaire
2009|The Hurt Locker
2010|The King's Speech
2011|The Artist
2012|Argo
2013|12 Years a Slave
2014|Birdman
2015|Spotlight
2016|Moonlight
2017|The Shape of Water
2018|Green Book
2019|Parasite
2020|Nomadland
2021|CODA
2022|Everything Everywhere All at Once
2023|Oppenheimer
2024|Anora
2025|One Battle After Another"""
ROWS = [l.split("|", 1) for l in WINNERS.splitlines()]
assert len(ROWS) == 98, len(ROWS)


def log(*a):
    print(*a, flush=True)


def api(path, **params):
    headers = {"Accept": "application/json", "User-Agent": "rewindtale-streaming-tracker"}
    if KEY.startswith("eyJ"):
        headers["Authorization"] = "Bearer " + KEY
    else:
        params["api_key"] = KEY
    url = "https://api.themoviedb.org/3" + path + "?" + urllib.parse.urlencode(params)
    for attempt in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(3 + attempt * 3)
                continue
            raise RuntimeError(f"TMDB returned HTTP {e.code} for {path}") from None
        except urllib.error.URLError as e:
            time.sleep(2)
            err = e.reason
    raise RuntimeError(f"TMDB request failed for {path}: {err}")


if not KEY:
    log("TMDB_KEY secret is missing or empty")
    sys.exit(2)
log("key format:", "v4 token" if KEY.startswith("eyJ") else f"v3 key ({len(KEY)} chars)")

out = []
for n, (year, title) in enumerate(ROWS, 1):
    year = int(year)
    res = api("/search/movie", query=title, include_adult="false").get("results", [])
    cand = [m for m in res if m.get("release_date") and abs(int(m["release_date"][:4]) - year) <= 1]
    exact = [m for m in cand if m.get("title", "").lower().startswith(title.lower()[:12])]
    pool = exact or cand
    if not pool:
        log(f"{n:3} {year} {title}: NO MATCH")
        out.append({"n": n, "year": year, "title": title, "tmdb_id": "", "matched": ""})
        continue
    m = max(pool, key=lambda x: x.get("vote_count", 0))
    prov = api(f"/movie/{m['id']}/watch/providers").get("results", {}).get("US", {})
    names = lambda k: sorted({p["provider_name"] for p in prov.get(k, [])})
    row = {"n": n, "year": year, "title": title, "tmdb_id": m["id"],
           "matched": f"{m.get('title')} ({m['release_date'][:4]})",
           "subscription": names("flatrate"), "free": names("free"), "ads": names("ads"),
           "rent": names("rent"), "buy": names("buy"), "link": prov.get("link", "")}
    out.append(row)
    log(f"{n:3} {year} {title} -> {row['matched']} id={m['id']} sub={len(row['subscription'])} "
        f"free={len(row['free'])} ads={len(row['ads'])} rent={len(row['rent'])} buy={len(row['buy'])}")
    time.sleep(0.15)

stamp = datetime.datetime.utcnow().strftime("%Y-%m-%d")
json.dump({"checked": stamp, "country": "US", "source": "TMDB API (watch providers by JustWatch)",
           "films": out}, open(f"{OUT}/best_picture_streaming.json", "w"), indent=1)
with open(f"{OUT}/best_picture_streaming.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["n", "year", "title", "tmdb_id", "matched", "subscription", "free", "ads", "rent", "buy", "checked"])
    for r in out:
        w.writerow([r["n"], r["year"], r["title"], r["tmdb_id"], r["matched"]] +
                   [" | ".join(r.get(k, [])) for k in ("subscription", "free", "ads", "rent", "buy")] + [stamp])
got = [r for r in out if r.get("tmdb_id")]
log(f"matched {len(got)}/98; with subscription {sum(bool(r['subscription']) for r in got)}; "
    f"free or ads only {sum((not r['subscription']) and bool(r['free'] or r['ads']) for r in got)}; "
    f"rent/buy only {sum((not r['subscription']) and not (r['free'] or r['ads']) and bool(r['rent'] or r['buy']) for r in got)}; "
    f"nowhere {sum(not (r['subscription'] or r['free'] or r['ads'] or r['rent'] or r['buy']) for r in got)}")

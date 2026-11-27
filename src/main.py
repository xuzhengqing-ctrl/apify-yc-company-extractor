import re
from datetime import datetime, timezone
from typing import Any
import httpx
from apify import Actor

BASE_API = "https://yc-oss.github.io/api"
SEASON_MAP = {
    "w": "winter",
    "s": "summer",
    "f": "fall",
    "x": "spring",
}


def normalize_batch_query(raw_batch: str) -> str:
    text = raw_batch.strip().lower()
    if not text:
        return ""
    match = re.fullmatch(r"([wsfx])\s*(\d{2}|\d{4})", text)
    if match:
        season = SEASON_MAP[match.group(1)]
        year = match.group(2)
        if len(year) == 2:
            year = f"20{year}"
        return f"{season} {year}"
    return re.sub(r"\s+", " ", text)


def format_launched_at(ts: Any) -> str:
    if not isinstance(ts, (int, float)) or ts <= 0:
        return ""
    try:
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
    except (OSError, ValueError):
        return ""


async def fetch_companies(client: httpx.AsyncClient, batch_query: str, only_hiring: bool, only_top: bool) -> list[dict[str, Any]]:
    urls_to_try: list[str] = []
    if batch_query:
        slug = batch_query.replace(" ", "-")
        urls_to_try.append(f"{BASE_API}/batches/{slug}.json")
    elif only_top and not only_hiring:
        urls_to_try.append(f"{BASE_API}/companies/top.json")
    elif only_hiring and not only_top:
        urls_to_try.append(f"{BASE_API}/companies/hiring.json")

    urls_to_try.append(f"{BASE_API}/companies/all.json")

    last_error = None
    for url in urls_to_try:
        try:
            Actor.log.info(f"Fetching YC directory data from {url}")
            resp = await client.get(url)
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, list):
                    return data
        except Exception as exc:
            last_error = exc
            Actor.log.warning(f"Endpoint {url} failed: {exc}")

    raise RuntimeError(f"Failed to fetch YC directory dataset: {last_error}")


def transform_company(item: dict[str, Any]) -> dict[str, Any]:
    slug = str(item.get("slug") or "").strip()
    yc_url = str(item.get("url") or "").strip()
    if not yc_url and slug:
        yc_url = f"https://www.ycombinator.com/companies/{slug}"

    team_size_raw = item.get("team_size")
    team_size = int(team_size_raw) if isinstance(team_size_raw, (int, float)) else None

    return {
        "id": item.get("id"),
        "name": item.get("name") or "",
        "slug": slug,
        "batch": item.get("batch") or "",
        "status": item.get("status") or "",
        "stage": item.get("stage") or "",
        "oneLiner": item.get("one_liner") or "",
        "longDescription": item.get("long_description") or "",
        "website": item.get("website") or "",
        "ycUrl": yc_url,
        "industry": item.get("industry") or "",
        "subindustry": item.get("subindustry") or "",
        "industries": item.get("industries") or [],
        "tags": item.get("tags") or [],
        "teamSize": team_size,
        "locations": item.get("all_locations") or "",
        "regions": item.get("regions") or [],
        "isHiring": bool(item.get("isHiring")),
        "topCompany": bool(item.get("top_company")),
        "nonprofit": bool(item.get("nonprofit")),
        "launchedAt": format_launched_at(item.get("launched_at")),
        "logoUrl": item.get("small_logo_thumb_url") or "",
    }


async def main() -> None:
    async with Actor:
        actor_input = await Actor.get_input() or {}

        keyword = str(actor_input.get("keyword") or "").strip().lower()
        batch_query = normalize_batch_query(str(actor_input.get("batch") or ""))
        industry_query = str(actor_input.get("industry") or "").strip().lower()
        status_query = str(actor_input.get("status") or "All").strip()
        only_hiring = bool(actor_input.get("onlyHiring", False))
        only_top = bool(actor_input.get("onlyTopCompanies", False))
        min_team_size = int(actor_input.get("minTeamSize") or 0)
        max_items = max(1, min(int(actor_input.get("maxItems") or 100), 10000))

        headers = {"User-Agent": "YC-Company-Directory-Extractor/1.0"}
        async with httpx.AsyncClient(timeout=30.0, follow_redirects=True, headers=headers) as client:
            raw_companies = await fetch_companies(client, batch_query, only_hiring, only_top)

        raw_companies.sort(
            key=lambda x: x.get("launched_at") if isinstance(x.get("launched_at"), (int, float)) else 0,
            reverse=True,
        )

        matched: list[dict[str, Any]] = []
        for item in raw_companies:
            if not isinstance(item, dict):
                continue

            if batch_query:
                item_batch = str(item.get("batch") or "").strip().lower()
                if batch_query not in item_batch:
                    continue

            if status_query and status_query != "All":
                if str(item.get("status") or "").strip().lower() != status_query.lower():
                    continue

            if only_hiring and not bool(item.get("isHiring")):
                continue

            if only_top and not bool(item.get("top_company")):
                continue

            if min_team_size > 0:
                tsize = item.get("team_size")
                if not isinstance(tsize, (int, float)) or tsize < min_team_size:
                    continue

            if industry_query:
                ind_blob = " ".join([
                    str(item.get("industry") or ""),
                    str(item.get("subindustry") or ""),
                    " ".join(str(x) for x in (item.get("industries") or [])),
                ]).lower()
                if industry_query not in ind_blob:
                    continue

            if keyword:
                search_blob = " ".join([
                    str(item.get("name") or ""),
                    str(item.get("one_liner") or ""),
                    str(item.get("long_description") or ""),
                    str(item.get("industry") or ""),
                    str(item.get("subindustry") or ""),
                    " ".join(str(x) for x in (item.get("tags") or [])),
                ]).lower()
                if keyword not in search_blob:
                    continue

            matched.append(transform_company(item))
            if len(matched) >= max_items:
                break

        chunk_size = 200
        for i in range(0, len(matched), chunk_size):
            await Actor.push_data(matched[i : i + chunk_size])

        Actor.log.info(
            f"Extraction complete: scanned {len(raw_companies)} records, exported {len(matched)} matching YC companies."
        )

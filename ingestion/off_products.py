import json
import os
import time
from pathlib import Path

import requests

from upload_to_s3 import upload_to_s3

BASE_URL = "https://world.openfoodfacts.org"


def make_label(text="search"):
    return text.replace(" ", "-").lower()


def make_session(user_agent):
    s = requests.Session()
    s.headers.update({"User-Agent": user_agent, "Accept": "application/json"})
    return s


def request_data(session, url, params=None, retries=3):
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, params, timeout=30)
            if resp.status_code == 429 or resp.status_code >= 500:
                wait = 2**attempt * 2
                print(f"HTTP {resp.status_code}, retrying in {wait}s....")
                time.sleep(wait)

            resp.raise_for_status()
            return resp.json()

        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            wait = 2**attempt
            print(f"Network error ({e}): retrying in {wait}s....")
            time.sleep(wait)


def save_product(product, out_dir: Path):
    code = str(product.get("code") or product.get("_id"))
    path = out_dir / "products" / f"{code}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(product, ensure_ascii=False, indent=4), encoding="utf-8"
    )

    return path


def search_products(
    term,
    category,
    country,
    brand,
    pages,
    page_size,
    out_dir,
    fields,
    user_agent,
):
    if not any([term, category, country, brand]):
        raise ValueError(
            "Search needs at least one of: serach_term, category, brand or coutnry"
        )

    session = make_session(user_agent)
    out_dir.mkdir(parents=True, exist_ok=True)
    label = make_label(term or category or country or brand)
    jsonl_path = out_dir / f"search_{label}.jsonl"

    params = {"page_size": page_size}
    if fields:
        params["fields"] = fields
    if term:
        params["search_terms"] = term
    if category:
        params["categories_tags"] = category
    if country:
        params["countries_tags"] = country
    if brand:
        params["brand_tags"] = brand

    total_saved = 0
    with jsonl_path.open("w", encoding="utf-8") as jf:
        for page in range(1, pages + 1):
            params["page"] = page
            data = request_data(session, f"{BASE_URL}/api/v2/search", params)
            products = data.get("products", [])

            if not products:
                print(f"Page {page}: no more results")
                break

            for p in products:
                save_product(p, out_dir)
                jf.write(json.dumps(p, ensure_ascii=False) + "\n")

            total_saved += len(products)
            print(f"Page {page}: saved {len(products)} products")
            if page < pages:
                time.sleep(6.5)

    print(f"Saved {total_saved}")


def main(search_term, upload=False):
    category = None
    country = None 
    brand = None
    pages = 3
    page_size = 50

    OUT_DIR = "off_data"

    FIELDS = (
        "code,product_name,brands,categories,countries,quantity,nutriscore_grade,"
        "nova_group,ecoscore_grade,ingredients_text,allergens,nutriments,"
        "image_front_url,last_modified_t"
    )

    USER_AGENT = "OFFLocalFetcher/1.0 (your-email@example.com)"

    S3_BUCKET = os.getenv("S3_BRONZE_BUCKET")
    S3_PREFIX = os.getenv("S3_BRONZE_PREFIX")
    AWS_REGION = os.getenv("AWS_REGION")
    UPLOAD_INDIVIDUAL_FILES = (
        True
    )

    label = make_label(search_term or category or country or brand)
    out_dir = Path(OUT_DIR) / label

    if upload:
        upload_to_s3(
            out_dir,
            S3_BUCKET,
            f"{S3_PREFIX}/{label}",
            AWS_REGION,
            UPLOAD_INDIVIDUAL_FILES,
        )


if __name__ == "__main__":
    main("peanuts", True)

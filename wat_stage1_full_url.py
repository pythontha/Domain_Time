#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Stage-1 Full URL Version (with src_url and dst_url):
- Input: Text file with WAT HTTPS URLs (one per line)
- Process:
  * Spark reads URL list -> each partition fetches .wat.gz via requests
  * In-partition deduplication by (src_url, dst_url)
  * DataFrame-level global aggregation
- Output: Parquet with columns:
  * src: source domain (eTLD+1)
  * dst: target domain (eTLD+1)  
  * src_url: full source page URL
  * dst_url: full target link URL
  * seen_at: crawl timestamp (Unix epoch seconds)
"""

import argparse
import io
import gzip
import json
import os
import sys
import time
from datetime import datetime
from urllib.parse import urlparse, urljoin

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import tldextract

from pyspark.sql import SparkSession, functions as F, types as T


# ----------------------------
# Utilities
# ----------------------------

def etld1(host: str) -> str:
    """
    Standard eTLD+1 normalization; returns empty string on failure
    """
    try:
        host = (host or "").strip().lower()
        if not host:
            return ""
        ext = tldextract.extract(host)
        if ext.domain and ext.suffix:
            return f"{ext.domain}.{ext.suffix}"
        return host
    except Exception:
        return ""


def make_session() -> requests.Session:
    """
    Create a session per mapPartition, with connection pool reuse and enhanced retry strategy
    Direct connection without proxy
    """
    s = requests.Session()
    s.headers.update({
        "User-Agent": "Mozilla/5.0 (WAT-Stage1-FullURL/1.0; +https://commoncrawl.org)"
    })

    # Disable proxy - connect directly to internet
    s.proxies = {
        'http': None,
        'https': None,
    }
    # Also set trust_env to False to ignore system proxy settings
    s.trust_env = False

    # Enhanced retry strategy with exponential backoff
    retry_strategy = Retry(
        total=10,  # Increased from 3 to 10 retries
        backoff_factor=2,  # Exponential backoff: 2, 4, 8, 16, 32... seconds
        status_forcelist=[429, 500, 502, 503, 504],  # Retry on these HTTP status codes
        allowed_methods=["GET"],  # Only retry GET requests
        raise_on_status=False  # Don't raise exception on max retries, let us handle it
    )

    adapter = HTTPAdapter(
        pool_connections=64,
        pool_maxsize=64,
        max_retries=retry_strategy
    )
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def parse_wat_stream_yield_full(gz_bytes: bytes):
    """
    Parse a single .wat.gz file and yield records with full URLs:
      (src_domain, dst_domain, src_url, dst_url, seen_at)
    
    In-partition deduplication by (src_url, dst_url) key
    """
    # Dedup dict: key=(src_url, dst_url), value=(seen_at, src_domain, dst_domain)
    out = {}

    with gzip.GzipFile(fileobj=io.BytesIO(gz_bytes)) as gz:
        for raw in gz:
            try:
                j = json.loads(raw.decode("utf-8", "ignore"))
                env = j.get("Envelope", {})
                warc = env.get("WARC-Header-Metadata", {})
                page_url = warc.get("WARC-Target-URI", "")
                wdate = warc.get("WARC-Date", "")
                if not page_url or not wdate:
                    continue
                    
                # seen_at as epoch seconds
                try:
                    seen_at = int(datetime.strptime(
                        wdate[:19], "%Y-%m-%dT%H:%M:%S"
                    ).timestamp())
                except Exception:
                    continue

                src_host = urlparse(page_url).netloc.split("@")[-1].split(":")[0]
                src = etld1(src_host)
                if not src:
                    continue

                html = (env.get("Payload-Metadata", {})
                          .get("HTTP-Response-Metadata", {})
                          .get("HTML-Metadata", {}))
                links = html.get("Links", []) or []
                base = page_url

                for li in links:
                    u = li.get("url") or li.get("path")
                    if not u:
                        continue
                    try:
                        absu = u if u.startswith(("http://", "https://")) else urljoin(base, u)
                        dst_host = urlparse(absu).netloc.split("@")[-1].split(":")[0]
                        dst = etld1(dst_host)
                        if dst and dst != src:
                            # Use (src_url, dst_url) as key for deduplication
                            key = (page_url, absu)
                            prev = out.get(key)
                            if prev is None or seen_at < prev[0]:
                                out[key] = (seen_at, src, dst)
                    except Exception:
                        continue
            except Exception:
                # Ignore bad records
                continue

    # Yield: (src_domain, dst_domain, src_url, dst_url, seen_at)
    for (src_url, dst_url), (seen_at, src, dst) in out.items():
        yield (src, dst, src_url, dst_url, seen_at)


def fetch_and_parse_partition(url_iter, print_prefix=""):
    """
    mapPartitions: share one requests Session per partition,
    fetch each URL, parse and yield deduplicated records with enhanced retry logic
    """
    sess = make_session()
    produced = 0
    last_log_t = time.time()

    for url in url_iter:
        url = (url or "").strip()
        if not url:
            continue
        started = time.time()

        # Manual retry loop for additional robustness
        max_manual_retries = 3
        for attempt in range(max_manual_retries):
            try:
                # Increased timeout to 600 seconds (10 minutes) for large files
                r = sess.get(url, timeout=600, stream=True)
                r.raise_for_status()

                # Read content in chunks to handle large files better
                content_chunks = []
                for chunk in r.iter_content(chunk_size=8192):
                    if chunk:
                        content_chunks.append(chunk)
                content = b''.join(content_chunks)

                # Parse & in-partition aggregation
                for row in parse_wat_stream_yield_full(content):
                    produced += 1
                    yield row

                # Success - break out of retry loop
                break

            except (requests.exceptions.ChunkedEncodingError,
                    requests.exceptions.ConnectionError,
                    requests.exceptions.ProxyError,
                    requests.exceptions.Timeout) as e:
                # Network-related errors - retry
                if attempt < max_manual_retries - 1:
                    wait_time = 5 * (attempt + 1)  # 5, 10, 15 seconds
                    print(f"[partition] {url} ... RETRY {attempt + 1}/{max_manual_retries} after {wait_time}s due to: {type(e).__name__}", flush=True)
                    time.sleep(wait_time)
                    continue
                else:
                    print(f"[partition] {url} ... ERROR after {max_manual_retries} attempts: {repr(e)}", flush=True)
                    break

            except Exception as e:
                # Other errors - log and move on
                print(f"[partition] {url} ... ERROR: {repr(e)}", flush=True)
                break

        # Light progress logging (every 10s)
        now = time.time()
        if now - last_log_t >= 10:
            rate = "n/a"
            try:
                rate = f"{produced / max(1, (now - last_log_t)):.1f} r/s (window)"
            except Exception:
                pass
            print(f"[partition] {url} ... produced_total={produced} in last ~{now - last_log_t:.1f}s, {rate}",
                  flush=True)
            last_log_t = now


# ----------------------------
# Main
# ----------------------------

def build_spark(app_name: str) -> SparkSession:
    spark = (SparkSession.builder
             .appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.files.ignoreCorruptFiles", "true")
             .getOrCreate())
    return spark


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--crawl-id", required=True, help="CC-MAIN-YYYY-WW (used for output directory naming)")
    ap.add_argument("--path-list", required=True, help="Text file with WAT HTTPS URLs (one per line)")
    ap.add_argument("--parquet-out", required=True, help="Root directory for Parquet output")
    ap.add_argument("--repartitions", type=int, default=2000,
                    help="Number of partitions for final DataFrame (default 2000)")
    args = ap.parse_args()

    spark = build_spark(f"WAT-Stage1-FullURL-{args.crawl_id}")
    sc = spark.sparkContext

    # Read URL list
    urls_rdd = sc.textFile(args.path_list, minPartitions=200)

    # Each partition: fetch -> parse -> in-partition aggregation -> yield (src, dst, src_url, dst_url, seen_at)
    rows_rdd = urls_rdd.mapPartitions(fetch_and_parse_partition)

    # Convert to DataFrame
    schema = T.StructType([
        T.StructField("src", T.StringType(), nullable=False),
        T.StructField("dst", T.StringType(), nullable=False),
        T.StructField("src_url", T.StringType(), nullable=False),
        T.StructField("dst_url", T.StringType(), nullable=False),
        T.StructField("seen_at", T.LongType(), nullable=False),
    ])
    df = spark.createDataFrame(rows_rdd, schema=schema)

    # Global aggregation: dedupe by (src_url, dst_url), keep earliest seen_at
    first_seen = (df.groupBy("src", "dst", "src_url", "dst_url")
                    .agg(F.min("seen_at").alias("seen_at")))

    # Repartition for better downstream processing
    out_partitions = max(1, int(args.repartitions))
    first_seen = first_seen.repartition(out_partitions, F.xxhash64("src"))

    # Output
    out_dir = os.path.join(args.parquet_out, args.crawl_id)
    (first_seen
        .write
        .mode("overwrite")
        .parquet(out_dir))

    print(f"[DONE] Wrote parquet -> {out_dir}", flush=True)
    spark.stop()


if __name__ == "__main__":
    # Ensure stdout line buffering
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    main()

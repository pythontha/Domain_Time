#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Stage-1 (fast, memory-safe):
- 输入：一个文本文件，每行是 1 个 WAT 的 HTTPS URL（data.commoncrawl.org/...wat.gz）
- 过程：
  * Spark 读取 URL 列表 -> 每个分区里用 requests 复用连接把 .wat.gz 拉下
  * 在“分区内部”用字典先做一次最小化聚合：{(src_etld1, dst_etld1) : min(seen_at)}
  * 产出极大幅度“去重/减量”的行
  * DataFrame 层再做一次全局 groupBy min(seen_at)
- 输出：Parquet，列：src_domain,dst_domain,src_url(无)，seen_at(Unix epoch 秒)
  注意：本阶段只做外链 (src,dst,seen_at)，若要 src_url 可在第二阶段补（或在此处改造）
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
import tldextract

from pyspark.sql import SparkSession, functions as F, types as T


# ----------------------------
# Utilities
# ----------------------------

def etld1(host: str) -> str:
    """
    标准 eTLD+1 归一化；失败时返回空串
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
    每个 mapPartition 内创建一个会话，连接池复用，提升吞吐
    """
    s = requests.Session()
    s.headers.update({
        "User-Agent": "Mozilla/5.0 (WAT-Stage1/1.0; +https://commoncrawl.org)"
    })
    adapter = requests.adapters.HTTPAdapter(
        pool_connections=64, pool_maxsize=64, max_retries=3
    )
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def parse_wat_stream_yield_min(gz_bytes: bytes):
    """
    对单个 .wat.gz 文件进行解析，并在“函数内部”完成分区级的最小化聚合：
      dict[(src_etld1, dst_etld1)] = min(seen_at)
    最终以迭代器的形式产出已经减量后的 (src, dst, seen_at)
    """
    out = {}  # {(src,dst): min_seen_at}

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
                # seen_at epoch 秒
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
                            key = (src, dst)
                            prev = out.get(key)
                            if (prev is None) or (seen_at < prev):
                                out[key] = seen_at
                    except Exception:
                        continue
            except Exception:
                # 单行坏数据忽略
                continue

    for (s, d), t in out.items():
        yield (s, d, t)


def fetch_and_parse_partition(url_iter, print_prefix=""):
    """
    mapPartitions：分区内共享一个 requests Session，
    每拉取 1 个 URL，解析并“分区内最小化”，边产出边打印进度。
    """
    sess = make_session()
    produced = 0
    last_log_t = time.time()

    for url in url_iter:
        url = (url or "").strip()
        if not url:
            continue
        started = time.time()
        try:
            r = sess.get(url, timeout=300)
            r.raise_for_status()
            # 解析 & 分区内聚合
            for row in parse_wat_stream_yield_min(r.content):
                produced += 1
                yield row
        except Exception as e:
            print(f"[partition] {url} ... ERROR: {repr(e)}", flush=True)
            continue

        # 轻量进度日志（每 10s 打一次）
        now = time.time()
        if now - last_log_t >= 10:
            dt = now - started
            rate = "n/a"
            try:
                # parse 内部产出的记录很难精确归属到某个 URL，只打印全分区累计 produced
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
             # 这里不强行塞很多 conf，建议在 spark-submit 命令行里配
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.files.ignoreCorruptFiles", "true")
             .getOrCreate())
    return spark


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--crawl-id", required=True, help="CC-MAIN-YYYY-WW（仅用于输出目录命名）")
    ap.add_argument("--path-list", required=True, help="包含 WAT HTTPS URL 的文本文件（每行一个）")
    ap.add_argument("--parquet-out", required=True, help="输出 Parquet 的根目录")
    ap.add_argument("--repartitions", type=int, default=2000,
                    help="最终 DataFrame 的分区数（也影响写出并行度），默认 2000")
    args = ap.parse_args()

    spark = build_spark(f"WAT-Stage1-{args.crawl_id}")
    sc = spark.sparkContext

    # 读 URL 列表
    urls_rdd = sc.textFile(args.path_list, minPartitions=200)


    # 每个分区内：拉取 -> 解析 -> 分区内聚合后产出 (src,dst,seen_at)
    rows_rdd = urls_rdd.mapPartitions(fetch_and_parse_partition)

    # 转 DF
    schema = T.StructType([
        T.StructField("src", T.StringType(), nullable=False),
        T.StructField("dst", T.StringType(), nullable=False),
        T.StructField("seen_at", T.LongType(),  nullable=False),
    ])
    df = spark.createDataFrame(rows_rdd, schema=schema)

    # 全局再做一次最小化聚合（此时数据量已大幅减小）
    first_seen = (df.groupBy("src", "dst")
                    .agg(F.min("seen_at").alias("seen_at")))

    # 为了更好的下游（可按 src 的哈希打散），再做一次重分区
    out_partitions = max(1, int(args.repartitions))
    first_seen = first_seen.repartition(out_partitions, F.xxhash64("src"))

    # 输出
    out_dir = os.path.join(args.parquet_out, args.crawl_id)
    (first_seen
        .write
        .mode("overwrite")
        .parquet(out_dir))

    print(f"[DONE] Wrote parquet -> {out_dir}", flush=True)
    spark.stop()


if __name__ == "__main__":
    # 保障 stdout 及时刷新
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    main()

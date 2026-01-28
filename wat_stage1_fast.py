#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import argparse
from pyspark.sql import SparkSession, functions as F, types as T

def build_spark(app):
    return (SparkSession.builder.appName(app)
            .config("spark.sql.files.ignoreCorruptFiles", "true")
            .config("spark.sql.files.ignoreMissingFiles", "true")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())

def load_paths(spark, crawl_id, path_list_file):
    if path_list_file:
        # 读用户提供的列表，每行一个路径；支持 https://data.commoncrawl.org/ 和 s3a://commoncrawl/
        rows = [x.strip() for x in open(path_list_file, "r", encoding="utf-8") if x.strip()]
        def to_s3a(p):
            if p.startswith("https://data.commoncrawl.org/"):
                return "s3a://commoncrawl/" + p.split("https://data.commoncrawl.org/")[1]
            return p
        paths = list({to_s3a(p) for p in rows})  # 去重
    else:
        # 默认通配整个抓取
        paths = [f"s3a://commoncrawl/crawl-data/{crawl_id}/segments/*/wat/*.warc.wat.gz"]
    return paths

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--crawl-id", required=True)
    ap.add_argument("--parquet-out", required=True)
    ap.add_argument("--dst-filter", default=None, help="optional eTLD+1 whitelist (one per line)")
    ap.add_argument("--repartitions", type=int, default=0)
    ap.add_argument("--path-list", default=None, help="file of WAT paths (https or s3a), one per line")
    args = ap.parse_args()

    spark = build_spark(f"WAT-Stage1-{args.crawl_id}")

    # 1) 路径来源：通配 or 列表
    paths = load_paths(spark, args.crawl_id, args.path_list)

    # 2) 读取（JVM 自动解压 .gz），paths 可以是几万条 s3a:// 路径
    raw = spark.read.text(paths)

    # 3) 只解析需要的 JSON 字段
    link_item = T.StructType([T.StructField("url", T.StringType()),
                              T.StructField("href", T.StringType())])
    schema = T.StructType([
      T.StructField("Envelope", T.StructType([
        T.StructField("WARC-Header-Metadata", T.StructType([
          T.StructField("WARC-Target-URI", T.StringType()),
          T.StructField("WARC-Date", T.StringType())
        ])),
        T.StructField("Payload-Metadata", T.StructType([
          T.StructField("HTML-Metadata", T.StructType([
            T.StructField("Links", T.ArrayType(link_item))
          ]))
        ]))
      ]))
    ])

    j = F.from_json(F.col("value"), schema).alias("j")
    df = (raw.select(j)
            .select(
              F.col("j.Envelope.WARC-Header-Metadata.WARC-Target-URI").alias("src_url"),
              F.col("j.Envelope.WARC-Header-Metadata.WARC-Date").alias("warc_date"),
              F.col("j.Envelope.Payload-Metadata.HTML-Metadata.Links").alias("links"))
            .where(F.col("src_url").isNotNull() & F.col("warc_date").isNotNull()))

    # 4) 展开 links
    df = (df.withColumn("link", F.explode_outer("links"))
             .withColumn("dst_url_raw", F.coalesce(F.col("link.url"), F.col("link.href")))
             .drop("links","link")
             .where(F.col("dst_url_raw").isNotNull()))

    # 5) 提取 host
    host_re = r'^(?:[a-zA-Z][a-zA-Z0-9+\-.]*://)?([^/?#:]+)'
    df = (df
          .withColumn("src_host", F.lower(F.regexp_extract("src_url", host_re, 1)))
          .withColumn("dst_host", F.lower(F.regexp_extract("dst_url_raw", host_re, 1)))
          .where(F.col("dst_host") != ""))

    # 6) eTLD+1（Pandas UDF，批处理）
    from pyspark.sql.functions import pandas_udf
    import pandas as pd
    from publicsuffix2 import PublicSuffixList
    _psl = PublicSuffixList()

    @pandas_udf("string")
    def to_etld1(hosts: pd.Series) -> pd.Series:
        def x(h):
            if not h: return None
            h = h.strip().strip(".")
            if not h: return None
            try: h = h.encode("idna").decode("ascii")
            except: pass
            return _psl.get_sld(h)
        return hosts.map(x)

    df = (df
          .withColumn("src_domain", to_etld1(F.col("src_host")))
          .withColumn("dst_domain", to_etld1(F.col("dst_host")))
          .where(F.col("src_domain").isNotNull() & F.col("dst_domain").isNotNull()))

    # 7) 时间、去重
    df = (df.withColumn("seen_at", F.to_timestamp("warc_date"))
             .dropna(subset=["seen_at"])
             .dropDuplicates(["src_domain","dst_domain","src_url","seen_at"]))

    # 8) 可选：目标域白名单
    if args.dst_filter:
        filt = (spark.read.text(args.dst_filter)
                      .select(F.trim(F.col("value")).alias("d"))
                      .where("d != ''"))
        df = df.join(filt, df.dst_domain == filt.d, "inner").drop("d")

    # 9) 写临时 Parquet（列式索引）
    out = args.parquet_out.rstrip("/")
    df = (df
          .withColumn("crawl_id", F.lit(args.crawl_id))
          .withColumn("date", F.to_date("seen_at"))
          .withColumn("dst_domain_hash", (F.abs(F.hash("dst_domain")) % F.lit(256)).cast("int")))

    if args.repartitions and args.repartitions > 0:
        df = df.repartition(args.repartitions, "dst_domain_hash")

    (df.write.mode("append")
       .option("compression","zstd")
       .partitionBy("crawl_id","date","dst_domain_hash")
       .parquet(out))

    spark.stop()

if __name__ == "__main__":
    main()

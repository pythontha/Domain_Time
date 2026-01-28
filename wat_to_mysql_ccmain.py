#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
from pyspark.sql import SparkSession, functions as F

def load_psl(path: str):
    rules_normal, rules_wild, rules_exc = set(), set(), set()
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if not s or s.startswith("//"): 
                continue
            if s.startswith("!"):  rules_exc.add(s[1:].lower())
            elif s.startswith("*."): rules_wild.add(s[2:].lower())
            else: rules_normal.add(s.lower())
    return (rules_normal, rules_wild, rules_exc)

def find_etld1(host: str, rules):
    if not host: return ""
    if any(not (ch.isdigit() or ("a" <= ch <= "z") or ch in ".-") for ch in host):
        return ""
    labels = host.split(".")
    n = len(labels)
    rules_normal, rules_wild, rules_exc = rules

    # exception
    for i in range(n):
        cand = ".".join(labels[i:])
        if cand in rules_exc:
            etld = ".".join(labels[i+1:]) if i+1 < n else ""
            if etld and i > 0:
                return ".".join([labels[i-1], etld])
            return host

    # normal / wildcard longest match
    longest = 0
    for i in range(n):
        tail = ".".join(labels[i:])
        if tail in rules_normal and (n - i) > longest:
            longest = (n - i)
        if i+1 < n:
            wt = ".".join(labels[i+1:])
            if wt in rules_wild and (n - (i+1) + 1) >= longest:
                longest = (n - (i+1) + 1)

    if longest == 0:
        return ".".join(labels[-2:]) if n >= 2 else host
    else:
        return ".".join(labels[n - longest - 1:]) if n > longest else host

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--parquet", required=True)
    p.add_argument("--psl", required=True)
    p.add_argument("--limit", type=int, default=0)

    p.add_argument("--mysql_host", default="127.0.0.1")
    p.add_argument("--mysql_port", type=int, default=3306)
    p.add_argument("--mysql_db",   default="cc")
    p.add_argument("--mysql_user", default="ccapp")
    p.add_argument("--mysql_pass", default="your_password_here")
    p.add_argument("--mysql_table", default="cc_main_2025_43_spark")

    p.add_argument("--write_partitions", type=int, default=32)
    p.add_argument("--batch_size", type=int, default=5000)
    return p.parse_args()

def build_spark():
    return (SparkSession.builder
            .appName("Write-CC-MAIN-Stage1-To-MySQL-PSL-NO-LIMIT")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.files.maxPartitionBytes", 134217728)
            .config("spark.sql.parquet.enableVectorizedReader", "true")
            .getOrCreate())

def host_from_url_col(c):
    url = F.when(F.instr(c, "://") > 0, c).otherwise(F.concat(F.lit("http://"), c))
    host = F.regexp_extract(url, r'^(?:[A-Za-z][A-Za-z0-9+.\-]*://)?([^/?#:\s]+)', 1)
    host = F.trim(host)
    host = F.regexp_replace(host, r'\.$', '')
    host = F.lower(host)
    return host  # 不截断

def main():
    args = parse_args()
    spark = build_spark()

    df = spark.read.parquet(args.parquet)
    if args.limit > 0:
        df = df.limit(args.limit)

    if not set(("src", "dst")).issubset(df.columns):
        raise RuntimeError(f"Parquet 缺少必要列 'src'/'dst'，实际列: {df.columns}")

    # 广播 PSL
    rules = load_psl(args.psl)
    bc_rules = spark.sparkContext.broadcast(rules)

    @F.udf("string")
    def etld1_udf(host_raw: str):
        if not host_raw:
            return None
        try:
            h = host_raw.strip().strip(".").lower()
            if not h:
                return None
            try:
                h_ascii = h.encode("idna").decode("ascii")
            except Exception:
                h_ascii = "".join(ch for ch in h if ("a" <= ch <= "z") or ("0" <= ch <= "9") or ch in ".-")
            etld1 = find_etld1(h_ascii, bc_rules.value)
            if not etld1:
                return None
            etld1 = "".join(ch for ch in etld1 if ("a" <= ch <= "z") or ("0" <= ch <= "9") or ch in ".-")
            return etld1 if etld1 else None
        except Exception:
            return None

    src_host = host_from_url_col(F.col("src"))
    dst_host = host_from_url_col(F.col("dst"))

    df_out = (df.select(
                    etld1_udf(src_host).alias("src_domain"),
                    etld1_udf(dst_host).alias("dst_domain"),
                    F.col("seen_at").cast("long").alias("seen_at"))
                .where("src_domain is not null and src_domain != '' and dst_domain is not null and dst_domain != ''"))

    # 不做任何长度过滤/截断
    if args.write_partitions and args.write_partitions > 0:
        df_out = df_out.repartition(args.write_partitions)

    jdbc_url = (f"jdbc:mysql://{args.mysql_host}:{args.mysql_port}/{args.mysql_db}"
                "?useUnicode=true&characterEncoding=utf8"
                "&serverTimezone=UTC&useSSL=false"
                "&allowPublicKeyRetrieval=true"
                "&rewriteBatchedStatements=true")

    (df_out.write.format("jdbc").mode("append")
        .option("url", jdbc_url)
        .option("dbtable", args.mysql_table)
        .option("user", args.mysql_user)
        .option("password", args.mysql_pass)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("batchsize", str(args.batch_size))
        .option("isolationLevel", "NONE")
        .save())

    print("[DONE] 全量写入完成（PSL eTLD+1，无长度限制）。")
    spark.stop()

if __name__ == "__main__":
    main()

# write_cc_stage1_to_tsv.py
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("Dump-CC-MAIN-2025-43-to-TSV")
         .config("spark.sql.session.timeZone","UTC")
         .getOrCreate())

SRC = "/media/usr/pqm/Domain_Time/exp2025-11-03/spark_output_stage1/CC-MAIN-2025-43"
OUT = "/media/usr/pqm/Domain_Time/exp2025-11-03/stage/cc_2025_43_tsv"   # 分片输出目录（新）

df = spark.read.parquet(SRC)

def host_expr(c):
    url = F.when(F.instr(c, "://") > 0, c).otherwise(F.concat(F.lit("http://"), c))

    host = F.regexp_extract(url, r'^(?:[A-Za-z][A-Za-z0-9+.\-]*://)?([^/?#:\s]+)', 1)
    host = F.lower(F.trim(host))

    # 清除普通换行符
    host = F.regexp_replace(host, r'[\r\n\t]+', ' ')

    # 清除所有 Unicode 换行符 (LS, PS, NEL, etc.)
    host = F.regexp_replace(host, '[\u0085\u2028\u2029]+', ' ')

    return host


df2 = (df.select(
            host_expr(F.col("src")).alias("src_domain"),
            host_expr(F.col("dst")).alias("dst_domain"),
            F.col("seen_at").cast("long").alias("seen_at"))
       .where("src_domain != '' and dst_domain != ''"))

# 不做上行扩分区洗牌；如需减少小分片，只合并：
cur = df2.rdd.getNumPartitions()
target = 64  # 你机器 24G/本地执行，可用 32~128 之间；64 是折中
if cur > target:
    df2 = df2.coalesce(target)

(df2
 .write.mode("overwrite")
 .option("sep", "\t")               # 用 TSV，避免域名中出现逗号的问题
 .option("quote", "\u0000")         # 禁用引号（用一个不会出现的字符）
 .option("escape", "\\")            # 反斜杠转义
 .option("multiLine", "false")
 .option("nullValue", r"\N")        # 空值写成 \N，便于 MySQL 导入为 NULL
 .option("header", "false")
 .csv(OUT))

print("[OK] TSV shards written to", OUT)
spark.stop()

#!/usr/bin/env bash
set -euo pipefail

# ===== 可修改区域 =====
DB="cc"
USER="ccapp"
PASS="qwe123!@#"

DIR="/media/usr/pqm/Domain_Time/exp2025-11-03/stage/cc_2025_43_tsv_clean"
TABLE="cc_main_2025_43_raw"

JOBS=6  # 并行导入进程数
# =====================

import_one() {
  local f="$1"
  if [[ -z "$f" ]]; then
    echo "[WARN] $(date '+%F %T') empty filename, skip."
    return 0
  fi
  echo "[INFO] $(date '+%F %T') importing $f"

  mysql --local-infile=1 -u "$USER" -p"$PASS" "$DB" \
    -e "LOAD DATA LOCAL INFILE '$f'
        INTO TABLE $TABLE
        FIELDS TERMINATED BY '\t'
        LINES TERMINATED BY '\n'
        (src_domain, dst_domain, seen_at);"
}

export -f import_one
export USER PASS DB TABLE

# 找出所有分片，用 xargs 并行导入
find "$DIR" -maxdepth 1 -type f -name 'part-*.csv' -print0 \
  | xargs -0 -n1 -P"$JOBS" -I{} bash -c 'import_one "$0"' {}

echo "[INFO] $(date '+%F %T') ALL DONE."

from pathlib import Path

src_dir = Path("/media/usr/pqm/Domain_Time/exp2025-11-03/stage/cc_2025_43_tsv")
out_dir = Path("/media/usr/pqm/Domain_Time/exp2025-11-03/stage/cc_2025_43_tsv_clean")
# out_dir.mkdir(parents=True, exist_ok=True)

files = sorted(src_dir.glob("part-*.csv"))
print(f"[INFO] need to clean {len(files)} files")

for i, src in enumerate(files, 1):
    dst = out_dir / src.name
    print(f"[{i}/{len(files)}] cleaning {src.name} -> {dst.name}")
    with src.open("r", encoding="utf-8", errors="ignore", newline="") as fin, \
         dst.open("w", encoding="utf-8", newline="\n") as fout:
        for line in fin:
            line = (line
                    .replace("\u2028", " ")
                    .replace("\u2029", " ")
                    .replace("\u0085", " "))
            fout.write(line)

print("[INFO] ALL CLEANED OK.")
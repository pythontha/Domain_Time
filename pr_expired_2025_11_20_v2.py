#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import csv
import math
import requests
import sys
import os
from datetime import datetime, timedelta
from collections import defaultdict
from tranco import Tranco

# ================= 配置区域 =================
TRANCO_DIR = "./Tranco_file"
# 默认低权重 (给那些不在 Top 1M 里的普通网站)
DEFAULT_WEIGHT = 0.00001 
DEFAULT_RANK = -1  # -1 代表无排名
# ===========================================

def get_cc_end_date(cc_id):
    """查询 Common Crawl 结束日期"""
    print(f"[*] 正在查询 Common Crawl ({cc_id}) 时间信息...")
    collinfo_url = "https://index.commoncrawl.org/collinfo.json"
    
    try:
        resp = requests.get(collinfo_url, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        
        target_info = None
        for item in data:
            if item.get('id') == cc_id:
                target_info = item
                break
        
        if not target_info:
            print(f"[!] 未找到数据集: {cc_id}")
            sys.exit(1)
            
        end_str = target_info.get('to')
        if "T" in end_str:
            date_part = end_str.split("T")[0]
        else:
            date_part = end_str.split(" ")[0]
            
        end_date = datetime.strptime(date_part, "%Y-%m-%d")
        print(f"    -> 抓取结束日期: {date_part}")
        return end_date

    except Exception as e:
        print(f"[!] 查询失败: {e}")
        sys.exit(1)

def download_and_load_tranco(target_date):
    """
    下载 Tranco 列表并加载到内存
    返回: dict {domain: (weight, rank)}
    """
    if not os.path.exists(TRANCO_DIR):
        os.makedirs(TRANCO_DIR)

    t = Tranco(cache=True, cache_dir=TRANCO_DIR)
    
    max_retries = 7
    current_date = target_date
    list_obj = None

    for i in range(max_retries):
        date_str = current_date.strftime("%Y-%m-%d")
        print(f"[*] 尝试获取 Tranco 列表 ({date_str}) ...")
        try:
            list_obj = t.list(date=date_str)
            print(f"    [Success] 列表 ID: {list_obj.list_id}")
            break
        except Exception:
            print(f"    [-] 无数据，向前回溯...")
            current_date = current_date - timedelta(days=1)
    
    if not list_obj:
        print("[!] 错误: 无法获取 Tranco 列表。")
        sys.exit(1)

    final_date_str = current_date.strftime("%Y-%m-%d")
    save_path = os.path.join(TRANCO_DIR, f"tranco_{final_date_str}.csv")

    if not os.path.exists(save_path):
        print(f"[*] 正在生成标准文件: {save_path} ...")
        with open(save_path, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            # 使用 enumerate 生成排名
            for rank, domain in enumerate(list_obj.top(1000000), 1):
                writer.writerow([rank, domain])
    else:
        print(f"[*] 标准文件已存在: {save_path}，直接使用。")

    print(f"[*] 正在加载数据 (权重 + 排名)...")
    data_map = {}
    with open(save_path, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        for row in reader:
            try:
                rank = int(row[0])
                domain = row[1]
                weight = 1.0 / math.log(rank + 2)
                # 【修改点】同时存储 权重 和 排名
                data_map[domain] = (weight, rank)
            except: continue
            
    return data_map

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cc-id", required=True, help="Common Crawl ID")
    parser.add_argument("--edges", required=True, help="输入的 TSV 边列表")
    parser.add_argument("--out", required=True, help="输出文件路径")
    args = parser.parse_args()

    # 1. 准备数据
    date = get_cc_end_date(args.cc_id)
    # 获取 {domain: (weight, rank)} 字典
    tranco_data = download_and_load_tranco(date)

    # 2. 计算分数
    scores = defaultdict(float)
    counts = defaultdict(int)
    
    # 存储 Top 来源: domain -> list of (weight, src_domain, src_rank)
    top_sources = defaultdict(list)
    
    print(f"[*] 处理引用关系: {args.edges} ...")
    try:
        with open(args.edges, "r", encoding="utf-8") as f:
            reader = csv.reader(f, delimiter="\t")
            for i, row in enumerate(reader):
                if i % 1000000 == 0 and i > 0:
                    print(f"    -> Processed {i} lines...", end="\r")
                
                if len(row) < 2: continue
                src = row[0].strip().lower()
                dst = row[1].strip().lower()
                
                # 获取 (权重, 排名)
                # 如果不在列表里，返回默认值 (0.00001, -1)
                w, r = tranco_data.get(src, (DEFAULT_WEIGHT, DEFAULT_RANK))
                
                # 更新分数
                scores[dst] += w
                counts[dst] += 1
                
                # 更新 Top 列表 (把 rank 也存进去)
                top_sources[dst].append((w, src, r))
                
                # 内存优化：列表过长时截断
                if len(top_sources[dst]) > 10:
                    # 按权重降序
                    top_sources[dst].sort(key=lambda x: x[0], reverse=True)
                    top_sources[dst] = top_sources[dst][:3]

    except FileNotFoundError:
        print(f"[!] 文件未找到: {args.edges}")
        sys.exit(1)

    print(f"\n[*] 写入结果: {args.out}")
    with open(args.out, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, delimiter="\t")
        # 表头
        writer.writerow(["domain", "authority_score", "backlink_count", "top_3_sources_with_rank"])
        
        sorted_domains = sorted(scores.items(), key=lambda x: x[1], reverse=True)
        
        for domain, score in sorted_domains:
            # 获取来源列表
            src_list = top_sources[domain]
            # 最终排序
            src_list.sort(key=lambda x: x[0], reverse=True)
            final_top3 = src_list[:3]
            
            # 【格式化输出】
            # 格式：domain(#rank) 或 domain(N/A)
            formatted_sources = []
            for item in final_top3:
                src_domain = item[1]
                src_rank = item[2]
                
                if src_rank != -1:
                    fmt = f"{src_domain}(#{src_rank})"
                else:
                    fmt = f"{src_domain}(N/A)"
                formatted_sources.append(fmt)
            
            top3_str = ",".join(formatted_sources)
            
            writer.writerow([domain, f"{score:.6f}", counts[domain], top3_str])

    print("[*] 完成。")

if __name__ == "__main__":
    main()
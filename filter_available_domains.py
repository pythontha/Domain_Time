#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import csv
import socket
import whois
import time
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

# ================= 配置区域 =================
INPUT_FILE = "outlink_score_v2.csv"      # 你的评分文件
OUTPUT_FILE = "available_domains.csv"    # 结果输出文件
MAX_WORKERS = 10                         # 并发线程数 (WHOIS不要开太高，容易被封)
# ===========================================

# 线程锁，防止写入冲突
file_lock = threading.Lock()

def check_dns(domain):
    """
    第一层：DNS 解析检查
    返回 True 表示已注册 (因为有IP)，False 表示未知 (无IP，需进一步查WHOIS)
    """
    try:
        socket.gethostbyname(domain)
        return True # 能解析出IP，肯定被注册了
    except socket.gaierror:
        return False # 解析失败 (NXDOMAIN)，可能没注册，也可能只是没解析

def check_whois(domain):
    """
    第二层：WHOIS 查询
    返回 True 表示可注册，False 表示已注册
    """
    try:
        # 针对 .gov 等特殊后缀直接跳过 (无法注册)
        if domain.endswith(".gov") or domain.endswith(".edu"):
            return False

        w = whois.whois(domain)
        
        # 检查关键字段
        # 如果有 creation_date，说明被注册了
        if w.creation_date:
            return False
        
        #有些注册局返回的格式很怪，如果 status 是 list 且含有 active 也算注册
        if w.status:
            if isinstance(w.status, list):
                for s in w.status:
                    if "active" in s.lower() or "prohibited" in s.lower():
                        return False
            elif "active" in w.status.lower() or "prohibited" in w.status.lower():
                return False
                
        # 如果以上都没命中，可能是 None，倾向于判定为可注册，但需要人工复核
        # 很多时候 whois 库查不到会抛出异常，走到 except
        return True

    except Exception as e:
        err_msg = str(e).lower()
        # 典型的“未找到”报错信息
        if "no match" in err_msg or "not found" in err_msg or "no data found" in err_msg:
            return True
        return False # 其他网络错误，保守起见不算可注册

def process_domain(row):
    """
    处理单行数据
    """
    if not row or len(row) < 1: return None
    
    # 假设第一列是域名 (根据你的截图)
    # 你的文件可能是空格或Tab分隔，代码里做自适应
    raw_line = row[0] 
    # 如果 row 是 list，取第一个；如果是字符串，直接用
    
    # 解析 CSV 行
    domain = row[0].strip()
    
    # 1. DNS 初筛 (速度快)
    if check_dns(domain):
        # 有 IP -> 已注册 -> 跳过
        return None
    
    # 2. WHOIS 精查 (速度慢，需限流)
    # 稍微 sleep 一下，防止并发太快被封 43 端口
    time.sleep(1) 
    
    if check_whois(domain):
        return row # 返回原始行数据
    
    return None

def main():
    print(f"[*] 开始筛选可注册域名...")
    print(f"[*] 输入文件: {INPUT_FILE}")
    
    # 识别分隔符：你的截图看起来像 Tab 或者不定长空格
    # 我们先尝试用 Tab 读取，因为之前的脚本是用 TSV 输出的
    delimiter_char = '\t' 
    
    # 读取所有数据
    rows = []
    try:
        with open(INPUT_FILE, 'r', encoding='utf-8') as f:
            # 自动探测分隔符 (可选，或者强制 \t)
            sample = f.read(1024)
            f.seek(0)
            if '\t' in sample:
                delimiter_char = '\t'
            else:
                delimiter_char = ' ' # 或者是逗号，视情况而定
            
            reader = csv.reader(f, delimiter=delimiter_char)
            header = next(reader, None) # 跳过表头
            for line in reader:
                # 过滤空行或格式错误的行
                if line and len(line) >= 2:
                    rows.append(line)
    except FileNotFoundError:
        print(f"[!] 找不到文件: {INPUT_FILE}")
        return

    print(f"[*] 共加载 {len(rows)} 个待检测域名。")
    print(f"[*] 启动 {MAX_WORKERS} 个线程进行筛选 (DNS + WHOIS)...")

    available_count = 0
    checked_count = 0
    
    # 写入文件头
    with open(OUTPUT_FILE, 'w', encoding='utf-8', newline='') as f:
        writer = csv.writer(f, delimiter='\t') # 输出统一用 Tab
        if header:
            writer.writerow(header)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_row = {executor.submit(process_domain, row): row for row in rows}
        
        for future in as_completed(future_to_row):
            checked_count += 1
            result_row = future.result()
            
            if result_row:
                available_count += 1
                domain = result_row[0]
                score = result_row[1]
                print(f"[FOUND] {domain} (Score: {score}) 可能可注册！")
                
                # 立即写入结果
                with file_lock:
                    with open(OUTPUT_FILE, 'a', encoding='utf-8', newline='') as f:
                        writer = csv.writer(f, delimiter='\t')
                        writer.writerow(result_row)
            
            # 进度打印
            if checked_count % 100 == 0:
                print(f"[*] 进度: {checked_count}/{len(rows)} | 发现可用: {available_count}", end='\r')

    print(f"\n\n[*] 筛选完成！")
    print(f"[*] 总共发现 {available_count} 个潜在可注册域名。")
    print(f"[*] 结果已保存至: {OUTPUT_FILE}")
    print("[!] 提示：脚本判断仅供参考，请在注册前务必去注册商官网复核。")

if __name__ == "__main__":
    main()
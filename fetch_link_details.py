#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
过期域名外链详细信息提取工具

功能：
1. 从已有的评分文件中读取过期域名列表
2. 使用 Common Crawl Index API 查询引用这些域名的页面
3. 使用 HTTP Range 请求获取 WARC 片段（节省流量）
4. 解析 HTML 提取链接的详细位置信息

输出字段：
- expired_domain: 过期域名
- source_url: 引用来源的完整 URL
- link_tag: 链接标签类型 (a/img/script/link/iframe 等)
- href: 链接的 href/src 属性值
- anchor_text: 锚文本（仅 <a> 标签）
- surrounding_text: 链接周围的文本上下文
"""

import argparse
import csv
import gzip
import io
import json
import re
import sys
import time
from html.parser import HTMLParser
from urllib.parse import urlparse, urljoin

import requests

# ==================== 配置 ====================
CC_INDEX_URL = "https://index.commoncrawl.org/{cc_id}-index"
CC_DATA_URL = "https://data.commoncrawl.org/{filename}"
DEFAULT_TIMEOUT = 30
MAX_RETRIES = 3
RETRY_DELAY = 2
# ==============================================


class LinkExtractor(HTMLParser):
    """从 HTML 中提取包含目标域名的链接信息"""
    
    def __init__(self, target_domain: str):
        super().__init__()
        self.target_domain = target_domain.lower()
        self.links = []
        self.current_tag = None
        self.current_attrs = {}
        self.current_text = []
        self.in_target_link = False
        self.text_buffer = []  # 存储页面文本用于上下文提取
        self.position = 0
        
    def handle_starttag(self, tag, attrs):
        attrs_dict = dict(attrs)
        
        # 检查链接类标签
        link_attrs = {
            'a': 'href',
            'img': 'src',
            'script': 'src',
            'link': 'href',
            'iframe': 'src',
            'video': 'src',
            'audio': 'src',
            'source': 'src',
            'embed': 'src',
            'object': 'data',
        }
        
        if tag in link_attrs:
            url_attr = link_attrs[tag]
            url_value = attrs_dict.get(url_attr, '')
            
            if url_value and self._contains_target(url_value):
                self.current_tag = tag
                self.current_attrs = attrs_dict
                self.in_target_link = True
                self.current_text = []
                
    def handle_endtag(self, tag):
        if self.in_target_link and tag == self.current_tag:
            # 获取上下文（前后各50个字符）
            full_text = ' '.join(self.text_buffer)
            context_start = max(0, len(full_text) - 100)
            surrounding = full_text[context_start:] if full_text else ''
            
            link_attrs = {
                'a': 'href', 'img': 'src', 'script': 'src',
                'link': 'href', 'iframe': 'src', 'video': 'src',
                'audio': 'src', 'source': 'src', 'embed': 'src', 'object': 'data',
            }
            
            self.links.append({
                'tag': self.current_tag,
                'href': self.current_attrs.get(link_attrs.get(self.current_tag, 'href'), ''),
                'anchor_text': ' '.join(self.current_text).strip(),
                'surrounding_text': surrounding.strip()[-200:],  # 限制长度
                'attrs': self.current_attrs,
            })
            
            self.in_target_link = False
            self.current_tag = None
            self.current_attrs = {}
            self.current_text = []
            
    def handle_data(self, data):
        text = data.strip()
        if text:
            self.text_buffer.append(text)
            # 限制缓冲区大小
            if len(self.text_buffer) > 50:
                self.text_buffer = self.text_buffer[-30:]
                
        if self.in_target_link:
            self.current_text.append(data)
            
    def _contains_target(self, url: str) -> bool:
        """检查 URL 是否包含目标域名"""
        try:
            parsed = urlparse(url)
            host = parsed.netloc.lower()
            return self.target_domain in host
        except:
            return self.target_domain in url.lower()


def create_session() -> requests.Session:
    """创建带有重试机制的 HTTP 会话"""
    session = requests.Session()
    session.headers.update({
        'User-Agent': 'Mozilla/5.0 (ExpiredDomainAnalyzer/1.0)'
    })
    adapter = requests.adapters.HTTPAdapter(
        pool_connections=10,
        pool_maxsize=10,
        max_retries=3
    )
    session.mount('https://', adapter)
    session.mount('http://', adapter)
    return session


def query_cc_index(session: requests.Session, domain: str, cc_id: str, max_results: int = 100) -> list:
    """
    通过 Common Crawl Index API 查询引用目标域名的页面
    
    Args:
        session: HTTP 会话
        domain: 要查询的域名
        cc_id: Common Crawl ID (如 CC-MAIN-2025-43)
        max_results: 最大返回结果数
        
    Returns:
        索引记录列表
    """
    index_url = CC_INDEX_URL.format(cc_id=cc_id)
    
    # 使用通配符查询包含该域名的 URL
    params = {
        'url': f'*.{domain}/*',
        'output': 'json',
        'limit': max_results,
    }
    
    results = []
    
    for attempt in range(MAX_RETRIES):
        try:
            resp = session.get(index_url, params=params, timeout=DEFAULT_TIMEOUT)
            resp.raise_for_status()
            
            # 每行是一个 JSON 对象
            for line in resp.text.strip().split('\n'):
                if line:
                    try:
                        record = json.loads(line)
                        results.append(record)
                    except json.JSONDecodeError:
                        continue
            break
            
        except requests.exceptions.RequestException as e:
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY * (attempt + 1))
                continue
            print(f"[WARN] Index query failed for {domain}: {e}", file=sys.stderr)
            
    return results


def query_backlinks_from_db(domain: str, db_config: dict = None) -> list:
    """
    从现有数据库中查询引用该域名的来源
    这样可以知道哪些 src_domain 引用了目标域名，然后再去 CC Index 查询详情
    
    Args:
        domain: 目标过期域名
        db_config: 数据库配置
        
    Returns:
        来源域名列表
    """
    # 如果提供了数据库配置，从数据库查询
    # 否则返回空列表，直接使用 CC Index
    return []


def fetch_warc_range(session: requests.Session, filename: str, offset: int, length: int) -> bytes:
    """
    使用 HTTP Range 请求获取 WARC 文件的指定片段
    
    Args:
        session: HTTP 会话
        filename: WARC 文件名（相对路径）
        offset: 起始偏移量（字节）
        length: 读取长度（字节）
        
    Returns:
        WARC 片段内容（已解压）
    """
    url = CC_DATA_URL.format(filename=filename)
    
    # 设置 Range 请求头
    headers = {
        'Range': f'bytes={offset}-{offset + length - 1}'
    }
    
    for attempt in range(MAX_RETRIES):
        try:
            resp = session.get(url, headers=headers, timeout=DEFAULT_TIMEOUT * 2)
            
            if resp.status_code not in (200, 206):
                resp.raise_for_status()
                
            content = resp.content
            
            # 如果是 gzip 压缩的，解压
            if filename.endswith('.gz'):
                try:
                    content = gzip.decompress(content)
                except:
                    # 可能只是片段，尝试按原样返回
                    pass
                    
            return content
            
        except requests.exceptions.RequestException as e:
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY * (attempt + 1))
                continue
            print(f"[WARN] Range fetch failed for {filename}: {e}", file=sys.stderr)
            return b''
            
    return b''


def extract_html_from_warc(warc_content: bytes) -> str:
    """从 WARC 片段中提取 HTML 内容"""
    try:
        content_str = warc_content.decode('utf-8', errors='replace')
    except:
        content_str = warc_content.decode('latin-1', errors='replace')
        
    # 查找 HTML 内容（在 HTTP 响应头之后）
    # WARC 格式：WARC头 + 空行 + HTTP响应头 + 空行 + 响应体
    parts = re.split(r'\r?\n\r?\n', content_str, maxsplit=2)
    
    if len(parts) >= 3:
        return parts[2]
    elif len(parts) >= 2:
        return parts[1]
    else:
        return content_str


def extract_links_from_html(html: str, target_domain: str) -> list:
    """
    从 HTML 中提取指向目标域名的链接详情
    
    Args:
        html: HTML 内容
        target_domain: 目标域名
        
    Returns:
        链接信息列表
    """
    extractor = LinkExtractor(target_domain)
    
    try:
        extractor.feed(html)
    except Exception as e:
        print(f"[WARN] HTML parse error: {e}", file=sys.stderr)
        
    return extractor.links


def load_src_domains_for_target(edges_file: str, target_domain: str, max_sources: int = 50) -> list:
    """
    从已有的边文件中加载引用目标域名的来源域名列表
    
    Args:
        edges_file: 边文件路径（TSV格式：src_domain, dst_domain）
        target_domain: 目标过期域名
        max_sources: 最大来源数
        
    Returns:
        来源域名列表
    """
    src_domains = []
    
    try:
        with open(edges_file, 'r', encoding='utf-8') as f:
            reader = csv.reader(f, delimiter='\t')
            for row in reader:
                if len(row) >= 2:
                    src = row[0].strip().lower()
                    dst = row[1].strip().lower()
                    if dst == target_domain.lower() and src:
                        src_domains.append(src)
                        if len(src_domains) >= max_sources:
                            break
    except FileNotFoundError:
        print(f"[WARN] Edges file not found: {edges_file}", file=sys.stderr)
        
    return src_domains


def query_source_page(session: requests.Session, src_domain: str, cc_id: str) -> list:
    """
    查询来源域名在 CC Index 中的记录
    
    Args:
        session: HTTP 会话
        src_domain: 来源域名
        cc_id: Common Crawl ID
        
    Returns:
        索引记录列表
    """
    index_url = CC_INDEX_URL.format(cc_id=cc_id)
    
    # 查询该域名的页面（使用通配符，只获取状态200的页面）
    params = {
        'url': f'*.{src_domain}/*',
        'output': 'json',
        'filter': 'status:200',
        'limit': 5,  # 多取几个，找到有链接的页面
    }
    
    results = []
    
    for attempt in range(MAX_RETRIES):
        try:
            resp = session.get(index_url, params=params, timeout=DEFAULT_TIMEOUT)
            
            if resp.status_code == 404:
                return []
                
            resp.raise_for_status()
            
            for line in resp.text.strip().split('\n'):
                if line:
                    try:
                        results.append(json.loads(line))
                    except json.JSONDecodeError:
                        continue
            break
            
        except requests.exceptions.RequestException as e:
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY * (attempt + 1))
                continue
            return []
            
    return results


def process_expired_domain(session: requests.Session, domain: str, cc_id: str, 
                           edges_file: str = None, max_sources: int = 50) -> list:
    """
    处理单个过期域名，获取其外链详情
    
    策略：
    1. 从已有边数据中获取引用该域名的来源域名列表
    2. 对每个来源域名查询 CC Index 获取其页面位置
    3. 下载页面 HTML，提取指向目标域名的链接详情
    
    Args:
        session: HTTP 会话
        domain: 过期域名
        cc_id: Common Crawl ID
        edges_file: 边文件路径
        max_sources: 最大来源数
        
    Returns:
        链接详情列表
    """
    results = []
    
    print(f"[*] Processing: {domain}", flush=True)
    
    # 从边文件加载引用该域名的来源域名
    if edges_file:
        src_domains = load_src_domains_for_target(edges_file, domain, max_sources)
        print(f"    Found {len(src_domains)} source domains from edges file", flush=True)
    else:
        src_domains = []
        
    # 如果没有边文件，尝试直接查询（备用方案）
    if not src_domains:
        print(f"    No edges file, falling back to direct CC Index query", flush=True)
        records = query_cc_index(session, domain, cc_id, max_results=max_sources)
        for record in records[:max_sources]:
            try:
                filename = record.get('filename', '')
                offset = int(record.get('offset', 0))
                length = int(record.get('length', 0))
                source_url = record.get('url', '')
                
                if not filename or not length:
                    continue
                    
                warc_content = fetch_warc_range(session, filename, offset, length)
                if not warc_content:
                    continue
                    
                html = extract_html_from_warc(warc_content)
                if not html:
                    continue
                    
                links = extract_links_from_html(html, domain)
                
                for link in links:
                    results.append({
                        'expired_domain': domain,
                        'source_url': source_url,
                        'link_tag': link['tag'],
                        'href': link['href'],
                        'anchor_text': link['anchor_text'],
                        'surrounding_text': link['surrounding_text'],
                    })
            except Exception as e:
                continue
        return results
    
    # 对每个来源域名查询 CC Index 并提取链接
    processed = 0
    for src_domain in src_domains:
        if processed >= max_sources:
            break
            
        try:
            # 查询来源页面在 CC 中的位置
            records = query_source_page(session, src_domain, cc_id)
            if not records:
                continue
                
            # 遍历每个页面记录
            found_links = False
            for record in records:
                filename = record.get('filename', '')
                offset = int(record.get('offset', 0))
                length = int(record.get('length', 0))
                source_url = record.get('url', '')
                
                if not filename or not length:
                    continue
                    
                # 获取 WARC 片段
                warc_content = fetch_warc_range(session, filename, offset, length)
                if not warc_content:
                    continue
                    
                # 提取 HTML
                html = extract_html_from_warc(warc_content)
                if not html:
                    continue
                    
                # 提取指向目标域名的链接
                links = extract_links_from_html(html, domain)
                
                for link in links:
                    results.append({
                        'expired_domain': domain,
                        'source_url': source_url,
                        'source_domain': src_domain,
                        'link_tag': link['tag'],
                        'href': link['href'],
                        'anchor_text': link['anchor_text'],
                        'surrounding_text': link['surrounding_text'],
                    })
                    found_links = True
                    
            if found_links:
                processed += 1
            
        except Exception as e:
            print(f"[WARN] Error processing {src_domain}: {e}", file=sys.stderr)
            continue
            
    return results


def load_domains_from_score_file(filepath: str, top_n: int = None, min_score: float = None) -> list:
    """
    从评分文件加载域名列表
    
    Args:
        filepath: 评分文件路径
        top_n: 只取前 N 个
        min_score: 最小分数阈值
        
    Returns:
        域名列表
    """
    domains = []
    
    with open(filepath, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f, delimiter='\t')
        
        for row in reader:
            domain = row.get('domain', '').strip()
            score = float(row.get('authority_score', 0))
            
            if min_score and score < min_score:
                continue
                
            if domain:
                domains.append((domain, score))
                
            if top_n and len(domains) >= top_n:
                break
                
    return [d[0] for d in domains]


def main():
    parser = argparse.ArgumentParser(
        description='提取过期域名的外链详细信息（来源URL、链接位置、锚文本等）'
    )
    parser.add_argument('--domains', required=True,
                        help='输入文件：评分CSV或域名列表（每行一个域名）')
    parser.add_argument('--cc-id', required=True,
                        help='Common Crawl ID，如 CC-MAIN-2025-43')
    parser.add_argument('--out', required=True,
                        help='输出CSV文件路径')
    parser.add_argument('--edges', default=None,
                        help='边文件路径（TSV格式：src_domain, dst_domain）用于查找引用来源')
    parser.add_argument('--top-n', type=int, default=None,
                        help='只处理前N个域名')
    parser.add_argument('--min-score', type=float, default=None,
                        help='最小分数阈值')
    parser.add_argument('--max-sources', type=int, default=20,
                        help='每个域名最多查询的来源数（默认20）')
    
    args = parser.parse_args()
    
    # 加载域名列表
    if args.domains.endswith('.csv') or args.domains.endswith('.tsv'):
        domains = load_domains_from_score_file(args.domains, args.top_n, args.min_score)
    else:
        with open(args.domains, 'r') as f:
            domains = [line.strip() for line in f if line.strip()]
            if args.top_n:
                domains = domains[:args.top_n]
                
    print(f"[*] Loaded {len(domains)} domains to process", flush=True)
    
    # 创建 HTTP 会话
    session = create_session()
    
    # 处理每个域名
    all_results = []
    
    for i, domain in enumerate(domains):
        print(f"[{i+1}/{len(domains)}] {domain}", flush=True)
        
        results = process_expired_domain(
            session, domain, args.cc_id, args.edges, args.max_sources
        )
        all_results.extend(results)
        
        # 避免请求过快
        time.sleep(0.5)
        
    # 写入输出文件
    print(f"\n[*] Writing {len(all_results)} records to {args.out}", flush=True)
    
    with open(args.out, 'w', encoding='utf-8', newline='') as f:
        fieldnames = [
            'expired_domain', 'source_domain', 'source_url', 'link_tag', 
            'href', 'anchor_text', 'surrounding_text'
        ]
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter='\t')
        writer.writeheader()
        
        for row in all_results:
            # 清理换行符
            for key in row:
                if isinstance(row[key], str):
                    row[key] = row[key].replace('\n', ' ').replace('\r', ' ').replace('\t', ' ')
            writer.writerow(row)
            
    print(f"[*] Done!", flush=True)


if __name__ == '__main__':
    main()

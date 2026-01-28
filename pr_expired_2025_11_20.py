#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
带 Tranco 先验的加权 PageRank 计算脚本

- 输入：
    1) 边列表 TSV: src_domain \t dst_domain
    2) Tranco CSV:  rank,domain,...
    3) （可选）过期域名列表 TXT: 一行一个域名
- 输出：
    TSV: domain, score, tranco_rank(or -1), in_deg, out_deg, is_expired(0/1)

算法：
    w(u,v) = f(rank(u)),  f(r) = 1 / log(r + 1)
    PR(v)  = (1 - alpha) * p_v
             + alpha * Σ_{u∈In(v)} PR(u) * w(u,v) / Σ_{t∈Out(u)} w(u,t)
    p_v 默认为均匀分布
"""

import argparse
import csv
import math
from collections import defaultdict

# ========== 工具函数 ==========

def load_edges(path):
    """读取边列表，返回 (edges, nodes_set, in_deg, out_deg)
       edges: list[(src, dst)]
    """
    edges = []
    nodes = set()
    in_deg = defaultdict(int)
    out_deg = defaultdict(int)

    with open(path, "r", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter="\t")
        for row in reader:
            if not row or len(row) < 2:
                continue
            src = row[0].strip()
            dst = row[1].strip()
            if not src or not dst:
                continue
            edges.append((src, dst))
            nodes.add(src)
            nodes.add(dst)
            out_deg[src] += 1
            in_deg[dst] += 1

    return edges, nodes, in_deg, out_deg


def load_tranco(path):
    """读取 Tranco 列表，返回 (rank_dict, R_max)"""
    tranco_rank = {}
    r_max = 0
    with open(path, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        for row in reader:
            if not row:
                continue
            try:
                r = int(row[0])
            except ValueError:
                # 可能是表头
                continue
            domain = row[1].strip().lower()
            if domain:
                tranco_rank[domain] = r
                if r > r_max:
                    r_max = r
    return tranco_rank, r_max



def load_expired(path):
    """读取过期域名列表，返回 set"""
    expired = set()
    if not path:
        return expired
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            d = line.strip().lower()
            if d:
                expired.add(d)
    return expired


def tranco_weight(rank, R_max, w_min=1e-6):
    """
    新公式：
        f(rank) = 1 - log(rank) / log(R_max + 1)
    未出现( rank is None ) 或非法时，返回一个很小的权重 w_min
    """
    if rank is None or rank <= 0 or R_max <= 0:
        return w_min

    num = math.log(rank)
    den = math.log(R_max + 1.0)
    if den == 0:
        return w_min

    val = 1.0 - num / den
    # 理论上在 (0,1] 内，为安全做个裁剪
    if val <= 0:
        return w_min
    return val



# ========== 主 PageRank 计算 ==========

def compute_weighted_pagerank(edges,
                              nodes,
                              tranco_rank,
                              R_max,
                              alpha=0.85,
                              max_iter=100,
                              tol=1e-8,
                              w_min=1e-6):
    """
    按截图中的带权 PageRank 公式迭代计算 PR 值。
    输入：
        edges: list[(src, dst)]    逻辑边（可以含重复）
        nodes: set[domain_str]
        tranco_rank: dict[domain] -> rank
    返回：
        pr: dict[domain] -> score
    """

    # 构造邻接表
    out_neighbors = defaultdict(list)
    in_neighbors = defaultdict(list)
    for src, dst in edges:
        out_neighbors[src].append(dst)
        in_neighbors[dst].append(src)

    # 所有节点列表
    nodes = list(nodes)
    N = len(nodes)
    if N == 0:
        return {}

    # 节点 -> 索引
    idx = {node: i for i, node in enumerate(nodes)}

    # Tranco 质量权重 q[u] = f(rank(u))
    q = [0.0] * N
    for i, node in enumerate(nodes):
        r = tranco_rank.get(node.lower())
        q[i] = tranco_weight(r, R_max, w_min=w_min)

    # 每个节点的出边总权重 Σ_{t∈Out(u)} w(u,t)
    # 由于 w(u,v) 只依赖于 u，所以 sum_w_out(u) = q[u] * out_deg(u)
    sum_w_out = [0.0] * N
    for u in nodes:
        i = idx[u]
        deg = len(out_neighbors[u])
        if deg > 0:
            sum_w_out[i] = q[i] * deg
        else:
            sum_w_out[i] = 0.0

    # 初始化 PR & personalization p_v (均匀)
    pr = [1.0 / N] * N
    p = [1.0 / N] * N

    # 迭代
    for it in range(max_iter):
        new_pr = [0.0] * N

        # 先加 (1 - alpha) * p_v
        base = (1.0 - alpha)
        for i in range(N):
            new_pr[i] = base * p[i]

        # 处理有出边的节点
        dangling_mass = 0.0
        for u in nodes:
            i = idx[u]
            if sum_w_out[i] == 0.0:
                # Dangling node，后面统一处理
                dangling_mass += pr[i]
                continue

            contrib_factor = alpha * pr[i] / sum_w_out[i]
            if contrib_factor == 0.0:
                continue

            w_u = q[i]  # w(u,v) 中关于 u 的部分

            for v in out_neighbors[u]:
                j = idx[v]
                # PR(v) += alpha * PR(u) * w(u,v) / Σ_out(u)w(u,t)
                #      = alpha * PR(u) * q[u] / (q[u] * deg_out(u))
                # 这里为了兼容将来想把 w(u,v) 做成和 v 相关，也按通式写
                new_pr[j] += contrib_factor * w_u

        # 将 dangling 质量按 p_v 分配
        if dangling_mass > 0.0:
            dm = alpha * dangling_mass
            for i in range(N):
                new_pr[i] += dm * p[i]

        # 检查收敛
        diff = sum(abs(new_pr[i] - pr[i]) for i in range(N))
        pr = new_pr

        # 也可以打印一下迭代信息方便观察
        # print(f"[iter {it}] diff={diff:.3e}")
        if diff < tol:
            # print(f"Converged at iter {it}, diff={diff:.3e}")
            break

    # 输出 dict[domain] -> score
    return {node: pr[idx[node]] for node in nodes}


# ========== CLI ==========

def main():
    ap = argparse.ArgumentParser(
        description="Tranco 加权 PageRank (基于引用边 src->dst)")
    
    ap.add_argument("--alpha", type=float, default=0.85,
                    help="PageRank 阻尼系数 alpha, 默认 0.85")
    ap.add_argument("--out", required=True,
                    help="输出 TSV 文件路径")
    args = ap.parse_args()


    args_edges = "./pr_edges_2025_11_20.tsv"
    print("[INFO] 读取边列表:", args_edges)

    edges, nodes, in_deg, out_deg = load_edges(args_edges)
    print(f"[INFO] 边数: {len(edges)}, 节点数: {len(nodes)}")

    args_tranco = "./tranco_QW734.csv"
    print("[INFO] 读取 Tranco:", args_tranco)
    tranco_rank, R_max = load_tranco(args_tranco)
    print(f"[INFO] Tranco 记录数: {len(tranco_rank)}, 最大名次 R_max={R_max}")


    args_expired = "/media/usr/pqm/Domain_Time/CZDS_data/reports/20251120/removed_all.txt"
    expired = load_expired(args_expired)
    if expired:
        print(f"[INFO] 过期域名数: {len(expired)}")

    print("[INFO] 开始计算加权 PageRank ...")
    pr = compute_weighted_pagerank(
        edges, nodes, tranco_rank, R_max, alpha=args.alpha)

    print("[INFO] 写出结果:", args.out)
    with open(args.out, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter="\t")
        # 表头
        w.writerow(["domain", "pr_score",
                    "tranco_rank", "in_deg", "out_deg", "is_expired"])
        for domain, score in sorted(pr.items(),
                                    key=lambda x: x[1],
                                    reverse=True):
            r = tranco_rank.get(domain.lower(), -1)
            indeg = in_deg.get(domain, 0)
            outdeg = out_deg.get(domain, 0)
            is_exp = 1 if domain.lower() in expired else 0
            w.writerow([domain, f"{score:.8e}",
                        r, indeg, outdeg, is_exp])

    print("[INFO] DONE.")


if __name__ == "__main__":
    main()

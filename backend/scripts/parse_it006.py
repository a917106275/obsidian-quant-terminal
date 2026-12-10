"""解析 IT-006 策略模块示例库.html → 结构化 JSON。

三层模型：总模块(12) → 做法族 → 做法(293)，每种做法含内部组件组成图(node flow + output)。
输出：it006_registry.json（供后端 module_registry 权威注册用）。
"""
import html
import json
import re
import sys
from pathlib import Path

DOC = Path(sys.argv[1] if len(sys.argv) > 1 else
    "AGENT工作台交付文档_IT010升级/IT006_策略模块示例库.html")

# IT-231 · 全量 A 股数据迁移外盘后，it006_registry.json 随 data 目录迁至外盘 quant-backend_data/
OUT = Path("data/it006_registry.json")


def strip_tags(s):
    s = re.sub(r"<[^>]+>", "", s)
    return html.unescape(s).strip()


def clean_space(s):
    return re.sub(r"\s+", " ", s).strip()


def parse():
    txt = DOC.read_text(encoding="utf-8")
    # 按 section 切模块
    sections = re.split(r'<section>', txt)[1:]
    modules = []
    for sec in sections:
        # 模块头
        m = re.search(r'<div class="sec-head">.*?<b>(.*?)</b>.*?</div>', sec, re.S)
        if not m:
            continue
        mod_name = strip_tags(m.group(1))
        cnt = re.search(r'穷举\s*(\d+)\s*种做法', sec)
        mod_count = int(cnt.group(1)) if cnt else 0
        # 唯一职责 job
        job = re.search(r'<div class="job">(.*?)</div>', sec, re.S)
        job_text = clean_space(strip_tags(job.group(1))) if job else ""

        # 做法族
        families = []
        # 用 group 切分
        parts = re.split(r'<div class="group">', sec)[1:]
        for i, part in enumerate(parts):
            gm = re.match(r'(.*?)</div>', part, re.S)
            if not gm:
                continue
            ghead = clean_space(strip_tags(gm.group(1)))
            # 提取做法族字母与名称
            fm = re.match(r'做法族\s*([A-Z○◎])\s*[·.\s](.*)', ghead)
            fam_letter = fm.group(1) if fm else "?"
            fam_name = fm.group(2) if fm else ghead
            # 去掉末尾的 "——说明"
            fam_desc = ""
            if "——" in fam_name:
                fam_name, fam_desc = fam_name.split("——", 1)
            fam_name = clean_space(fam_name)
            fam_desc = clean_space(fam_desc)

            # 做法卡片
            practices = []
            for card in re.findall(r'<div class="p-card">(.*?)</div>\s*</div>', part, re.S):
                p = {}
                idx = re.search(r'p-idx[^>]*>(.*?)<', card)
                p["idx"] = clean_space(strip_tags(idx.group(1))) if idx else ""
                nm = re.search(r'p-nm[^>]*>(.*?)<', card)
                p["name"] = clean_space(strip_tags(nm.group(1))) if nm else ""
                goal = re.search(r'p-goal[^>]*>(.*?)<', card)
                p["goal"] = clean_space(strip_tags(goal.group(1))) if goal else ""
                plain = re.search(r'p-plain[^>]*>(.*?)</div>', card, re.S)
                p["plain"] = clean_space(strip_tags(plain.group(1))) if plain else ""
                # 组件组成图
                p["flow"] = []
                for node in re.findall(r'<span class="pn (ex|new|gen)">(.*?)</span>', card):
                    p["flow"].append({"tag": node[0], "label": clean_space(strip_tags(node[1]))})
                outm = re.search(r'<span class="out">(.*?)</span>', card, re.S)
                p["output"] = clean_space(strip_tags(outm.group(1))) if outm else ""
                if p["name"]:
                    practices.append(p)

            if practices:
                families.append({
                    "letter": fam_letter,
                    "name": fam_name,
                    "desc": fam_desc,
                    "practices": practices,
                })

        # 跳过末尾汇总段（做法族为 0）
        if families:
            modules.append({
                "name": mod_name,
                "count": mod_count,
                "job": job_text,
                "families": families,
            })

    return modules


def main():
    modules = parse()
    total_p = sum(len(f["practices"]) for mo in modules for f in mo["families"])
    total_f = sum(len(mo["families"]) for mo in modules)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(modules, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"模块数={len(modules)} 做法族={total_f} 做法数={total_p}")
    for mo in modules:
        print(f"  {mo['name']}: 做法族{len(mo['families'])} 做法{sum(len(f['practices']) for f in mo['families'])}")
        for f in mo["families"]:
            print(f"    {f['letter']}.{f['name']} ({len(f['practices'])})")


if __name__ == "__main__":
    main()
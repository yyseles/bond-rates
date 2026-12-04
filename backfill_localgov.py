# -*- coding: utf-8 -*-
"""回填中债地方政府债收益率曲线历史数据（1~30Y 全部整数年期限，官方单一口径）。

数据源: searchYc 接口，两个曲线 ID 必须成对传（单传返回空）：
  025cf9c9e1b64a4886b727ce8eb50249,998183ff8c00f640018c32d4721a0d16
历史起点约 2022-03（曲线发布起点），此前的日期无数据即跳过不落库。
输出: data_localgov.json  {terms:['1Y'..'30Y'], dates:[...], rows:[[30个值], ...]}
日历: 以 data.json（国债即期）交易日为准。
支持断点续跑：仅抓取文件中尚无数据的日期。失败日期记录到 _localgov_missing.json。
"""
import json
import os
import time
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

URL = "https://yield.chinabond.com.cn/cbweb-mn/yc/searchYc"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Referer": "https://yield.chinabond.com.cn/cbweb-mn/yield_main?locale=zh_CN",
    "Content-Type": "application/x-www-form-urlencoded",
}
LOCALGOV_IDS = "025cf9c9e1b64a4886b727ce8eb50249,998183ff8c00f640018c32d4721a0d16"

OUT_FILE = "data_localgov.json"
MISSING_FILE = "_localgov_missing.json"
TERMS = list(range(1, 31))  # 1~30 整数年

MAX_RETRIES = 4
RETRY_DELAY = 2.0
WORKERS = 4
MIN_POINTS = 25  # 整数年点数下限（30 个全齐为正常，早期可能略少）


def fetch_curve(date):
    """抓取指定日期地方债曲线 1~30Y 整数年利率(%)。返回 dict 或 None(无数据) 或 'FAIL'。"""
    params = {
        "xyzSelect": "txy", "workTimes": date, "dxbj": "0",
        "qxll": "0", "yqqxN": "N", "yqqxK": "K",
        "ycDefIds": LOCALGOV_IDS, "locale": "zh_CN",
    }
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.post(URL, data=params, headers=HEADERS, timeout=30)
            r.raise_for_status()
            data = r.json()
            if not data:
                time.sleep(RETRY_DELAY)
                continue
            result = {}
            for tenor, val in (data[0].get("seriesData") or []):
                if abs(tenor - round(tenor)) < 1e-6 and 1 <= tenor <= 30:
                    result[int(tenor)] = round(float(val), 6)
            if len(result) >= MIN_POINTS:
                return result
            if result:
                return result  # 有数据但整数年点偏少（早期），仍接受
            time.sleep(RETRY_DELAY)  # 曲线存在但无整数点，重试
        except Exception:
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY)
    return "FAIL"


def load(path):
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"dates": [], "terms": [f"{t}Y" for t in TERMS], "rows": []}


def main():
    ref = load("data.json")["dates"]
    if not ref:
        print("data.json 无日历")
        sys.exit(1)
    # 曲线 2022-03 起才有数据：只扫 2022-01-01 之后的日期，避免 2008~2021 无数据日空转重试
    ref = [d for d in ref if d >= "2022-01-01"]
    cur = load(OUT_FILE)
    have = set(cur["dates"])
    todo = [d for d in ref if d not in have]
    print(f"日历(2022-01起) {len(ref)} 天 ( {ref[0]}~{ref[-1]} )，已 {len(have)} 天，待补 {len(todo)} 天")

    results = {}  # date -> dict / None / 'FAIL'
    done = [0]

    def work(date):
        return date, fetch_curve(date)

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = [ex.submit(work, d) for d in todo]
        for fut in as_completed(futs):
            date, out = fut.result()
            results[date] = out
            done[0] += 1
            if done[0] % 100 == 0 or done[0] == len(todo):
                rate = done[0] / max(time.time() - t0, 1)
                eta = (len(todo) - done[0]) / max(rate, 0.1) / 60
                print(f"  进度 {done[0]}/{len(todo)}  ({rate:.1f} req/s, ETA {eta:.0f} min)", flush=True)

    # 合并：None(曲线未发布)与 FAIL 都不落库，仅 FAIL 记缺失清单
    missing = []
    rows = dict(zip(cur["dates"], cur["rows"]))
    added = 0
    for date, out in results.items():
        if out == "FAIL":
            missing.append(date)
        elif isinstance(out, dict):
            rows[date] = [out.get(t) for t in TERMS]
            added += 1
    dates = sorted(rows.keys())
    outj = {"terms": [f"{t}Y" for t in TERMS], "dates": dates, "rows": [rows[x] for x in dates]}
    with open(OUT_FILE, "w", encoding="utf-8") as f:
        json.dump(outj, f, ensure_ascii=False)
    with open(MISSING_FILE, "w", encoding="utf-8") as f:
        json.dump(missing, f, ensure_ascii=False)
    print(f"新增 {added} 天，共 {len(dates)} 天 ( {dates[0]}~{dates[-1]} )" if dates else "空")
    print(f"失败未取到: {len(missing)} 天 (见 {MISSING_FILE})")
    print(f"总耗时 {(time.time()-t0)/60:.1f} 分钟")


if __name__ == "__main__":
    main()

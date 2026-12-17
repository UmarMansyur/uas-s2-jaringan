"""Extract: akuisisi multiformat COVID-19 dari sumber nyata.
Sumber:
  A. OWID CSV datadump (bulk, 2020-sekarang)
  B. disease.sh REST API (JSON, historis 730 hari + snapshot negara + global + vaksin)
  C. Scraping Worldometers (HTML table -> CSV snapshot)
  D. Scraping berita Kompas tag covid-19 + RSS detik (HTML/RSS -> CSV teks untuk NLP)
Semua hasil disimpan ke data/raw/ beserta metadata JSON.
Jalankan: python3 -m covid_etl.pipeline.extract
"""
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup

from covid_etl.config import (DATA_RAW, DISEASESH_COUNTRIES,
                    DISEASESH_GLOBAL, DISEASESH_HIST_IDN, DISEASESH_VACC_IDN,
                    EXTRACT_MODE, FOCUS_COUNTRIES, HEADERS, KOMPAS_TAG_URL,
                    OWID_URL, WORLDOMETERS_URL)

DATA_RAW.mkdir(parents=True, exist_ok=True)


def _clock(stamp=None):
    """Stempel waktu per pemanggilan (worker berumur panjang memanggil berkali-kali)."""
    now = datetime.now(timezone.utc)
    return stamp or now.strftime("%Y%m%d_%H%M%S"), now




def save_meta(name, payload, stamp):
    p = DATA_RAW / f"{name}_{stamp}.meta.json"
    p.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    return p


def extract_owid(stamp=None):
    stamp, now = _clock(stamp)
    print("[A] OWID CSV datadump ...", flush=True)
    out = DATA_RAW / f"owid_covid_{stamp}.csv"
    # cache: owid_cache_full.csv atau unduhan penuh sebelumnya (owid_covid_*.csv)
    kandidat = [DATA_RAW / "owid_cache_full.csv"] + sorted(
        DATA_RAW.glob("owid_covid_*.csv"), reverse=True)
    cache = next((c for c in kandidat
                  if c.exists() and c.stat().st_size > 10_000_000), kandidat[0])
    if cache.exists() and cache.stat().st_size > 10_000_000:
        # OWID berhenti update Agustus 2024: cukup baca cache (tanpa menyalin
        # 94 MB tiap siklus scheduler).
        print(f"    memakai cache lokal {cache} ({cache.stat().st_size/1e6:.1f} MB)",
              flush=True)
        out = cache
    else:
        # streaming download (file besar ~ puluhan MB)
        with requests.get(OWID_URL, stream=True, timeout=180, headers=HEADERS) as r:
            r.raise_for_status()
            total = int(r.headers.get("content-length", 0))
            print(f"    size: {total/1e6:.1f} MB", flush=True)
            with open(out, "wb") as f:
                for chunk in r.iter_content(chunk_size=1 << 20):
                    if chunk:
                        f.write(chunk)
    df = pd.read_csv(out, low_memory=False, parse_dates=["date"])
    print(f"    rows={len(df):,} cols={len(df.columns)} "
          f"rentang={df['date'].min().date()}..{df['date'].max().date()}", flush=True)
    idn = df[df["location"] == "Indonesia"].copy()
    asean = df[df["location"].isin(FOCUS_COUNTRIES)].copy()
    idn.to_csv(DATA_RAW / f"owid_indonesia_{stamp}.csv", index=False)
    asean.to_csv(DATA_RAW / f"owid_focus8_{stamp}.csv", index=False)
    # ringkas 2 tahun terakhir utk pipeline cepat
    cutoff = df["date"].max() - pd.Timedelta(days=730)
    recent = df[df["date"] >= cutoff]
    recent.to_csv(DATA_RAW / f"owid_global_last730d_{stamp}.csv", index=False)
    meta = {"source": "Our World in Data (OWID) COVID dataset",
            "url": OWID_URL, "scraped_at": now.isoformat(),
            "rows_total": int(len(df)),
            "date_min": str(df['date'].min()), "date_max": str(df['date'].max()),
            "files": [o.name for o in [out]]}
    save_meta("owid", meta, stamp)
    return {"owid_full": str(out), "n_total": len(df),
            "owid_indonesia": str(DATA_RAW / f"owid_indonesia_{stamp}.csv")}


def extract_diseasesh(stamp=None):
    stamp, now = _clock(stamp)
    print("[B] disease.sh API (JSON) ...", flush=True)
    outs = {}
    # 1. historis Indonesia 730 hari
    r = requests.get(DISEASESH_HIST_IDN, timeout=60, headers=HEADERS)
    r.raise_for_status()
    hist = r.json()
    (DATA_RAW / f"diseasesh_IDN_history730_{stamp}.json").write_text(
        json.dumps(hist, indent=2), encoding="utf-8")
    tl = hist.get("timeline", {})
    dfh = pd.DataFrame({
        "date": list(tl.get("cases", {}).keys()),
        "new_cases_cum": list(tl.get("cases", {}).values()),
        "new_deaths_cum": list(tl.get("deaths", {}).values()),
        "new_recovered_cum": list(tl.get("recovered", {}).values()),
    })
    dfh["date"] = pd.to_datetime(dfh["date"], format="mixed")
    dfh.to_csv(DATA_RAW / f"diseasesh_IDN_history730_{stamp}.csv", index=False)
    outs["hist_rows"] = len(dfh)
    outs["history_csv"] = str(DATA_RAW / f"diseasesh_IDN_history730_{stamp}.csv")
    print(f"    IDN history rows={len(dfh)} "
          f"{dfh['date'].min().date()}..{dfh['date'].max().date()}", flush=True)
    # 2. snapshot negara fokus
    r2 = requests.get(DISEASESH_COUNTRIES, timeout=60, headers=HEADERS)
    r2.raise_for_status()
    countries = r2.json()
    (DATA_RAW / f"diseasesh_countries_{stamp}.json").write_text(
        json.dumps(countries, indent=2), encoding="utf-8")
    pd.DataFrame(countries).to_csv(
        DATA_RAW / f"diseasesh_countries_{stamp}.csv", index=False)
    outs["countries"] = len(countries)
    # 3. global
    r3 = requests.get(DISEASESH_GLOBAL, timeout=60, headers=HEADERS)
    r3.raise_for_status()
    (DATA_RAW / f"diseasesh_global_{stamp}.json").write_text(
        json.dumps(r3.json(), indent=2), encoding="utf-8")
    # 4. vaksin Indonesia (best effort)
    try:
        r4 = requests.get(DISEASESH_VACC_IDN, timeout=60, headers=HEADERS)
        r4.raise_for_status()
        (DATA_RAW / f"diseasesh_vacc_IDN_{stamp}.json").write_text(
            json.dumps(r4.json(), indent=2), encoding="utf-8")
        outs["vacc"] = "ok"
    except Exception as e:
        outs["vacc"] = f"gagal: {e}"
    save_meta("diseasesh", {"source": "disease.sh (Johns Hopkins/CSSE mirror)",
             "urls": [DISEASESH_HIST_IDN, DISEASESH_COUNTRIES, DISEASESH_GLOBAL],
             "scraped_at": now.isoformat(), **outs}, stamp)
    return outs


def extract_worldometers(stamp=None):
    stamp, now = _clock(stamp)
    print("[C] Scraping Worldometers ...", flush=True)
    r = requests.get(WORLDOMETERS_URL, timeout=60, headers=HEADERS)
    r.raise_for_status()
    html_path = DATA_RAW / f"worldometers_{stamp}.html"
    html_path.write_text(r.text, encoding="utf-8")
    soup = BeautifulSoup(r.text, "lxml")
    table = soup.find("table", id="main_table_countries_today")
    rows = []
    if table:
        tbody = table.find("tbody")
        for tr in tbody.find_all("tr"):
            tds = [td.get_text(" ", strip=True) for td in tr.find_all("td")]
            if len(tds) >= 8:
                rows.append(tds)
    width = max((len(x) for x in rows), default=8)
    rows = [x + [""] * (width - len(x)) for x in rows]  # baris bisa beda panjang
    cols = ["rank", "country", "total_cases", "new_cases", "total_deaths",
            "new_deaths", "total_recovered", "new_recovered"] + \
           [f"col{i}" for i in range(8, width)]
    df = pd.DataFrame(rows, columns=cols)
    df["scraped_at"] = now.isoformat()
    df["source_url"] = WORLDOMETERS_URL
    out = DATA_RAW / f"worldometers_snapshot_{stamp}.csv"
    df.to_csv(out, index=False)
    print(f"    countries={len(df)} -> {out.name}", flush=True)
    idn = df[df["country"].str.contains("Indonesia", na=False)]
    print(f"    Indonesia row: {idn.iloc[0].to_dict() if len(idn) else 'TIDAK KETEMU'}",
          flush=True)
    save_meta("worldometers", {"source": "worldometers.info/coronavirus (scraping HTML)",
             "url": WORLDOMETERS_URL, "scraped_at": now.isoformat(),
             "n_countries": len(df)}, stamp)
    return {"n": len(df), "worldometers_csv": str(out)}


def extract_berita(stamp=None):
    stamp, now = _clock(stamp)
    print("[D] Scraping berita COVID-19 (Kompas tag + Liputan6 + detikHealth) ...", flush=True)
    items = []

    def kumpulkan_kompas(url, simpan_html=None):
        r = requests.get(url, timeout=60, headers=HEADERS)
        r.raise_for_status()
        if simpan_html:
            Path(simpan_html).write_text(r.text, encoding="utf-8")
        soup = BeautifulSoup(r.text, "lxml")
        n = 0
        for a in soup.select("a[href]"):
            href = a.get("href", "")
            txt = a.get_text(" ", strip=True)
            if "/read/" in href and len(txt) > 40 and "covid" in txt.lower():
                full = href if href.startswith("http") else f"https://www.kompas.com{href}"
                items.append({"portal": "kompas", "title": txt, "url": full,
                              "scraped_at": now.isoformat()})
                n += 1
        return n
    # D1b. Kompas paginasi 1-3
    try:
        for pg in [1, 2, 3]:
            url = KOMPAS_TAG_URL if pg == 1 else f"{KOMPAS_TAG_URL}?page={pg}"
            n = kumpulkan_kompas(
                url, simpan_html=str(DATA_RAW / f"kompas_tag_p{pg}_{stamp}.html")
                if pg == 1 else None)
            print(f"    kompas p{pg}: +{n}", flush=True)
            time.sleep(1)
    except Exception as e:
        print(f"    kompas gagal: {e}", flush=True)
    # D2. Liputan6 tag covid-19
    try:
        rL = requests.get("https://www.liputan6.com/tag/covid-19", timeout=60,
                          headers=HEADERS)
        rL.raise_for_status()
        (DATA_RAW / f"liputan6_{stamp}.html").write_text(rL.text, encoding="utf-8")
        sL = BeautifulSoup(rL.text, "lxml")
        nL = 0
        for a in sL.select("a[href]"):
            href = a.get("href", ""); txt = a.get_text(" ", strip=True)
            if len(txt) > 40 and re.search(r"covid|corona|vaksin|pandemi", txt, re.I):
                full = href if href.startswith("http") else f"https://www.liputan6.com{href}"
                items.append({"portal": "liputan6", "title": txt, "url": full,
                              "scraped_at": now.isoformat()})
                nL += 1
        print(f"    liputan6: +{nL}", flush=True)
    except Exception as e:
        print(f"    liputan6 gagal: {e}", flush=True)
    # D3. detikHealth indeks
    try:
        rD = requests.get("https://health.detik.com/indeks", timeout=60, headers=HEADERS)
        rD.raise_for_status()
        (DATA_RAW / f"detikhealth_{stamp}.html").write_text(rD.text, encoding="utf-8")
        sD = BeautifulSoup(rD.text, "lxml")
        nD = 0
        for a in sD.select("a[href]"):
            href = a.get("href", ""); txt = a.get_text(" ", strip=True)
            if len(txt) > 40 and re.search(r"covid|corona|vaksin|pandemi|imun", txt, re.I):
                items.append({"portal": "detikhealth", "title": txt, "url": href,
                              "scraped_at": now.isoformat()})
                nD += 1
        print(f"    detikhealth: +{nD}", flush=True)
    except Exception as e:
        print(f"    detikhealth gagal: {e}", flush=True)
    # dedup
    seen, uniq = set(), []
    for it in items:
        if it["url"] not in seen:
            seen.add(it["url"]); uniq.append(it)
    items = uniq
    # filter yang relevan covid (untuk NLP), tapi simpan semua juga
    covid_kw = re.compile(r"covid|corona|vaksin|pandemi|ppkm|omicron|pcr|antigen",
                          re.I)
    df = pd.DataFrame(items)
    if len(df):
        df["relevan_covid"] = df["title"].str.contains(covid_kw, na=False)
    out = DATA_RAW / f"berita_{stamp}.csv"
    df.to_csv(out, index=False)
    print(f"    total berita={len(df)}, relevan_covid={int(df['relevan_covid'].sum()) if len(df) else 0}",
          flush=True)
    save_meta("berita", {"source": "kompas.com/tag/covid-19 + liputan6.com/tag/covid-19 + health.detik.com (HTML scraping)",
             "urls": [KOMPAS_TAG_URL, "https://www.liputan6.com/tag/covid-19",
                      "https://health.detik.com/indeks"],
             "scraped_at": now.isoformat(), "n_total": len(df)}, stamp)
    return {"n": len(df), "berita_csv": str(out)}


def _latest(pattern):
    files = sorted(DATA_RAW.glob(pattern))
    if not files:
        raise FileNotFoundError(f"replay: tidak ada data/raw/{pattern}")
    return str(files[-1])


def run_source(source, mode=None, stamp=None):
    """Extract satu sumber (dipanggil extract worker).

    mode="live"   -> unduh / scrape ulang dari internet.
    mode="replay" -> pakai berkas data/raw terbaru (demo offline, benchmark,
                     atau saat situs sumber memblokir).
    Return dict berisi path berkas mentah yang diteruskan ke tahap Transform.
    """
    mode = mode or EXTRACT_MODE
    if mode == "replay":
        if source == "owid":
            try:
                return {"owid_indonesia": _latest("owid_indonesia_*.csv"),
                        "mode": "replay"}
            except FileNotFoundError:
                return {**extract_owid(stamp), "mode": "live(no-replay-file)"}
        if source == "diseasesh":
            return {"history_csv": _latest("diseasesh_IDN_history730_*.csv"),
                    "mode": "replay"}
        if source == "scrape":
            return {"worldometers_csv": _latest("worldometers_snapshot_*.csv"),
                    "berita_csv": _latest("berita_2*.csv"), "mode": "replay"}
    if source == "owid":
        return {**extract_owid(stamp), "mode": "live"}
    if source == "diseasesh":
        return {**extract_diseasesh(stamp), "mode": "live"}
    if source == "scrape":
        stamp, _ = _clock(stamp)
        return {**extract_worldometers(stamp), **{
            k: v for k, v in extract_berita(stamp).items() if k != "n"},
            "mode": "live"}
    raise ValueError(f"sumber tidak dikenal: {source}")


if __name__ == "__main__":
    t0 = time.time()
    stamp, _ = _clock()
    res = {src: run_source(src, mode="live", stamp=stamp)
           for src in ("owid", "diseasesh", "scrape")}
    res["elapsed_s"] = round(time.time() - t0, 1)
    print(json.dumps(res, indent=2, ensure_ascii=False, default=str))
    (DATA_RAW / f"extract_summary_{stamp}.json").write_text(
        json.dumps(res, indent=2, ensure_ascii=False, default=str), encoding="utf-8")

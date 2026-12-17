"""Transform: standarisasi + entity matching + grouping + NLP.

Fungsi per-sumber dipanggil oleh transform worker (covid_etl.tasks) setiap kali
pesan `transform.<sumber>` tiba dari RabbitMQ; blok __main__ menjalankan semua
sumber sekaligus (mode batch / tanpa broker).

Input : berkas mentah di data/raw/ (path dikirim di pesan; default = terbaru)
Output: data/processed/<nama>_<batch>.csv + salinan nama stabil <nama>.csv
        data/processed/ringkasan.json
Jalankan (batch): python3 -m covid_etl.pipeline.transform
"""
import glob
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from covid_etl.config import DATA_PROC, DATA_RAW
from covid_etl.pipeline.nlp import (analisis_berita, frekuensi_sentimen, frekuensi_topik,
                       normalize_country, tfidf_top_terms)

DATA_PROC.mkdir(parents=True, exist_ok=True)

OWID_COLS = ("location", "date", "total_cases", "new_cases", "total_deaths",
             "new_deaths", "people_vaccinated", "people_fully_vaccinated",
             "total_vaccinations", "iso_code", "continent", "population")
UNIFIED_TOLERANSI = 50_000  # selisih kasus kumulatif yang masih dianggap cocok


def new_batch_id():
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def latest(pattern):
    files = sorted(glob.glob(str(DATA_RAW / pattern)))
    if not files:
        raise FileNotFoundError(f"Tidak ada file pola {pattern} di data/raw/")
    return Path(files[-1])


def to_num(s):
    if pd.isna(s):
        return None
    if isinstance(s, (int, float)):
        return float(s)
    s = str(s).strip().replace(",", "").replace("+", "")
    if s in ("", "N/A", "None", "-"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def owid_indonesia_file():
    """Berkas OWID-Indonesia terbaru; bila belum ada, potong dari berkas OWID penuh."""
    try:
        return latest("owid_indonesia_*.csv")
    except FileNotFoundError:
        full = latest("owid_covid_*.csv")
        stamp = full.stem.replace("owid_covid_", "")
        fp = DATA_RAW / f"owid_indonesia_{stamp}.csv"
        df0 = pd.read_csv(full, usecols=lambda c: c in OWID_COLS,
                          low_memory=False)
        df0[df0["location"] == "Indonesia"].to_csv(fp, index=False)
        print(f"[T-OWID] {fp.name} dibuat dari {full.name}", flush=True)
        return fp


# ------------------------------------------------------------------ per sumber
def transform_owid(fp=None):
    fp = Path(fp) if fp else owid_indonesia_file()
    df = pd.read_csv(fp, parse_dates=["date"])
    df["location_std"] = df["location"].apply(normalize_country)  # entity matching
    df = df.sort_values("date").drop_duplicates("date")
    # 7-day smoothing + CFR
    df["new_cases_7d"] = df["new_cases"].rolling(7, min_periods=1).mean()
    df["new_deaths_7d"] = df["new_deaths"].rolling(7, min_periods=1).mean()
    df["cfr_pct"] = (df["total_deaths"] / df["total_cases"] * 100).round(3)
    df["sumber"] = "owid"
    print(f"[T-OWID] {fp.name}: {len(df)} baris "
          f"{df['date'].min().date()}..{df['date'].max().date()}", flush=True)
    return df


def transform_diseasesh(fp=None):
    fp = Path(fp) if fp else latest("diseasesh_IDN_history730_*.csv")
    df = pd.read_csv(fp, parse_dates=["date"])
    df = df.sort_values("date").drop_duplicates("date")
    for c in ("new_cases_cum", "new_deaths_cum", "new_recovered_cum"):
        df[f"{c}_daily"] = df[c].diff().clip(lower=0)
    df["sumber"] = "diseasesh"
    print(f"[T-DSH] {fp.name}: {len(df)} baris", flush=True)
    return df


def transform_worldometers(fp=None):
    fp = Path(fp) if fp else latest("worldometers_snapshot_*.csv")
    df = pd.read_csv(fp)
    n_awal = len(df)
    # Tabel Worldometers juga memuat baris benua, "World" dan "Total:" yang
    # kolom rank-nya kosong. Hanya baris ber-rank yang merupakan negara.
    df = df[pd.to_numeric(df["rank"], errors="coerce").notna()].copy()
    df = df[df["country"].notna()].drop_duplicates("country")
    df["country_std"] = df["country"].apply(normalize_country)
    for c in ("total_cases", "total_deaths", "total_recovered"):
        if c in df.columns:
            df[c + "_num"] = df[c].apply(to_num).astype(float)
    df["cfr_snapshot"] = (df["total_deaths_num"] / df["total_cases_num"] * 100).round(3)
    df["sumber"] = "worldometers"
    print(f"[T-WM] {fp.name}: {len(df)} negara "
          f"(dibuang {n_awal - len(df)} baris benua/agregat)", flush=True)
    return df


def transform_berita(fp=None):
    fp = Path(fp) if fp else latest("berita_*.csv")
    df = pd.read_csv(fp)
    if "relevan_covid" in df.columns:
        df = df[df["relevan_covid"].astype(bool)].copy()
    df = analisis_berita(df, "title")
    top_terms = tfidf_top_terms(df["title"].tolist(), top_n=15)
    print(f"[T-NLP] {fp.name}: {len(df)} judul, "
          f"topik={frekuensi_topik(df)}, sentimen={frekuensi_sentimen(df)}",
          flush=True)
    return df, top_terms


def build_unified(owid_idn, dsh):
    """Gabungkan OWID + disease.sh pada tanggal (validasi silang).

    `cocok` hanya bermakna pada tanggal yang ada di KEDUA sumber; di luar
    irisan itu nilainya kosong (bukan False), supaya persentase kecocokan
    tidak terseret oleh tanggal yang memang tidak dicakup disease.sh.
    """
    a = owid_idn[["date", "total_cases", "new_cases", "total_deaths",
                  "new_deaths", "cfr_pct"]].copy()
    b = dsh[["date", "new_cases_cum", "new_deaths_cum"]].copy()
    a["date"] = pd.to_datetime(a["date"])
    b["date"] = pd.to_datetime(b["date"])
    m = pd.merge(a, b, on="date", how="outer").sort_values("date")
    m["selisih_cases"] = (m["total_cases"] - m["new_cases_cum"]).abs()
    overlap = m["total_cases"].notna() & m["new_cases_cum"].notna()
    m["cocok"] = pd.Series(pd.NA, index=m.index, dtype="boolean")
    m.loc[overlap, "cocok"] = m.loc[overlap, "selisih_cases"] < UNIFIED_TOLERANSI
    return m


# ------------------------------------------------------------------ simpan
def save(df, name, batch_id):
    """Tulis <name>_<batch>.csv (arsip) + <name>.csv (nama stabil untuk Load)."""
    df = df.copy()
    df["batch_id"] = batch_id
    stamped = DATA_PROC / f"{name}_{batch_id}.csv"
    df.to_csv(stamped, index=False)
    tmp = DATA_PROC / f".{name}.{uuid.uuid4().hex}.tmp"
    df.to_csv(tmp, index=False)
    os.replace(tmp, DATA_PROC / f"{name}.csv")  # atomik: Load tak membaca berkas setengah jadi
    return stamped


def run_source(source, files=None, batch_id=None):
    """Transform satu sumber (dipanggil worker). Return {tabel_tujuan: path_csv}."""
    files = files or {}
    batch_id = batch_id or new_batch_id()
    out = {}
    if source == "owid":
        out["owid_idn"] = save(transform_owid(files.get("owid_indonesia")),
                               "owid_idn_clean", batch_id)
    elif source == "diseasesh":
        out["diseasesh_idn"] = save(transform_diseasesh(files.get("history_csv")),
                                    "diseasesh_idn_clean", batch_id)
    elif source == "scrape":
        out["worldometers_snapshot"] = save(
            transform_worldometers(files.get("worldometers_csv")),
            "worldometers_clean", batch_id)
        berita, _ = transform_berita(files.get("berita_csv"))
        out["berita_nlp"] = save(berita, "berita_nlp", batch_id)
    elif source == "unified":
        owid = pd.read_csv(files["owid_idn"], parse_dates=["date"])
        dsh = pd.read_csv(files["diseasesh_idn"], parse_dates=["date"])
        out["covid_unified"] = save(build_unified(owid, dsh), "covid_unified",
                                    batch_id)
    else:
        raise ValueError(f"sumber tidak dikenal: {source}")
    write_summary(batch_id)
    return {k: str(v) for k, v in out.items()}


def write_summary(batch_id):
    """ringkasan.json dari berkas processed terbaru yang tersedia."""
    def p(name):
        stamped = DATA_PROC / f"{name}_{batch_id}.csv"
        return stamped if stamped.exists() else DATA_PROC / f"{name}.csv"
    r = {"waktu": datetime.now(timezone.utc).isoformat(), "batch_id": batch_id}
    if p("owid_idn_clean").exists():
        owid = pd.read_csv(p("owid_idn_clean"))
        r.update({"owid_idn_rows": int(len(owid)),
                  "owid_rentang": [str(owid["date"].min()), str(owid["date"].max())],
                  "owid_total_cases_max": float(owid["total_cases"].max()),
                  "owid_total_deaths_max": float(owid["total_deaths"].max())})
    if p("diseasesh_idn_clean").exists():
        r["dsh_rows"] = int(len(pd.read_csv(p("diseasesh_idn_clean"))))
    if p("worldometers_clean").exists():
        r["wm_negara"] = int(len(pd.read_csv(p("worldometers_clean"))))
    if p("berita_nlp").exists():
        ber = pd.read_csv(p("berita_nlp"))
        r.update({"berita_n": int(len(ber)),
                  "berita_topik": frekuensi_topik(ber),
                  "berita_sentimen": frekuensi_sentimen(ber),
                  "tfidf_top15": tfidf_top_terms(ber["title"].tolist(), top_n=15)})
    if p("covid_unified").exists():
        u = pd.read_csv(p("covid_unified"))
        ov = u["cocok"].dropna().astype(str).str.lower() == "true"
        r.update({"unified_rows": int(len(u)),
                  "unified_overlap_rows": int(len(ov)),
                  "unified_toleransi_kasus": UNIFIED_TOLERANSI,
                  "unified_cocok_pct": round(float(ov.mean()) * 100, 2) if len(ov) else None})
    txt = json.dumps(r, indent=2, ensure_ascii=False)
    (DATA_PROC / f"ringkasan_{batch_id}.json").write_text(txt, encoding="utf-8")
    tmp = DATA_PROC / f".ringkasan.{uuid.uuid4().hex}.tmp"
    tmp.write_text(txt, encoding="utf-8")
    os.replace(tmp, DATA_PROC / "ringkasan.json")
    return r


if __name__ == "__main__":
    bid = new_batch_id()
    outs = {}
    for src in ("owid", "diseasesh", "scrape"):
        outs.update(run_source(src, batch_id=bid))
    outs.update(run_source("unified", outs, batch_id=bid))
    print(json.dumps(json.loads((DATA_PROC / "ringkasan.json").read_text()),
                     indent=2, ensure_ascii=False))

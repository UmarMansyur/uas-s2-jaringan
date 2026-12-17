"""NLP sederhana untuk data COVID-19 (judul berita + nama lokasi).
Fungsi: case folding, cleaning, tokenizing, stopword ID/EN,
TF-IDF top keywords, sentimen leksikon, klasifikasi topik, entity matching.
Tanpa dependensi model berat — murni sklearn + kamus.
"""
import re

from sklearn.feature_extraction.text import TfidfVectorizer

STOP_ID = {
    "yang", "dan", "di", "dari", "untuk", "dengan", "pada", "adalah", "ini",
    "itu", "ke", "dalam", "secara", "telah", "sudah", "akan", "juga", "tidak",
    "tak", "bisa", "dapat", "oleh", "karena", "sebagai", "atau", "saat",
    "kembali", "terus", "masih", "para", "kita", "mereka", "antara", "hingga",
    "tentang", "setelah", "sebelum", "agar", "supaya", "namun", "tetapi",
    "sedangkan", "jika", "kalau", "ketika", "sambil", "the", "of", "in",
    "to", "a", "an", "and", "or", "for", "on", "covid", "19", "covid19",
    # kata pengisi judul berita yang tidak informatif
    "jadi", "ada", "apa", "bagi", "lebih", "kata", "soal", "usai", "simak",
    "begini", "berikut", "cara", "hal", "bakal", "kok", "nih", "lagi", "baru",
    "banyak", "orang", "tahun", "hari", "minggu", "bulan", "pekan", "kini",
    # nama bulan (muncul dari tanggal di judul, bukan topik)
    "januari", "februari", "maret", "april", "mei", "juni", "juli",
    "agustus", "september", "oktober", "november", "desember",
}
STOP_EN = {"the", "of", "in", "to", "a", "an", "and", "or", "for", "on",
           "with", "as", "at", "by", "new", "over", "amid"}
STOP = STOP_ID | STOP_EN

# Catatan: "naik" dan "positif" sengaja HANYA di NEG_WORDS. Dalam konteks
# berita COVID keduanya hampir selalu berarti kasus bertambah ("kasus positif
# naik"); bila ada di kedua leksikon skornya saling meniadakan -> selalu netral.
POS_WORDS = {"pulih", "sembuh", "turun", "melandai", "terkendali", "vaksin",
             "booster", "gratis", "bantuan", "recover", "decline", "vaccine",
             "free", "membaik", "aman", "menurun", "sehat"}
NEG_WORDS = {"meninggal", "mati", "tewas", "naik", "melonjak", "lonjakan",
             "darurat", "kritis", "kekurangan", "lockdown", "ppkm", "death",
             "surge", "spike", "crisis", "wabah", "klaster", "positif"}

TOPIK_RULES = [
    ("vaksinasi", re.compile(r"vaksin|vaksinasi|booster|dosis|imunisasi", re.I)),
    ("kasus_kematian", re.compile(r"meninggal|tewas|kematian|death|korban", re.I)),
    ("kasus_positif", re.compile(r"positif|kasus baru|terkonfirmasi|lonjakan|melonjak", re.I)),
    ("kebijakan", re.compile(r"ppkm|lockdown|psbb|aturan|kebijakan|darurat|masker|prokes", re.I)),
    ("pemulihan", re.compile(r"sembuh|pulih|melandai|terkendali|membaik", re.I)),
    ("varian_riset", re.compile(r"omicron|delta|varian|riset|penelitian|studi|who", re.I)),
]

# Entity matching: alias nama negara -> ISO3 baku
ALIAS_ISO = {
    "indonesia": "IDN", "republic of indonesia": "IDN", "indonesian": "IDN",
    "malaysia": "MYS", "singapore": "SGP", "singapura": "SGP",
    "philippines": "PHL", "filipina": "PHL",
    "thailand": "THA", "vietnam": "VNM", "viet nam": "VNM",
    "united states": "USA", "usa": "USA", "america": "USA", "amerika serikat": "USA",
    "india": "IND", "china": "CHN", "australia": "AUS", "world": "OWID_WRL",
    "asia": "OWID_ASI", "europe": "OWID_EUR",
}


def clean_text(s: str) -> str:
    if not isinstance(s, str):
        return ""
    s = s.lower()
    s = re.sub(r"http\S+", " ", s)
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def tokenize(s: str):
    return [t for t in clean_text(s).split() if t and t not in STOP and len(t) > 2]


def normalize_country(name: str) -> str:
    """Entity matching: kembalikan ISO3 baku atau nama terstandar."""
    if not isinstance(name, str):
        return ""
    key = name.strip().lower()
    if key in ALIAS_ISO:
        return ALIAS_ISO[key]
    key2 = re.sub(r"[^a-z ]", "", key).strip()
    return ALIAS_ISO.get(key2, name.strip())


def tfidf_top_terms(texts, top_n=15):
    """Top-N istilah TF-IDF dari korpus judul."""
    docs = [clean_text(t) for t in texts if isinstance(t, str) and t.strip()]
    docs = [d for d in docs if d]
    if not docs:
        return []
    vec = TfidfVectorizer(token_pattern=r"(?u)\b[a-z]{3,}\b",
                          stop_words=list(STOP), max_features=500)
    X = vec.fit_transform(docs)
    scores = X.sum(axis=0).A1
    terms = vec.get_feature_names_out()
    ranked = sorted(zip(terms, scores), key=lambda x: -x[1])[:top_n]
    return [{"term": t, "score": round(float(s), 4)} for t, s in ranked]


def sentiment_score(title: str):
    toks = set(tokenize(title))
    pos = len(toks & POS_WORDS)
    neg = len(toks & NEG_WORDS)
    score = pos - neg
    label = "positif" if score > 0 else ("negatif" if score < 0 else "netral")
    return {"skor": score, "label": label, "n_pos": pos, "n_neg": neg}


def klasifikasi_topik(title: str) -> str:
    for topik, rx in TOPIK_RULES:
        if rx.search(title or ""):
            return topik
    return "umum"


def analisis_berita(df, kolom="title"):
    """Lengkapi DataFrame berita dengan tokens, topik, sentimen."""
    df = df.copy()
    df["clean"] = df[kolom].apply(clean_text)
    df["tokens"] = df[kolom].apply(lambda s: " ".join(tokenize(s)))
    df["n_tokens"] = df["tokens"].apply(lambda s: len(s.split()))
    df["topik"] = df[kolom].apply(klasifikasi_topik)
    sent = df[kolom].apply(sentiment_score)
    df["sentimen"] = sent.apply(lambda d: d["label"])
    df["sentimen_skor"] = sent.apply(lambda d: d["skor"])
    return df


def frekuensi_topik(df):
    return df["topik"].value_counts().to_dict()


def frekuensi_sentimen(df):
    return df["sentimen"].value_counts().to_dict()

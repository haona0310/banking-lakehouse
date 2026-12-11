"""
generate_data.py — Sinh dữ liệu ngân hàng giả lập SẠCH + KỊCH BẢN RỦI RO, nạp vào schema core.

Chạy (trong container banking-client):
    docker exec banking-client python3 /home/spark/project/data_generator/generate_data.py
Chạy thử không cần database (ghi CSV vào data/dry_run/):
    python3 data_generator/generate_data.py --dry-run

Kết quả:
    - core.branches / customers / accounts / transactions  (xóa sạch rồi nạp lại → idempotent)
    - data/manifests/scenario_manifest.json  ("đáp án" cho bảng aml_alerts ở DE-05/DE-06)

Nguyên tắc:
    - Seed cố định (SEED = 42) → chạy lại ra ĐÚNG dữ liệu cũ.
    - Chỉ dùng thư viện chuẩn + pandas/psycopg2 (có sẵn trong image Spark của dự án), không cần Faker.
    - Giao dịch "bình thường" < 300 triệu → cảnh báo AML chỉ đến từ kịch bản đã gieo.
    - Kịch bản rủi ro là dữ liệu HỢP LỆ → nằm trong core, không phải lỗi.
"""

import argparse
import io
import json
import os
import random
import unicodedata
from bisect import bisect_left
from datetime import date, datetime, timedelta

import pandas as pd

# =============================================================================
# 1. THAM SỐ (đã chốt ở DE-02 — xem docs/progress.md)
# =============================================================================
SEED = 42

N_BRANCHES = 10
N_CUSTOMERS = 1_000
N_ACCOUNTS = 1_500
N_TRANSACTIONS = 100_000            # tổng, gồm cả giao dịch kịch bản

WINDOW_START = datetime(2025, 12, 1, 0, 0, 0)     # giờ Việt Nam
WINDOW_END = datetime(2026, 11, 30, 23, 59, 59)
TZ_SUFFIX = "+07:00"                               # ghi vào TIMESTAMPTZ

NORMAL_AMOUNT_CAP = 300_000_000     # giao dịch thường luôn < 300 triệu
MIN_AMOUNT = 10_000

# Quy tắc AML (giả định thiết kế, trừ R-A là ngưỡng pháp lý)
RA_THRESHOLD = 400_000_000                          # R-A: một giao dịch >= 400 triệu
RB_LOW, RB_HIGH = 360_000_000, 400_000_000          # R-B: 360 triệu <= amount < 400 triệu
RB_MIN_COUNT, RB_WINDOW_DAYS = 3, 7                 #      >= 3 giao dịch trong 7 ngày
RC_DORMANT_DAYS, RC_MIN_AMOUNT = 90, 100_000_000    # R-C: nghỉ >= 90 ngày rồi giao dịch >= 100 triệu

N_SCENARIO_ACCOUNTS = {"R-A": 12, "R-B": 12, "R-C": 12}

TYPE_WEIGHTS = {"deposit": 0.35, "withdrawal": 0.30, "payment": 0.35}
STATUS_WEIGHTS = {"success": 0.92, "pending": 0.03, "failed": 0.05}
ACCOUNT_TYPE_WEIGHTS = {"checking": 0.70, "savings": 0.30}
ACCOUNT_STATUS_WEIGHTS = {"active": 0.90, "frozen": 0.06, "closed": 0.04}

# Đường dẫn: thư mục gốc dự án = thư mục cha của data_generator/
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MANIFEST_DIR = os.path.join(PROJECT_DIR, "data", "manifests")
DRY_RUN_DIR = os.path.join(PROJECT_DIR, "data", "dry_run")

# =============================================================================
# 2. DANH MỤC TĨNH
# =============================================================================
BRANCHES = [
    ("Chi nhánh Hoàn Kiếm", "Hà Nội"),
    ("Chi nhánh Cầu Giấy", "Hà Nội"),
    ("Chi nhánh Long Biên", "Hà Nội"),
    ("Chi nhánh Quận 1", "TP. Hồ Chí Minh"),
    ("Chi nhánh Bình Thạnh", "TP. Hồ Chí Minh"),
    ("Chi nhánh Thủ Đức", "TP. Hồ Chí Minh"),
    ("Chi nhánh Hải Châu", "Đà Nẵng"),
    ("Chi nhánh Lê Chân", "Hải Phòng"),
    ("Chi nhánh Ninh Kiều", "Cần Thơ"),
    ("Chi nhánh Sơn Trà", "Đà Nẵng"),
]

HO = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ",
      "Đặng", "Bùi", "Đỗ", "Hồ", "Ngô", "Dương", "Lý"]
HO_WEIGHTS = [38, 11, 9, 7, 5, 4, 4, 4, 3, 2, 2, 2, 2, 2, 1, 1]
DEM_NAM = ["Văn", "Hữu", "Đức", "Minh", "Quốc", "Thanh", "Gia", "Công"]
DEM_NU = ["Thị", "Ngọc", "Thu", "Thanh", "Mai", "Kim", "Phương", "Bảo"]
TEN_NAM = ["An", "Bình", "Cường", "Dũng", "Hải", "Hùng", "Khang", "Long", "Nam",
           "Phong", "Quân", "Sơn", "Tuấn", "Việt", "Đạt", "Huy", "Khoa", "Trung"]
TEN_NU = ["Anh", "Châu", "Dung", "Giang", "Hà", "Hoa", "Hương", "Lan", "Linh",
          "My", "Ngân", "Phương", "Thảo", "Trang", "Vy", "Yến", "Nhung", "Quỳnh"]
EMAIL_DOMAINS = ["example.com", "example.net", "example.org"]  # tên miền dành riêng cho ví dụ, không phải email thật


# =============================================================================
# 3. HÀM TIỆN ÍCH
# =============================================================================
def weighted_choice(rng, weights_dict):
    keys = list(weights_dict)
    return rng.choices(keys, weights=[weights_dict[k] for k in keys], k=1)[0]


def strip_accents(text):
    """'Nguyễn Văn Đạt' -> 'nguyen van dat' (dùng để tạo email)."""
    text = text.replace("Đ", "D").replace("đ", "d")
    nfkd = unicodedata.normalize("NFKD", text)
    return "".join(c for c in nfkd if not unicodedata.combining(c)).lower()


def random_date(rng, start, end):
    return start + timedelta(days=rng.randint(0, (end - start).days))


def random_time_of_day(rng):
    """Giờ trong ngày: dồn vào giờ hành chính/buổi tối, rất ít lúc nửa đêm."""
    hour_weights = [1, 1, 1, 1, 1, 2, 4, 7, 9, 10, 10, 10, 9, 9, 10, 10, 9, 8, 8, 7, 6, 4, 3, 2]
    hour = rng.choices(range(24), weights=hour_weights, k=1)[0]
    return timedelta(hours=hour, minutes=rng.randint(0, 59), seconds=rng.randint(0, 59))


def normal_amount(rng, tx_type, cap=NORMAL_AMOUNT_CAP):
    """Số tiền giao dịch thường: phân phối lognormal theo loại, làm tròn nghìn đồng, < cap."""
    mu = {"deposit": 15.2, "withdrawal": 14.6, "payment": 13.8}[tx_type]  # e^15.2 ≈ 4 triệu
    while True:
        amount = int(round(rng.lognormvariate(mu, 1.1), -3))
        if MIN_AMOUNT <= amount < cap:
            return amount


def fmt_ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S") + TZ_SUFFIX


# =============================================================================
# 4. SINH DANH MỤC: chi nhánh, khách hàng, tài khoản
# =============================================================================
def build_branches():
    return pd.DataFrame(
        [(f"BR{i:03d}", name, prov) for i, (name, prov) in enumerate(BRANCHES, 1)],
        columns=["branch_id", "branch_name", "province"],
    )


def build_accounts_skeleton(rng, branch_ids):
    """
    Mỗi khách hàng có ít nhất 1 tài khoản (quy tắc R4): 1.000 tài khoản đầu chia đều
    mỗi khách 1 cái, 500 tài khoản còn lại gán ngẫu nhiên → có khách 2–3 tài khoản.
    """
    owners = [f"CUS{i:05d}" for i in range(1, N_CUSTOMERS + 1)]
    owners += rng.choices(owners, k=N_ACCOUNTS - N_CUSTOMERS)
    rows = []
    for i, cus in enumerate(owners, 1):
        # 85% mở trước kỳ dữ liệu, 15% mở trong kỳ (đến hết 31/10/2026)
        if rng.random() < 0.85:
            open_d = random_date(rng, date(2018, 1, 1), date(2025, 11, 30))
        else:
            open_d = random_date(rng, date(2025, 12, 1), date(2026, 10, 31))
        rows.append({
            "account_id": f"ACC{i:06d}",
            "customer_id": cus,
            "branch_id": rng.choice(branch_ids),
            "account_type": weighted_choice(rng, ACCOUNT_TYPE_WEIGHTS),
            "open_date": open_d,
            "status": weighted_choice(rng, ACCOUNT_STATUS_WEIGHTS),
        })
    return pd.DataFrame(rows)


def build_customers(rng, accounts):
    """Ngày sinh suy ra từ ngày mở tài khoản sớm nhất → luôn đủ 18–70 tuổi (quy tắc R2)."""
    first_open = accounts.groupby("customer_id")["open_date"].min()
    rows, used_emails = [], set()
    for cus in sorted(first_open.index):
        is_male = rng.random() < 0.5
        ho = rng.choices(HO, weights=HO_WEIGHTS, k=1)[0]
        dem = rng.choice(DEM_NAM if is_male else DEM_NU)
        ten = rng.choice(TEN_NAM if is_male else TEN_NU)
        full_name = f"{ho} {dem} {ten}"

        age_days = rng.randint(18 * 366, 70 * 365)          # 18 tuổi (dư 1 ngày/năm cho năm nhuận) → 70 tuổi
        birth = first_open[cus] - timedelta(days=age_days)

        email = None
        if rng.random() < 0.90:                              # 10% khách không cung cấp email
            base = strip_accents(f"{ten}.{ho}").replace(" ", "")
            while True:
                email = f"{base}{rng.randint(1, 9999)}@{rng.choice(EMAIL_DOMAINS)}"
                if email not in used_emails:
                    used_emails.add(email)
                    break
        rows.append({"customer_id": cus, "full_name": full_name, "birth_date": birth, "email": email})
    return pd.DataFrame(rows)


# =============================================================================
# 5. KỊCH BẢN RỦI RO (lên kế hoạch trước, để giao dịch thường né khoảng ngủ đông)
# =============================================================================
def plan_scenarios(rng, accounts, activity):
    """
    Chọn tài khoản cho 3 kịch bản (không trùng nhau), chỉ lấy tài khoản active,
    mở trước 1/11/2025 (đủ lịch sử). R-A, R-B chọn tài khoản hoạt động nhiều
    (để giao dịch kịch bản luôn có giao dịch thường ngay trước → không vô tình kích hoạt R-C).
    """
    eligible = accounts[(accounts["status"] == "active") & (accounts["open_date"] < date(2025, 11, 1))]
    busy = sorted(eligible["account_id"], key=lambda a: -activity[a])[: len(eligible) // 2]
    picked = rng.sample(busy, N_SCENARIO_ACCOUNTS["R-A"] + N_SCENARIO_ACCOUNTS["R-B"])
    ra_accts = picked[: N_SCENARIO_ACCOUNTS["R-A"]]
    rb_accts = picked[N_SCENARIO_ACCOUNTS["R-A"]:]
    rest = sorted(set(eligible["account_id"]) - set(picked))
    rc_accts = rng.sample(rest, N_SCENARIO_ACCOUNTS["R-C"])

    plan = {"R-A": {}, "R-B": {}, "R-C": {}}
    for a in ra_accts:
        plan["R-A"][a] = {"n_tx": rng.randint(1, 2)}
    for a in rb_accts:
        plan["R-B"][a] = {"n_tx": rng.randint(RB_MIN_COUNT, 5)}
    for a in rc_accts:
        d0 = random_date(rng, date(2026, 1, 15), date(2026, 7, 1))      # ngày giao dịch cuối trước khi "ngủ"
        gap = rng.randint(95, 150)                                     # số ngày ngủ đông (>= 90)
        plan["R-C"][a] = {"dormant_start": d0, "gap_days": gap,
                          "reactivate_date": d0 + timedelta(days=gap),
                          "n_followup": rng.randint(1, 2)}
    return plan


def scenario_tx_count(plan):
    n = sum(p["n_tx"] for p in plan["R-A"].values())
    n += sum(p["n_tx"] for p in plan["R-B"].values())
    n += sum(2 + p["n_followup"] for p in plan["R-C"].values())   # mốc cuối + kích hoạt lại + giao dịch sau
    return n


# =============================================================================
# 6. GIAO DỊCH THƯỜNG
# =============================================================================
def build_background(rng, accounts, activity, plan, n_total):
    acct_ids = list(accounts["account_id"])
    open_map = dict(zip(accounts["account_id"], accounts["open_date"]))
    # Khoảng cấm giao dịch thường: từ ngày sau mốc cuối đến HẾT ngày kích hoạt lại
    # (nếu không, một giao dịch nhỏ sáng hôm kích hoạt sẽ "phá" khoảng ngủ đông).
    dormant = {a: (datetime.combine(p["dormant_start"], datetime.min.time()) + timedelta(days=1),
                   datetime.combine(p["reactivate_date"], datetime.min.time()) + timedelta(days=1))
               for a, p in plan["R-C"].items()}

    # trọng số = mức hoạt động × phần thời gian tài khoản tồn tại trong kỳ
    window_days = (WINDOW_END - WINDOW_START).days + 1
    weights = []
    for a in acct_ids:
        start = max(WINDOW_START, datetime.combine(open_map[a], datetime.min.time()))
        weights.append(activity[a] * max((WINDOW_END - start).days + 1, 1) / window_days)

    rows = []
    for a in rng.choices(acct_ids, weights=weights, k=n_total):
        start = max(WINDOW_START, datetime.combine(open_map[a], datetime.min.time()))
        span_days = (WINDOW_END - start).days
        while True:
            ts = datetime.combine((start + timedelta(days=rng.randint(0, span_days))).date(),
                                  datetime.min.time()) + random_time_of_day(rng)
            if ts < start:      # ngày mở tài khoản: giờ ngẫu nhiên vẫn >= 00:00 nên chỉ phòng hờ
                continue
            if a in dormant and dormant[a][0] <= ts < dormant[a][1]:
                continue        # tài khoản R-C: không có giao dịch trong khoảng ngủ đông
            break
        tx_type = weighted_choice(rng, TYPE_WEIGHTS)
        rows.append({"account_id": a, "transaction_type": tx_type,
                     "amount": normal_amount(rng, tx_type), "ts": ts,
                     "status": weighted_choice(rng, STATUS_WEIGHTS), "scenario": None})
    return rows


# =============================================================================
# 7. GIAO DỊCH KỊCH BẢN
# =============================================================================
def add_scenarios(rng, rows, plan):
    by_acct = {}
    for r in rows:
        by_acct.setdefault(r["account_id"], []).append(r["ts"])
    for a in by_acct:
        by_acct[a].sort()

    latest_anchor = WINDOW_END - timedelta(days=RB_WINDOW_DAYS + 1)   # chừa chỗ để kịch bản không vượt cuối kỳ

    def anchor(acct):
        """
        Neo ngày kịch bản vào một giao dịch thường có sẵn (không phải giao dịch đầu tiên,
        không quá sát cuối kỳ) → ngay trước giao dịch kịch bản luôn có hoạt động, không vô tình thành R-C.
        """
        times = [t for t in by_acct[acct][1:] if t <= latest_anchor]
        return rng.choice(times)

    def tx(acct, tx_type, amount, ts, rule):
        return {"account_id": acct, "transaction_type": tx_type, "amount": amount,
                "ts": ts, "status": "success", "scenario": rule}

    out = []
    for a, p in plan["R-A"].items():                     # R-A: giao dịch >= 400 triệu
        for _ in range(p["n_tx"]):
            ts = anchor(a) + timedelta(minutes=rng.randint(5, 600))
            amount = int(round(rng.uniform(RA_THRESHOLD, 2_000_000_000), -6))
            out.append(tx(a, rng.choice(["deposit", "withdrawal"]), amount, ts, "R-A"))

    for a, p in plan["R-B"].items():                     # R-B: nạp nhiều lần sát dưới 400 triệu
        t0 = anchor(a)
        offsets = sorted(rng.sample(range(1, RB_WINDOW_DAYS - 1), p["n_tx"] - 1))   # ngày 1..5 → trải trong < 7 ngày
        for off in [0] + offsets:
            ts = t0 + timedelta(days=off, minutes=rng.randint(5, 600))
            amount = int(round(rng.uniform(RB_LOW, RB_HIGH - 1_000_000), -5))
            out.append(tx(a, "deposit", amount, ts, "R-B"))

    for a, p in plan["R-C"].items():                     # R-C: ngủ đông rồi giao dịch lớn
        last = datetime.combine(p["dormant_start"], datetime.min.time()) + timedelta(hours=10)
        out.append(tx(a, "payment", normal_amount(rng, "payment", cap=RC_MIN_AMOUNT), last, "R-C-anchor"))
        react = datetime.combine(p["reactivate_date"], datetime.min.time()) + timedelta(hours=rng.randint(9, 16))
        amount = int(round(rng.uniform(RC_MIN_AMOUNT, NORMAL_AMOUNT_CAP - 10_000_000), -6))
        out.append(tx(a, "deposit", amount, react, "R-C"))
        for k in range(p["n_followup"]):
            out.append(tx(a, "withdrawal", normal_amount(rng, "withdrawal", cap=RC_MIN_AMOUNT),
                          react + timedelta(days=k + 1, hours=1), "R-C-followup"))
    return rows + out


def fix_accidental_dormancy(rng, rows):
    """
    Giao dịch THƯỜNG có thể vô tình thỏa R-C (nghỉ >= 90 ngày rồi >= 100 triệu).
    Với những dòng đó, sinh lại số tiền < 100 triệu để chỉ kịch bản đã gieo kích hoạt R-C.
    """
    rows.sort(key=lambda r: (r["account_id"], r["ts"]))
    fixed = 0
    for prev, cur in zip(rows, rows[1:]):
        if (prev["account_id"] == cur["account_id"] and cur["scenario"] is None
                and cur["ts"] - prev["ts"] >= timedelta(days=RC_DORMANT_DAYS)
                and cur["amount"] >= RC_MIN_AMOUNT):
            cur["amount"] = normal_amount(rng, cur["transaction_type"], cap=RC_MIN_AMOUNT)
            fixed += 1
    return fixed


# =============================================================================
# 8. TỰ KIỂM TRA: chạy lại 3 quy tắc trên dữ liệu vừa sinh, so với kế hoạch
# =============================================================================
def detect_rules(tx):
    """Cài đặt tham chiếu của 3 quy tắc (mọi trạng thái giao dịch đều được xét)."""
    hits = {"R-A": set(), "R-B": set(), "R-C": set()}
    hits["R-A"] = set(tx.loc[tx["amount"] >= RA_THRESHOLD, "account_id"])

    rb = tx[(tx["amount"] >= RB_LOW) & (tx["amount"] < RB_HIGH)]
    for acct, g in rb.groupby("account_id"):
        times = sorted(g["ts"])
        for i, t in enumerate(times):                    # cửa sổ 7 ngày bắt đầu tại mỗi giao dịch
            j = bisect_left(times, t + timedelta(days=RB_WINDOW_DAYS))
            if j - i >= RB_MIN_COUNT:
                hits["R-B"].add(acct)
                break

    s = tx.sort_values(["account_id", "ts"])
    gap = s.groupby("account_id")["ts"].diff()
    hits["R-C"] = set(s.loc[(gap >= pd.Timedelta(days=RC_DORMANT_DAYS)) & (s["amount"] >= RC_MIN_AMOUNT), "account_id"])
    return hits


def validate(branches, customers, accounts, tx, plan):
    assert len(branches) == N_BRANCHES and len(customers) == N_CUSTOMERS
    assert len(accounts) == N_ACCOUNTS and len(tx) == N_TRANSACTIONS, len(tx)
    assert tx["transaction_id"].is_unique and accounts["account_id"].is_unique
    assert set(tx["account_id"]) <= set(accounts["account_id"]), "FK transactions -> accounts"
    assert set(accounts["customer_id"]) == set(customers["customer_id"]), "mỗi khách >= 1 tài khoản"
    assert (tx["amount"] > 0).all()
    assert tx["ts"].min() >= WINDOW_START and tx["ts"].max() <= WINDOW_END

    m = tx.merge(accounts[["account_id", "open_date", "customer_id"]], on="account_id")
    assert (m["ts"].dt.date >= m["open_date"]).all(), "R1: giao dịch trước ngày mở tài khoản"
    a = accounts.merge(customers[["customer_id", "birth_date"]], on="customer_id")
    age18 = a["birth_date"].apply(lambda d: d.replace(year=d.year + 18) if not (d.month == 2 and d.day == 29)
                                  else date(d.year + 18, 3, 1))
    assert (a["open_date"] >= age18).all(), "R2: khách chưa đủ 18 tuổi khi mở tài khoản"

    hits = detect_rules(tx)
    for rule in hits:
        planned = set(plan[rule])
        assert hits[rule] == planned, f"{rule}: phát hiện {sorted(hits[rule] ^ planned)} lệch kế hoạch"
    return hits


# =============================================================================
# 9. NẠP VÀO POSTGRES
# =============================================================================
def load_to_postgres(branches, customers, accounts, tx):
    import psycopg2  # import tại đây để --dry-run chạy được trên máy không có psycopg2

    conn = psycopg2.connect(host=os.environ.get("POSTGRES_HOST", "postgres-cole"), port=int(os.environ.get("POSTGRES_PORT", "5432")),
                            dbname=os.environ["BANKING_DB"], user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"])
    tables = [
        ("core.branches", branches, ["branch_id", "branch_name", "province"]),
        ("core.customers", customers, ["customer_id", "full_name", "birth_date", "email"]),
        ("core.accounts", accounts, ["account_id", "customer_id", "branch_id", "account_type", "open_date", "status"]),
        ("core.transactions", tx, ["transaction_id", "account_id", "transaction_type", "amount", "transaction_time", "status"]),
    ]
    try:
        with conn, conn.cursor() as cur:   # một transaction: lỗi giữa chừng → rollback toàn bộ
            cur.execute("TRUNCATE core.transactions, core.accounts, core.customers, core.branches")
            for name, df, cols in tables:                        # cha trước, con sau (thứ tự FK)
                buf = io.StringIO()
                df[cols].to_csv(buf, index=False, header=False, na_rep="\\N")
                buf.seek(0)
                cur.copy_expert(f"COPY {name} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)
                print(f"  {name:<20} {len(df):>7,} dòng")
    finally:
        conn.close()


# =============================================================================
# 10. MAIN
# =============================================================================
def build_all():
    rng = random.Random(SEED)
    branches = build_branches()
    accounts = build_accounts_skeleton(rng, list(branches["branch_id"]))
    customers = build_customers(rng, accounts)

    activity = {a: rng.lognormvariate(0, 0.8) for a in accounts["account_id"]}   # mức hoạt động mỗi tài khoản
    activity.update({a: activity[a] * 0.3 for a in accounts.loc[accounts["status"] == "closed", "account_id"]})

    plan = plan_scenarios(rng, accounts, activity)
    rows = build_background(rng, accounts, activity, plan, N_TRANSACTIONS - scenario_tx_count(plan))
    rows = add_scenarios(rng, rows, plan)
    n_fixed = fix_accidental_dormancy(rng, rows)

    tx = pd.DataFrame(rows).sort_values(["ts", "account_id"], kind="mergesort").reset_index(drop=True)
    tx["transaction_id"] = [f"TXN{i:010d}" for i in range(1, len(tx) + 1)]   # ID tăng theo thời gian
    tx["transaction_time"] = tx["ts"].apply(fmt_ts)

    hits = validate(branches, customers, accounts, tx, plan)
    return branches, customers, accounts, tx, plan, hits, n_fixed


def write_manifest(tx, plan, n_fixed):
    sc = tx[tx["scenario"].notna()]
    manifest = {
        "seed": SEED,
        "generated_by": "data_generator/generate_data.py",
        "data_window": {"start": fmt_ts(WINDOW_START), "end": fmt_ts(WINDOW_END)},
        "rule_definitions": {
            "R-A": f"Một giao dịch có amount >= {RA_THRESHOLD:,} VND (mô phỏng ngưỡng QĐ 11/2023/QĐ-TTg)",
            "R-B": f">= {RB_MIN_COUNT} giao dịch có {RB_LOW:,} <= amount < {RB_HIGH:,} trong {RB_WINDOW_DAYS} ngày liên tiếp (giả định)",
            "R-C": f"Giao dịch có amount >= {RC_MIN_AMOUNT:,} xảy ra sau >= {RC_DORMANT_DAYS} ngày không có giao dịch nào "
                   f"của cùng tài khoản; giao dịch đầu tiên của tài khoản không được xét (giả định)",
            "status_scope": "Mọi trạng thái (success/pending/failed) đều được xét khi kiểm tra quy tắc",
        },
        "expected_alert_accounts": {r: sorted(plan[r]) for r in ["R-A", "R-B", "R-C"]},
        "scenario_transactions": [
            {"transaction_id": r.transaction_id, "account_id": r.account_id, "role": r.scenario,
             "transaction_type": r.transaction_type, "amount": int(r.amount), "transaction_time": r.transaction_time}
            for r in sc.itertuples()
        ],
        "notes": {
            "normal_amount_cap": NORMAL_AMOUNT_CAP,
            "background_amounts_resampled_to_avoid_accidental_R-C": n_fixed,
            "limitation": "Giao dịch thường bị giới hạn < 300 triệu nên dữ liệu 'sạch' hơn thực tế; "
                          "cảnh báo chỉ đến từ kịch bản đã gieo.",
        },
    }
    os.makedirs(MANIFEST_DIR, exist_ok=True)
    path = os.path.join(MANIFEST_DIR, "scenario_manifest.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="không nạp Postgres, ghi CSV vào data/dry_run/")
    args = parser.parse_args()

    branches, customers, accounts, tx, plan, hits, n_fixed = build_all()
    print("Sinh dữ liệu xong — tự kiểm tra: số dòng, FK, R1 (ngày mở), R2 (18 tuổi), R-A/R-B/R-C khớp kế hoạch: OK")
    print("  Cảnh báo dự kiến: " + ", ".join(f"{r}={len(hits[r])} tài khoản" for r in hits))
    print(f"  Giao dịch kịch bản: {tx['scenario'].notna().sum()}  |  sinh lại số tiền để tránh R-C ngẫu nhiên: {n_fixed}")

    tx_out = tx.drop(columns=["ts", "scenario"])
    if args.dry_run:
        os.makedirs(DRY_RUN_DIR, exist_ok=True)
        for name, df in [("branches", branches), ("customers", customers), ("accounts", accounts), ("transactions", tx_out)]:
            df.to_csv(os.path.join(DRY_RUN_DIR, f"{name}.csv"), index=False)
        print(f"Dry-run: CSV ghi tại {DRY_RUN_DIR}")
    else:
        print("Nạp vào Postgres (xóa sạch core rồi nạp lại):")
        load_to_postgres(branches, customers, accounts, tx_out)
    print(f"Manifest: {write_manifest(tx, plan, n_fixed)}")


if __name__ == "__main__":
    main()

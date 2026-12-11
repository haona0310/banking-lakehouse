"""
inject_errors.py — Copy core sang landing rồi GIEO LỖI BẨN có kiểm soát.

Chạy SAU generate_data.py (trong container banking-client):
    docker exec banking-client python3 /home/spark/project/data_generator/inject_errors.py
Chạy thử không cần database (đọc data/dry_run/*.csv do generate_data.py --dry-run tạo):
    python3 data_generator/inject_errors.py --dry-run

Kết quả:
    - landing.branches / customers / accounts / transactions (mọi cột TEXT; xóa sạch rồi nạp lại)
    - data/manifests/error_manifest.json — "đáp án" cho DE-04: lỗi nào, ở dòng nào,
      cách xử lý khuyến nghị và số dòng đối soát dự kiến.

Nguyên tắc:
    - Mỗi dòng bị gieo TỐI ĐA 1 loại lỗi (các nhóm không chồng lấn) → đối soát
      landing = silver + quarantine + dedup_removed tính được chính xác.
    - KHÔNG gieo lỗi vào giao dịch kịch bản rủi ro (đọc từ scenario_manifest.json),
      để đánh giá cảnh báo AML ở DE-06 không bị nhiễu.
    - Không gieo lỗi làm "đứt dây chuyền" (vd quarantine khách hàng → tài khoản mồ côi);
      lỗi B5 ở khách hàng được khuyến nghị FLAG thay vì quarantine vì lý do này.
    - Seed riêng (43) để không phụ thuộc vào luồng ngẫu nhiên của generate_data.py.
"""

import argparse
import io
import json
import os
import random
from datetime import date, datetime, timedelta

import pandas as pd

SEED = 43
BATCH_AS_OF = "2026-12-01 00:00:00+07:00"   # thời điểm "chạy batch": giao dịch sau mốc này là tương lai (B4)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MANIFEST_DIR = os.path.join(PROJECT_DIR, "data", "manifests")
DRY_RUN_DIR = os.path.join(PROJECT_DIR, "data", "dry_run")

COLUMNS = {
    "branches": ["branch_id", "branch_name", "province"],
    "customers": ["customer_id", "full_name", "birth_date", "email"],
    "accounts": ["account_id", "customer_id", "branch_id", "account_type", "open_date", "status"],
    "transactions": ["transaction_id", "account_id", "transaction_type", "amount", "transaction_time", "status"],
}

# Số lượng lỗi gieo (giả định thiết kế — đủ để quan sát, nhỏ so với tổng)
TX_ERRORS = {"F1": 200, "F2": 1000, "F7": 100, "I3": 80, "I4": 40, "B1": 120, "B2": 100, "B3": 60, "B4": 40,
             "I1": 150, "I2": 50, "I5": 30}
CUS_ERRORS = {"F1": 20, "F3": 30, "F4": 20, "B5": 10, "I1": 10}
ACC_ERRORS = {"F1": 20, "F2": 50}

HANDLING = {
    "standardize": "Chuẩn hóa được mà không phải đoán → giữ lại trong Silver",
    "flag": "Giữ trong Silver kèm cột cảnh báo",
    "quarantine": "Đưa vào bảng quarantine kèm reason code, không vào Silver",
    "dedup": "Loại bản sao, ghi nhận số dòng bị loại",
}


# =============================================================================
# 1. ĐỌC CORE (dạng chuỗi — giống hệt cách landing lưu)
# =============================================================================
SQL_CORE = {
    "branches": "SELECT branch_id, branch_name, province FROM core.branches ORDER BY branch_id",
    "customers": "SELECT customer_id, full_name, birth_date::text, email FROM core.customers ORDER BY customer_id",
    "accounts": "SELECT account_id, customer_id, branch_id, account_type, open_date::text, status "
                "FROM core.accounts ORDER BY account_id",
    "transactions": "SELECT transaction_id, account_id, transaction_type, amount::text, "
                    "to_char(transaction_time AT TIME ZONE 'Asia/Ho_Chi_Minh', 'YYYY-MM-DD HH24:MI:SS') || '+07:00', "
                    "status FROM core.transactions ORDER BY transaction_id",
}


def connect():
    import psycopg2
    return psycopg2.connect(host=os.environ.get("POSTGRES_HOST", "postgres-cole"), port=int(os.environ.get("POSTGRES_PORT", "5432")),
                            dbname=os.environ["BANKING_DB"], user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"])


def read_core(dry_run):
    if dry_run:
        return {t: pd.read_csv(os.path.join(DRY_RUN_DIR, f"{t}.csv"), dtype=str, keep_default_na=False,
                               na_values=[""])[COLUMNS[t]].astype(object).where(lambda d: d.notna(), None)
                for t in COLUMNS}
    conn = connect()
    try:
        out = {}
        with conn.cursor() as cur:
            for t, sql in SQL_CORE.items():
                cur.execute(sql)
                out[t] = pd.DataFrame(cur.fetchall(), columns=COLUMNS[t], dtype=object)
        return out
    finally:
        conn.close()


# =============================================================================
# 2. TIỆN ÍCH GIEO LỖI
# =============================================================================
class Picker:
    """Rút các nhóm dòng KHÔNG chồng lấn từ một tập chỉ số đủ điều kiện."""

    def __init__(self, rng, indices):
        self.rng, self.pool = rng, list(indices)
        rng.shuffle(self.pool)

    def take(self, n):
        assert n <= len(self.pool), "không đủ dòng để gieo lỗi"
        chosen, self.pool = self.pool[:n], self.pool[n:]
        return sorted(chosen)


def pad(rng, s):
    """Thêm khoảng trắng đầu/cuối (lỗi F1)."""
    return rng.choice([" ", "  ", ""]) + s + rng.choice([" ", "  "])


def vary_case(rng, s):
    """'success' -> 'SUCCESS' / 'Success' / 'sUCCESS' (lỗi F2) — luôn khác bản gốc chữ thường."""
    return rng.choice([s.upper(), s.capitalize(), s[:1] + s[1:].upper()])


def vn_thousands(amount_text):
    return f"{int(amount_text):,}".replace(",", ".")         # 1500000 -> '1.500.000'


def to_ddmmyyyy(ts_text):
    dt = datetime.strptime(ts_text[:19], "%Y-%m-%d %H:%M:%S")
    return dt.strftime("%d/%m/%Y %H:%M:%S")                  # mất cả thông tin múi giờ


def shift_ts(ts_text, new_date):
    return new_date.isoformat() + ts_text[10:]               # giữ giờ:phút:giây và +07:00


def entry(code, desc, handling, keys, key_name, extra=None):
    e = {"code": code, "description": desc, "expected_handling": handling,
         "row_count": len(keys), key_name: keys}
    if extra:
        e.update(extra)
    return e


# =============================================================================
# 3. GIEO LỖI THEO BẢNG
# =============================================================================
def inject_transactions(rng, tx, accounts, scenario_ids):
    tx = tx.copy()
    open_map = dict(zip(accounts["account_id"], accounts["open_date"]))
    eligible = [i for i, tid in enumerate(tx["transaction_id"]) if tid not in scenario_ids]
    pick = Picker(rng, eligible)
    errs, k = [], TX_ERRORS
    tid = lambda idx: [tx.at[i, "transaction_id"] for i in idx]      # noqa: E731

    # --- lỗi sửa trên dòng có sẵn (mỗi dòng 1 lỗi) ---
    idx = pick.take(k["F1"]); keys = tid(idx)
    for n, i in enumerate(idx):
        col = "transaction_id" if n % 2 == 0 else "account_id"
        tx.at[i, col] = pad(rng, tx.at[i, col])
    errs.append(entry("F1", "Khoảng trắng thừa ở transaction_id hoặc account_id", "standardize", keys, "transaction_ids"))

    idx = pick.take(k["F2"]); keys = tid(idx)
    for n, i in enumerate(idx):
        col = "status" if n % 2 == 0 else "transaction_type"
        tx.at[i, col] = vary_case(rng, tx.at[i, col])
    errs.append(entry("F2", "Hoa/thường lẫn lộn ở status hoặc transaction_type", "standardize", keys, "transaction_ids"))

    idx = pick.take(k["F7"]); keys = tid(idx)
    half = len(idx) // 2
    for i in idx[:half]:
        tx.at[i, "amount"] = vn_thousands(tx.at[i, "amount"])
    for i in idx[half:]:
        tx.at[i, "transaction_time"] = to_ddmmyyyy(tx.at[i, "transaction_time"])
    errs.append(entry("F7", "Số tiền dạng '1.500.000' (một nửa) hoặc thời gian dạng 'dd/mm/yyyy HH:MM:SS' không múi giờ "
                      "(một nửa)", "standardize", keys, "transaction_ids",
                      {"note": "Nâng cao: nếu chưa viết logic parse thì quarantine — khi đó số đối soát thay đổi tương ứng"}))

    idx = pick.take(k["I3"]); keys = tid(idx)
    for n, i in enumerate(idx):
        tx.at[i, "account_id"] = f"ACC9{n:05d}"                     # ACC900000.. không tồn tại (core chỉ đến ACC001500)
    errs.append(entry("I3", "account_id không tồn tại trong accounts (orphan FK)", "quarantine", keys, "transaction_ids"))

    idx = pick.take(k["I4"]); keys = tid(idx)
    for n, i in enumerate(idx):
        tx.at[i, "transaction_id" if n % 2 == 0 else "account_id"] = None
    errs.append(entry("I4", "NULL ở transaction_id (một nửa) hoặc account_id (một nửa)", "quarantine", keys,
                      "original_transaction_ids", {"note": "Dòng có transaction_id NULL được nhận diện bằng ID gốc ở đây"}))

    idx = pick.take(k["B1"]); keys = tid(idx)
    third = len(idx) // 3
    for n, i in enumerate(idx):
        tx.at[i, "amount"] = None if n < third else ("0" if n < 2 * third else "-" + tx.at[i, "amount"])
    errs.append(entry("B1", "amount NULL / bằng 0 / âm (mỗi loại 1/3)", "quarantine", keys, "transaction_ids"))

    idx = pick.take(k["B2"]); keys = tid(idx)
    for i in idx:
        open_d = date.fromisoformat(open_map[tx.at[i, "account_id"]])
        tx.at[i, "transaction_time"] = shift_ts(tx.at[i, "transaction_time"], open_d - timedelta(days=rng.randint(1, 60)))
    errs.append(entry("B2", "transaction_time trước open_date của tài khoản (1–60 ngày)", "quarantine", keys, "transaction_ids"))

    idx = pick.take(k["B3"]); keys = tid(idx)
    for n, i in enumerate(idx):
        if n % 2 == 0:
            tx.at[i, "transaction_type"] = "refund"
        else:
            tx.at[i, "status"] = "done"
    errs.append(entry("B3", "Giá trị ngoài danh mục: transaction_type='refund' hoặc status='done'", "quarantine", keys,
                      "transaction_ids"))

    idx = pick.take(k["B4"]); keys = tid(idx)
    for i in idx:
        tx.at[i, "transaction_time"] = shift_ts(tx.at[i, "transaction_time"], date(2027, 1, 1) + timedelta(days=rng.randint(0, 180)))
    errs.append(entry("B4", f"transaction_time sau thời điểm chạy batch {BATCH_AS_OF} (năm 2027)", "quarantine", keys,
                      "transaction_ids"))

    # --- lỗi THÊM dòng mới (nguồn lấy từ các dòng chưa bị gieo lỗi) ---
    added = []
    idx = pick.take(k["I1"]); keys = tid(idx)
    added += [tx.loc[i].copy() for i in idx]
    errs.append(entry("I1", "Bản sao giống hệt 100% (thêm dòng)", "dedup", keys, "transaction_ids"))

    idx = pick.take(k["I2"]); keys = tid(idx)
    for i in idx:
        row = tx.loc[i].copy()
        row["amount"] = str(int(tx.at[i, "amount"]) * rng.choice([10, 100]))   # cùng ID, khác số tiền
        added.append(row)
    errs.append(entry("I2", "Cùng transaction_id nhưng khác amount (thêm 1 dòng xung đột)", "quarantine", keys, "transaction_ids",
                      {"note": "Không biết bản nào đúng → quarantine CẢ 2 dòng (bản gốc + bản xung đột)"}))

    idx = pick.take(k["I5"]); keys = tid(idx)
    for i in idx:
        row = tx.loc[i].copy()
        row["transaction_id"] = pad(rng, row["transaction_id"])
        added.append(row)
    errs.append(entry("I5", "Bản sao chỉ khác khoảng trắng ở transaction_id → trùng hệt sau TRIM (thêm dòng)", "dedup", keys,
                      "transaction_ids", {"note": "Chỉ phát hiện được nếu TRIM TRƯỚC khi khử trùng"}))

    landing = pd.concat([tx, pd.DataFrame(added)], ignore_index=True)
    landing = landing.sample(frac=1, random_state=SEED).reset_index(drop=True)   # xáo thứ tự như dữ liệu thật

    n_core = len(tx)
    dedup = k["I1"] + k["I5"]
    quarantine = sum(k[c] for c in ["I3", "I4", "B1", "B2", "B3", "B4"]) + 2 * k["I2"]
    lost = sum(k[c] for c in ["I3", "I4", "B1", "B2", "B3", "B4", "I2"])
    expected = {"core_rows": n_core, "landing_rows": len(landing), "dedup_removed": dedup,
                "quarantined_rows": quarantine, "silver_rows": len(landing) - dedup - quarantine,
                "core_records_missing_from_silver": lost,
                "check": "landing_rows = silver_rows + quarantined_rows + dedup_removed; "
                         "silver_rows = core_rows - core_records_missing_from_silver"}
    assert expected["silver_rows"] == n_core - lost
    return landing, errs, expected


def inject_customers(rng, cus, accounts):
    cus = cus.copy()
    first_open = accounts.groupby("customer_id")["open_date"].min()
    with_email = [i for i in range(len(cus)) if cus.at[i, "email"] is not None]
    pick_email = Picker(rng, with_email)
    f3, f4 = pick_email.take(CUS_ERRORS["F3"]), pick_email.take(CUS_ERRORS["F4"])
    pick = Picker(rng, [i for i in range(len(cus)) if i not in set(f3) | set(f4)])
    f1, b5, i1 = pick.take(CUS_ERRORS["F1"]), pick.take(CUS_ERRORS["B5"]), pick.take(CUS_ERRORS["I1"])
    cid = lambda idx: [cus.at[i, "customer_id"] for i in idx]      # noqa: E731
    errs = []

    keys = cid(f1)
    for i in f1:
        cus.at[i, "full_name"] = pad(rng, cus.at[i, "full_name"])
    errs.append(entry("F1", "Khoảng trắng thừa ở full_name", "standardize", keys, "customer_ids"))

    keys = cid(f3)
    for n, i in enumerate(f3):
        e = cus.at[i, "email"]
        cus.at[i, "email"] = [e.replace("@", ""), e.split("@")[0] + "@", e.replace("@", "@@"), e.replace(".", " ")][n % 4]
    errs.append(entry("F3", "Email sai định dạng (thiếu/thừa @, có khoảng trắng)", "flag", keys, "customer_ids",
                      {"note": "Email sai không làm sai giao dịch → giữ khách hàng, gắn cờ"}))

    keys = cid(f4)
    for n, i in enumerate(f4):
        cus.at[i, "email"] = "" if n % 2 == 0 else "N/A"
    errs.append(entry("F4", "Email là chuỗi rỗng '' hoặc 'N/A' thay vì NULL", "standardize", keys, "customer_ids",
                      {"note": "Chuẩn hóa về NULL"}))

    keys = cid(b5)
    for i in b5:
        fo = date.fromisoformat(first_open[cus.at[i, "customer_id"]])
        cus.at[i, "birth_date"] = (fo - timedelta(days=rng.randint(10 * 365, 17 * 365))).isoformat()
    errs.append(entry("B5", "birth_date làm khách chưa đủ 18 tuổi tại ngày mở tài khoản đầu tiên", "flag", keys, "customer_ids",
                      {"note": "Khuyến nghị FLAG: nếu quarantine khách hàng thì tài khoản và giao dịch của họ thành mồ côi "
                               "ở Silver (lỗi dây chuyền) — muốn quarantine phải xử lý cả chuỗi"}))

    keys = cid(i1)
    landing = pd.concat([cus, cus.loc[i1]], ignore_index=True).sample(frac=1, random_state=SEED).reset_index(drop=True)
    errs.append(entry("I1", "Bản sao giống hệt 100% (thêm dòng)", "dedup", keys, "customer_ids"))

    expected = {"core_rows": len(cus), "landing_rows": len(landing), "dedup_removed": len(i1),
                "quarantined_rows": 0, "silver_rows": len(cus), "flagged_rows": len(f3) + len(b5)}
    return landing, errs, expected


def inject_accounts(rng, acc):
    acc = acc.copy()
    pick = Picker(rng, range(len(acc)))
    f1, f2 = pick.take(ACC_ERRORS["F1"]), pick.take(ACC_ERRORS["F2"])
    aid = lambda idx: [acc.at[i, "account_id"] for i in idx]       # noqa: E731
    errs = []
    keys = aid(f1)
    for i in f1:
        acc.at[i, "account_id"] = pad(rng, acc.at[i, "account_id"])
    errs.append(entry("F1", "Khoảng trắng thừa ở account_id", "standardize", keys, "account_ids",
                      {"note": "Nếu không TRIM, giao dịch của các tài khoản này sẽ không join được → tưởng là orphan"}))
    keys = aid(f2)
    for n, i in enumerate(f2):
        col = "status" if n % 2 == 0 else "account_type"
        acc.at[i, col] = vary_case(rng, acc.at[i, col])
    errs.append(entry("F2", "Hoa/thường lẫn lộn ở status hoặc account_type", "standardize", keys, "account_ids"))
    expected = {"core_rows": len(acc), "landing_rows": len(acc), "dedup_removed": 0, "quarantined_rows": 0,
                "silver_rows": len(acc)}
    return acc.sample(frac=1, random_state=SEED).reset_index(drop=True), errs, expected


def inject_branches(br):
    br = br.copy()
    variants = {"BR002": "HN", "BR004": "TP.HCM", "BR005": "Hồ Chí Minh"}
    for bid, v in variants.items():
        br.loc[br["branch_id"] == bid, "province"] = v
    br.loc[br["branch_id"] == "BR007", "branch_id"] = " BR007 "
    errs = [
        entry("F5", "Tên tỉnh không thống nhất: 'HN', 'TP.HCM', 'Hồ Chí Minh'", "standardize", sorted(variants), "branch_ids",
              {"note": "Chuẩn hóa bằng bảng ánh xạ về 'Hà Nội' / 'TP. Hồ Chí Minh'"}),
        entry("F1", "Khoảng trắng thừa ở branch_id", "standardize", ["BR007"], "branch_ids"),
    ]
    expected = {"core_rows": len(br), "landing_rows": len(br), "dedup_removed": 0, "quarantined_rows": 0,
                "silver_rows": len(br)}
    return br, errs, expected


# =============================================================================
# 4. NẠP LANDING + MANIFEST
# =============================================================================
def load_landing(tables):
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("TRUNCATE landing.transactions, landing.accounts, landing.customers, landing.branches")
            for t in ["branches", "customers", "accounts", "transactions"]:
                buf = io.StringIO()
                # NULL ghi là \N; chuỗi rỗng '' (lỗi F4) vẫn là chuỗi rỗng, không bị biến thành NULL
                tables[t][COLUMNS[t]].to_csv(buf, index=False, header=False, na_rep="\\N")
                buf.seek(0)
                cur.copy_expert(f"COPY landing.{t} ({', '.join(COLUMNS[t])}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)
                print(f"  landing.{t:<14} {len(tables[t]):>7,} dòng")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="đọc data/dry_run/*.csv, ghi landing ra CSV thay vì Postgres")
    args = parser.parse_args()

    with open(os.path.join(MANIFEST_DIR, "scenario_manifest.json"), encoding="utf-8") as f:
        scenario_ids = {s["transaction_id"] for s in json.load(f)["scenario_transactions"]}

    rng = random.Random(SEED)
    core = read_core(args.dry_run)
    tables, manifest_tables = {}, {}
    for name, fn in [("branches", lambda: inject_branches(core["branches"])),
                     ("customers", lambda: inject_customers(rng, core["customers"], core["accounts"])),
                     ("accounts", lambda: inject_accounts(rng, core["accounts"])),
                     ("transactions", lambda: inject_transactions(rng, core["transactions"], core["accounts"], scenario_ids))]:
        tables[name], errs, expected = fn()
        manifest_tables[name] = {"errors": errs, "expected_reconciliation": expected}

    manifest = {
        "seed": SEED, "generated_by": "data_generator/inject_errors.py", "batch_as_of": BATCH_AS_OF,
        "principles": ["Mỗi dòng có tối đa 1 lỗi gieo (các nhóm không chồng lấn)",
                       "Không gieo lỗi vào giao dịch kịch bản rủi ro (scenario_manifest.json)",
                       "Số đối soát tính theo expected_handling khuyến nghị; DE-04 có thể chọn khác nhưng phải giải thích"],
        "handling_definitions": HANDLING,
        "tables": manifest_tables,
    }
    os.makedirs(MANIFEST_DIR, exist_ok=True)
    path = os.path.join(MANIFEST_DIR, "error_manifest.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)

    print("Gieo lỗi xong. Đối soát dự kiến (landing = silver + quarantine + dedup):")
    for t, m in manifest_tables.items():
        e = m["expected_reconciliation"]
        print(f"  {t:<13} core={e['core_rows']:>7,}  landing={e['landing_rows']:>7,}  silver={e['silver_rows']:>7,}  "
              f"quarantine={e['quarantined_rows']:>4}  dedup={e['dedup_removed']:>4}")

    if args.dry_run:
        for t, df in tables.items():
            df[COLUMNS[t]].to_csv(os.path.join(DRY_RUN_DIR, f"landing_{t}.csv"), index=False, na_rep="\\N")
        print(f"Dry-run: CSV landing ghi tại {DRY_RUN_DIR}")
    else:
        print("Nạp vào Postgres (xóa sạch landing rồi nạp lại):")
        load_landing(tables)
    print(f"Manifest: {path}")


if __name__ == "__main__":
    main()

-- =====================================================================
-- create_source_tables.sql — chạy trong database banking_db
-- Tạo schema core (sạch, có constraint) và landing (thô, toàn TEXT).
-- Idempotent: chạy lại bao nhiêu lần cũng cho cùng kết quả.
-- CẢNH BÁO: phần 0 XÓA dữ liệu trong 8 bảng của dự án (chỉ trong banking_db).
-- =====================================================================

-- ---------------------------------------------------------------------
-- 0. "CREATE OR REPLACE": PostgreSQL không có CREATE OR REPLACE TABLE,
--    nên xóa trước rồi tạo lại. Thứ tự: bảng CON trước, bảng CHA sau
--    (ngược với thứ tự tạo), vì không xóa được bảng cha khi còn FK trỏ tới.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS core.transactions;
DROP TABLE IF EXISTS core.accounts;
DROP TABLE IF EXISTS core.customers;
DROP TABLE IF EXISTS core.branches;

DROP TABLE IF EXISTS landing.transactions;
DROP TABLE IF EXISTS landing.accounts;
DROP TABLE IF EXISTS landing.customers;
DROP TABLE IF EXISTS landing.branches;

CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS landing;

-- ---------------------------------------------------------------------
-- 1. CORE — dữ liệu sạch, đủ constraint (theo docs/data_dictionary.xlsx, sheet Columns)
--    Thứ tự tạo: bảng CHA trước, bảng CON sau (FK chỉ trỏ được tới bảng đã tồn tại).
--    ID là mã chuỗi do generator cấp (không dùng identity) + CHECK định dạng bằng regex.
-- ---------------------------------------------------------------------
CREATE TABLE core.branches (
    branch_id         VARCHAR(5)     PRIMARY KEY CHECK (branch_id ~ '^BR[0-9]{3}$'),
    branch_name       VARCHAR(100)   NOT NULL UNIQUE,
    province          VARCHAR(50)    NOT NULL
);

CREATE TABLE core.customers (
    customer_id       VARCHAR(8)     PRIMARY KEY CHECK (customer_id ~ '^CUS[0-9]{5}$'),
    full_name         VARCHAR(100)   NOT NULL,
    birth_date        DATE           NOT NULL,
    email             VARCHAR(255)                 -- cho phép NULL: khách có thể không cung cấp
);

CREATE TABLE core.accounts (
    account_id        VARCHAR(9)     PRIMARY KEY CHECK (account_id ~ '^ACC[0-9]{6}$'),
    customer_id       VARCHAR(8)     NOT NULL REFERENCES core.customers (customer_id),
    branch_id         VARCHAR(5)     NOT NULL REFERENCES core.branches (branch_id),
    account_type      VARCHAR(20)    NOT NULL CHECK (account_type IN ('checking', 'savings')),
    open_date         DATE           NOT NULL,
    status            VARCHAR(10)    NOT NULL CHECK (status IN ('active', 'closed', 'frozen'))
);

CREATE TABLE core.transactions (
    transaction_id    VARCHAR(13)    PRIMARY KEY CHECK (transaction_id ~ '^TXN[0-9]{10}$'),
    account_id        VARCHAR(9)     NOT NULL REFERENCES core.accounts (account_id),
    transaction_type  VARCHAR(20)    NOT NULL CHECK (transaction_type IN ('deposit', 'withdrawal', 'payment')),
    amount            NUMERIC(18,0)  NOT NULL CHECK (amount > 0),   -- VND, luôn dương
    transaction_time  TIMESTAMPTZ    NOT NULL,
    status            VARCHAR(10)    NOT NULL CHECK (status IN ('success', 'pending', 'failed'))
);

-- Ghi chú: quy tắc liên bảng (giao dịch không trước open_date, khách đủ 18 tuổi)
-- KHÔNG viết được bằng CHECK → kiểm tra ở generator và Silver (sheet Business_Rules).

-- ---------------------------------------------------------------------
-- 2. LANDING — cùng tên bảng, cùng tên cột, KHÔNG constraint, mọi cột TEXT.
--    Lý do TEXT: chứa được mọi dạng lỗi gieo vào —
--      ' BR001 ' (F1, dài hơn VARCHAR(5)), '1.500.000' (F7, không phải số),
--      '07/12/2026' (F7, không phải DATE), NULL ở cột khóa (I4), trùng ID (I1, I2).
--    Không PK → cho phép trùng; không FK → cho phép orphan (I3); không CHECK → cho phép amount âm (B1).
-- ---------------------------------------------------------------------
CREATE TABLE landing.branches (
    branch_id         TEXT,
    branch_name       TEXT,
    province          TEXT
);

CREATE TABLE landing.customers (
    customer_id       TEXT,
    full_name         TEXT,
    birth_date        TEXT,
    email             TEXT
);

CREATE TABLE landing.accounts (
    account_id        TEXT,
    customer_id       TEXT,
    branch_id         TEXT,
    account_type      TEXT,
    open_date         TEXT,
    status            TEXT
);

CREATE TABLE landing.transactions (
    transaction_id    TEXT,
    account_id        TEXT,
    transaction_type  TEXT,
    amount            TEXT,
    transaction_time  TEXT,
    status            TEXT
);

-- ---------------------------------------------------------------------
-- 3. Kiểm tra: phải ra 8 dòng
-- ---------------------------------------------------------------------
-- SELECT table_schema, table_name FROM information_schema.tables
-- WHERE table_schema IN ('core','landing') ORDER BY 1, 2;

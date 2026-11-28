# -*- coding: utf-8 -*-
"""domain-data/data 의 CSV 3개로 SQLite 데이터베이스(driving.db)를 처음부터 다시 만든다.

    python tools/build_db.py                       # ../domain-data/data -> driving.db
    python tools/build_db.py --csv-dir 새폴더 --out 다른이름.db

CSV가 새로 오면 같은 명령으로 다시 만든다. 설계는 아래 SPEC 이 전부다.
  - 타입: 날짜 · 시각 · 연월은 ISO 문자열(TEXT), true/false 는 INTEGER 1/0, 나머지는 TEXT / INTEGER / REAL
  - 빈 칸: nullable 로 표시한 컬럼(s1~s10)만 NULL 로 넣는다. 그 밖의 컬럼에 빈 칸이 있으면 멈춘다.
  - 값이 타입에 맞지 않거나, 헤더가 SPEC 과 다르거나, 기본 키가 겹치면 멈춘다 (조용히 고치지 않는다).
  - 다 넣은 뒤 CSV 행 수 = DB 행 수, 외래 키 위반 0건, 가중치 합 100 을 확인하고, 모두 통과해야 driving.db 를 교체한다.
    하나라도 실패하면 기존 driving.db 는 그대로 두고 종료 코드 1 로 끝난다.
"""
import argparse
import csv
import os
import re
import sqlite3
import sys
from datetime import date, datetime

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# ---------------------------------------------------------------- 설계 (SPEC)
# 컬럼: (이름, 종류, nullable). 종류: text / int / real / bool / date / ts / ym
# 부모 테이블이 앞에 오도록 적은 순서가 적재 순서다.
SPEC = {
    "customer_vin": dict(
        cols=[("company_id", "text"), ("company_name", "text"), ("vin", "text")],
        pk=["vin"],
        indexes=[["company_id"]],
    ),
    "item_weights": dict(
        cols=[("item", "text"), ("item_name", "text"), ("weight_pct", "int")],
        pk=["item"],
        checks=["weight_pct BETWEEN 0 AND 100"],
    ),
    # 운행한 날만 행이 있다. 항목 점수 s1~s10 은 비어 있을 수 있다(NULL). 0점이 아니다.
    "daily_driving_items": dict(
        cols=[("date", "date"), ("vin", "text"),
              ("s1", "int", True), ("s2", "int", True), ("s3", "int", True), ("s4", "int", True), ("s5", "int", True),
              ("s6", "int", True), ("s7", "int", True), ("s8", "int", True), ("s9", "int", True), ("s10", "int", True)],
        pk=["date", "vin"],
        fks=[("vin", "customer_vin", "vin")],
        indexes=[["vin"]],
        checks=[f"s{i} BETWEEN 0 AND 100" for i in range(1, 11)],  # NULL 은 CHECK 를 통과한다
        without_rowid=True,
    ),
}

WEIGHT_SUM = 100  # item_weights.weight_pct 의 합

SQL_TYPE = {"text": "TEXT", "int": "INTEGER", "real": "REAL", "bool": "INTEGER",
            "date": "TEXT", "ts": "TEXT", "ym": "TEXT"}
YM = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
INT = re.compile(r"^-?\d+$")
REAL = re.compile(r"^-?\d+(\.\d+)?$")


def norm(col):
    """(이름, 종류) 또는 (이름, 종류, nullable) -> (이름, 종류, nullable)"""
    return (col[0], col[1], col[2] if len(col) > 2 else False)


def ddl(table, s):
    lines = []
    for name, kind, nullable in map(norm, s["cols"]):
        c = f'  "{name}" {SQL_TYPE[kind]}' + ("" if nullable else " NOT NULL")
        if kind == "bool":
            c += f' CHECK ("{name}" IN (0,1))'
        lines.append(c)
    lines.append("  PRIMARY KEY (" + ", ".join(f'"{c}"' for c in s["pk"]) + ")")
    for u in s.get("unique", []):
        lines.append("  UNIQUE (" + ", ".join(f'"{c}"' for c in u) + ")")
    for col, pt, pc in s.get("fks", []):
        lines.append(f'  FOREIGN KEY ("{col}") REFERENCES "{pt}" ("{pc}")')
    for ck in s.get("checks", []):
        lines.append(f"  CHECK ({ck})")
    tail = " WITHOUT ROWID" if s.get("without_rowid") else ""
    out = [f'CREATE TABLE "{table}" (\n' + ",\n".join(lines) + f"\n){tail};"]
    for cols in s.get("indexes", []):
        out.append(f'CREATE INDEX "ix_{table}_{"_".join(cols)}" ON "{table}" ({", ".join(chr(34)+c+chr(34) for c in cols)});')
    return out


class LoadError(Exception):
    pass


def convert(v, kind, where):
    try:
        if kind == "text":
            return v
        if kind == "int":
            if not INT.match(v):
                raise ValueError
            return int(v)
        if kind == "real":
            if not REAL.match(v):
                raise ValueError
            return float(v)
        if kind == "bool":
            if v not in ("true", "false"):
                raise ValueError
            return 1 if v == "true" else 0
        if kind == "date":
            if len(v) != 10:
                raise ValueError
            date.fromisoformat(v)
            return v
        if kind == "ts":
            datetime.strptime(v, "%Y-%m-%d %H:%M:%S")
            return v
        if kind == "ym":
            if not YM.match(v):
                raise ValueError
            return v
    except ValueError:
        raise LoadError(f"{where}: '{v}' 은(는) {kind} 형식이 아님") from None
    raise AssertionError(kind)


def load_table(con, csv_dir, table, s):
    path = os.path.join(csv_dir, table + ".csv")
    if not os.path.exists(path):
        raise LoadError(f"{table}: {path} 없음")
    cols = [norm(c) for c in s["cols"]]
    with open(path, encoding="utf-8-sig", newline="") as f:  # Excel 용 BOM 은 벗긴다
        reader = csv.reader(f)
        header = next(reader, None)
        if header != [c[0] for c in cols]:
            raise LoadError(f"{table}: 헤더가 설계와 다름\n  CSV  : {header}\n  설계 : {[c[0] for c in cols]}")
        rows = []
        for n, r in enumerate(reader, start=2):
            if len(r) != len(cols):
                raise LoadError(f"{table}.csv {n}행: 칸 수 {len(r)} (기대 {len(cols)})")
            out = []
            for (name, kind, nullable), v in zip(cols, r):
                if v == "":
                    if not nullable:
                        raise LoadError(f"{table}.{name} {n}행: 빈 칸인데 NOT NULL 컬럼")
                    out.append(None)
                else:
                    out.append(convert(v, kind, f"{table}.{name} {n}행"))
            rows.append(out)
    q = f'INSERT INTO "{table}" VALUES ({",".join("?" * len(cols))})'
    try:
        con.executemany(q, rows)
    except sqlite3.IntegrityError as e:
        raise LoadError(f"{table}: {e}") from None
    return len(rows)


def csv_row_count(csv_dir, table):
    with open(os.path.join(csv_dir, table + ".csv"), encoding="utf-8-sig", newline="") as f:
        return sum(1 for _ in csv.reader(f)) - 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv-dir", default=os.path.join(os.path.dirname(HERE), "domain-data", "data"))
    ap.add_argument("--out", default=os.path.join(HERE, "driving.db"))
    a = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")

    extra = sorted(set(f[:-4] for f in os.listdir(a.csv_dir) if f.endswith(".csv")) - set(SPEC))
    if extra:
        print(f"경고: 설계에 없는 CSV 는 무시함: {extra}")

    tmp = a.out + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    con = sqlite3.connect(tmp)
    con.execute("PRAGMA foreign_keys = ON")
    con.execute("PRAGMA journal_mode = OFF")
    con.execute("PRAGMA synchronous = OFF")
    ok = True
    try:
        for table, s in SPEC.items():
            for stmt in ddl(table, s):
                con.execute(stmt)
        for table, s in SPEC.items():
            con.execute("BEGIN")
            load_table(con, a.csv_dir, table, s)
            con.execute("COMMIT")
    except LoadError as e:
        con.close()
        os.remove(tmp)
        print(f"실패: {e}\n기존 {os.path.basename(a.out)} 는 그대로 둠.")
        return 1

    # 외래 키 위반: 테이블별로 센다
    viol = {t: 0 for t in SPEC}
    for t, *_ in con.execute("PRAGMA foreign_key_check"):
        viol[t] += 1

    print(f"{'테이블':24s}{'CSV 행':>10s}{'DB 행':>10s}{'FK 위반':>9s}")
    for table in SPEC:
        c = csv_row_count(a.csv_dir, table)
        d = con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        flag = "" if (c == d and viol[table] == 0) else "  <-- 불일치"
        ok &= (flag == "")
        print(f"{table:24s}{c:>10,d}{d:>10,d}{viol[table]:>9,d}{flag}")

    wsum = con.execute("SELECT SUM(weight_pct) FROM item_weights").fetchone()[0]
    print(f"가중치 합: {wsum} (기대 {WEIGHT_SUM})")
    ok &= wsum == WEIGHT_SUM

    integrity = con.execute("PRAGMA integrity_check").fetchone()[0]
    print(f"integrity_check: {integrity}")
    ok &= integrity == "ok"
    con.execute("ANALYZE")
    con.close()
    if not ok:
        print(f"검증 실패. 기존 {os.path.basename(a.out)} 는 그대로 두고 {tmp} 를 남김.")
        return 1
    os.replace(tmp, a.out)
    print(f"완료: {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

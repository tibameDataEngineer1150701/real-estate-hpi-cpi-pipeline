# 匯入必要套件
from pathlib import Path

import pandas as pd  # 用來處理資料表（DataFrame）
from loguru import logger  # 日誌工具，用來輸出 log 訊息
from sqlalchemy import URL, create_engine, text  # 建立資料庫連線的工具（SQLAlchemy）

from crawler.config import (
    MYSQL_HOST,
    MYSQL_PORT,
    MYSQL_ACCOUNT,
    MYSQL_PASSWORD,
    MYSQL_DATABASE,
)

# 專案根目錄
PROJECT_DIR = Path(__file__).resolve().parent.parent

# 資料輸出位置一致
PROCESSED_DIR = PROJECT_DIR / "processed"

# 只列出已確認的資料檔案
DATASETS = {
    "housing_txn_qtr": PROCESSED_DIR / "residential_transactions_quarterly.csv",
    "housing_price_index": PROCESSED_DIR / "housing_price_index.csv",
    "cpi": PROCESSED_DIR / "cpi.csv",
    "hpi": PROCESSED_DIR / "real_hpi.csv",
    "down_pmt_target": PROCESSED_DIR / "down_payment_target.csv"
}


def create_db_engine():
    """使用 crawler.config 的設定建立 MySQL 連線
    MYSQL_ACCOUNT：使用現有設定中的帳號名稱
    MYSQL_PASSWORD：沿用 config.py 從環境變數或 local.ini 取得的密碼
    MYSQL_HOST、MYSQL_PORT、MYSQL_DATABASE：由 config.py 管理。
    """
    url = URL.create(
        drivername="mysql+pymysql",
        username=MYSQL_ACCOUNT,
        password=MYSQL_PASSWORD,
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        database=MYSQL_DATABASE,
    )

    return create_engine(
        url,
        pool_pre_ping=True,
        pool_recycle=3600,
    )

def upsert_cpi(engine, df: pd.DataFrame):
    """CPI 資料匯入 MySQL, mydb沒有該筆資料: INSERT 新增, 已存在相同主鍵/唯一鍵: UPDATE 更新"""

    sql = text("""
        INSERT INTO cpi
            (period, cpi_index)
        VALUES
            (:period, :cpi_index)
        AS new
        ON DUPLICATE KEY UPDATE
            cpi_index = new.cpi_index""")

    records = (
        df.astype(object)
        .where(pd.notna(df), None)
        .to_dict(orient="records"))

    with engine.begin() as conn:
        conn.execute(sql, records)

    logger.success(f"cpi UPSERT 完成，共處理 {len(records)} rows")

def upsert_hpi(engine, df: pd.DataFrame):
    """HPI 資料匯入 MySQL, mydb沒有該筆資料: INSERT 新增, 已存在相同主鍵/唯一鍵: UPDATE 更新"""

    sql = text("""
        INSERT INTO housing_price_index
            (period, region, housing_price_index)
        VALUES
            (:period, :region, :housing_price_index)
        AS new
        ON DUPLICATE KEY UPDATE
            housing_price_index = new.housing_price_index""")

    # 將 DataFrame 轉成 SQLAlchemy 可執行的資料格式
    records = (
        df.astype(object)
        .where(pd.notna(df), None)
        .to_dict(orient="records"))

    # 使用 transaction，確保整批資料一起提交
    with engine.begin() as conn:
        conn.execute(sql, records)

    logger.success(f"housing_price_index UPSERT 完成，共處理 {len(records)} rows")


def upload_csv(engine, table_name: str, file_path: Path):
    """讀取 CSV 並匯入指定的 MySQL 資料表。"""
    if not file_path.exists():
        raise FileNotFoundError(f"找不到資料檔案：{file_path}")

    df = pd.read_csv(file_path)

    # 確認 Python 讀取的欄位名稱與值皆正確
    logger.info(f"CSV columns: {df.columns.tolist()}")

    # 僅住宅交易資料才檢查 transaction_type
    if table_name == "housing_txn_qtr":
        logger.info(
            f"transaction_type values:\n"
            f"{df['transaction_type'].value_counts(dropna=False)}")

        logger.info(
            f"transaction_type sample:\n"
            f"{df[['period', 'municipality', 'transaction_type']].head(10)}")

    if df.empty:
        raise ValueError(f"資料檔案沒有資料：{file_path}")

    if df.columns.duplicated().any():
        raise ValueError(f"存在重複欄位：{file_path}")

    logger.info(
        f"準備匯入 {table_name}："
        f"{len(df)} rows，{len(df.columns)} columns"
    )

    if table_name == "housing_txn_qtr":
        logger.info(
            f"準備寫入 MySQL 的 transaction_type：\n"
            f"{df['transaction_type'].value_counts(dropna=False)}"
        )

        logger.info(
            f"transaction_type NULL 數量："
            f"{df['transaction_type'].isna().sum()}"
        )

    # 注意：append 把 CSV 資料新增到資料表，不主動覆蓋整張表、不自動判斷哪些資料已存在
    # CPI, HPI 使用 UPSERT，避免重複季度資料造成唯一索引衝突
    if table_name == "cpi":
        upsert_cpi(engine, df)
        return
    if table_name == "housing_price_index":
        upsert_hpi(engine, df)
        return

    # 其他資料表維持 append，不會影響 housing_txn_qtr 的原本匯入方式
    df.to_sql(
        name=table_name,
        con=engine,
        if_exists="append",
        index=False,
        chunksize=1000,
        method="multi",
    )

    logger.success(
        f"{table_name} 匯入完成，共 {len(df)} rows"
    )


def main():
    engine = create_db_engine()

    try:
        # 先確認資料庫可以連線
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        logger.success("MySQL connection successful")

        # 逐一匯入資料表
        for table_name, file_path in DATASETS.items():
            upload_csv(engine, table_name, file_path)

    except Exception:
        logger.exception("MySQL data upload failed")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()

import pandas as pd
import mysql.connector
import logging

# ---------- 1. Logging Setup ----------
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# ---------- Files ----------
EVENT_FILE = "sessions.csv"
CONTACT_FILE = "contacted_users.csv"

# ---------- 2. MySQL Connection ----------
conn = mysql.connector.connect(
    host="localhost",
    user="root",
    password="Passwordhereenter"
)
cursor = conn.cursor()

cursor.execute("CREATE DATABASE IF NOT EXISTS ecommerce_db")
conn.database = "ecommerce_db"

cursor.execute("""
CREATE TABLE IF NOT EXISTS abandoned_leads (
    session_id VARCHAR(50),
    masked_user_id VARCHAR(50),
    product_id VARCHAR(50),
    abandonment_time DATETIME
)
""")
conn.commit()

# ---------- 3. Main Data Process ----------
def transform_and_analyze():

    logging.info("Starting data pipeline...")

    # --- INGESTION ---
    try:
        events   = pd.read_csv(EVENT_FILE)
        contacted = pd.read_csv(CONTACT_FILE)
    except FileNotFoundError as e:
        logging.error(f"CSV file not found: {e}")
        return

    # ── FIX 1: Normalize user_id on BOTH sides (strip + uppercase) ──────────
    events["user_id"]    = events["user_id"].astype(str).str.strip().str.upper()
    contacted["user_id"] = contacted["user_id"].astype(str).str.strip().str.upper()

    # ── FIX 2: Normalize event_type (strip whitespace + lowercase) ───────────
    #   Raw data had " add_to_cart ", "VIEW", "Add_To_Cart", "ADD_TO_CART"
    events["event_type"] = events["event_type"].astype(str).str.strip().str.lower()

    # ── FIX 3: Normalize category (strip trailing/leading whitespace) ────────
    events["category"] = events["category"].astype(str).str.strip()

    logging.info("Successfully loaded and normalized CSV files.")

    # --- CLEANING ---
    # Drop rows missing critical fields (added product_id to the list)
    events.dropna(subset=["session_id", "user_id", "timestamp", "event_type", "product_id"], inplace=True)

    # ── FIX 4: Parse timestamps with errors='coerce' so bad dates → NaT ─────
    #   Handles mixed formats like "20-04-2026 09:10" and "wrongdate"
    events["timestamp"] = pd.to_datetime(events["timestamp"], errors="coerce", dayfirst=True)
    events.dropna(subset=["timestamp"], inplace=True)

    # ── FIX 5: Drop duplicate rows (same session + user + timestamp + event) ─
    events.drop_duplicates(subset=["session_id", "user_id", "timestamp", "event_type"], inplace=True)

    # ── FIX 6: Drop rows where user_id is literally "NAN" (was missing) ─────
    events = events[events["user_id"] != "NAN"]

    # ── FIX 7: Drop rows where category is missing / "NAN" ──────────────────
    events = events[events["category"].notna() & (events["category"] != "NAN") & (events["category"] != "")]

    # Sort events by time so each session's journey is in order
    events = events.sort_values(["session_id", "timestamp"])

    # --- SESSION PROCESSING ---
    sessions = events.groupby(
        ["session_id", "user_id", "product_id", "category"]
    ).agg(
        journey=("event_type", list),
        last_action=("timestamp", "max")
    ).reset_index()

    # --- ABANDONMENT DETECTION ---
    sessions["is_abandoned"] = sessions["journey"].apply(
        lambda x: "add_to_cart" in x and "purchase" not in x
    )

    # --- ANALYTICS ---
    logging.info("Calculating Analytics...")

    total_carts    = sessions[sessions["journey"].apply(lambda x: "add_to_cart" in x)].groupby("category").size()
    abandoned_carts = sessions[sessions["is_abandoned"]].groupby("category").size()

    analytics_df = pd.DataFrame({"total": total_carts, "abandoned": abandoned_carts}).fillna(0)
    analytics_df["abandonment_rate_%"] = (analytics_df["abandoned"] / analytics_df["total"]) * 100
    analytics_df = analytics_df.sort_values(by="abandonment_rate_%", ascending=False)

    logging.info(f"\n--- Category Abandonment Rates ---\n{analytics_df}\n")

    # ── FIX 8: Export analytics to CSV (was missing before) ─────────────────
    analytics_df.to_csv("Category_Analytics.csv")
    logging.info("Category_Analytics.csv created successfully.")

    # --- FILTERING & PRIVACY ---
    # ── FIX 9: Only treat users as "contacted" when status == YES ────────────
    #   Before this fix ALL users in the file were excluded, even status=NO
    contacted["status"] = contacted["status"].astype(str).str.strip().str.upper()
    contacted_users = contacted.loc[contacted["status"] == "YES", "user_id"].tolist()

    leads = sessions[
        (sessions["is_abandoned"]) &
        (~sessions["user_id"].isin(contacted_users))
    ].copy()

    if leads.empty:
        logging.warning("No new abandoned leads found after filtering contacted users.")
    else:
        logging.info(f"{len(leads)} abandoned lead(s) found.")

    # Privacy: Mask the user ID
    leads["masked_user_id"] = leads["user_id"].astype(str).str[:3] + "***"

    # --- EXPORT & STORAGE ---
    leads[["masked_user_id", "product_id", "last_action"]].to_csv("Marketing_Leads.csv", index=False)
    logging.info("Marketing_Leads.csv created successfully.")

    logging.info("Saving leads to MySQL database...")
    for row in leads.itertuples(index=False):
        cursor.execute(
            """
            INSERT INTO abandoned_leads (session_id, masked_user_id, product_id, abandonment_time)
            VALUES (%s, %s, %s, %s)
            """,
            (row.session_id, row.masked_user_id, row.product_id, row.last_action)
        )
    conn.commit()
    logging.info("Database insertion complete.")


# ---------- 4. Verify Database ----------
def check_saved_data():
    data = pd.read_sql("SELECT * FROM abandoned_leads", conn)
    data.to_csv("Result_Table.csv", index=False)
    logging.info("Result_Table.csv exported directly from MySQL database.")


# ---------- Run ----------
if __name__ == "__main__":
    transform_and_analyze()
    check_saved_data()

    cursor.close()
    conn.close()
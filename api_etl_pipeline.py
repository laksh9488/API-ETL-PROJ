import time
import logging
import sqlite3
import requests
import pandas as pd

# 1. Logging Setup (Enna nadandhuchu nu file & terminal-la kaattum)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [API ETL] - %(message)s",
    handlers=[logging.FileHandler("api_extraction.log"), logging.StreamHandler()]
)

# Live Public REST APIs
CARTS_API = "https://dummyjson.com/carts"
USERS_API = "https://dummyjson.com/users"
DB_NAME = "api_warehouse.db"

def fetch_paginated_api(base_url, data_key, limit=15, retries=3):
    """Pagination (limit & skip) + Retry logic vachi API-la irundhu full data edukkum."""
    all_records = []
    skip = 0

    while True:
        url = f"{base_url}?limit={limit}&skip={skip}"
        success = False

        for attempt in range(1, retries + 1):
            try:
                logging.info(f"Fetching {url} (Attempt {attempt})...")
                response = requests.get(url, timeout=10)
                
                # API Rate Limit (429) vandha konjam wait panni thirumba try pannum
                if response.status_code == 429:
                    logging.warning("Rate limit hit! Waiting 3 seconds...")
                    time.sleep(3)
                    continue
                    
                response.raise_for_status()
                payload = response.json()
                success = True
                break
            except requests.exceptions.RequestException as e:
                logging.warning(f"Request failed: {e}. Retrying...")
                time.sleep(2)

        if not success:
            raise RuntimeError(f"Failed to fetch data from {url} after {retries} retries.")

        batch = payload.get(data_key, [])
        if not batch:
            break  # Ella pages-um mudinjiduchu

        all_records.extend(batch)
        skip += limit

        # Total records reach aayiducha nu check panrom
        if skip >= payload.get("total", 0):
            break

    return all_records

def run_api_etl():
    logging.info("🚀 Starting Web API Extraction & Integration Pipeline...")

    # 2. Extract: Rendu REST APIs-la irundhum paginated data edukkurom
    raw_carts = fetch_paginated_api(CARTS_API, "carts", limit=15)
    raw_users = fetch_paginated_api(USERS_API, "users", limit=50)
    logging.info(f"Extracted {len(raw_carts)} carts and {len(raw_users)} users from APIs.")

    # 3. Transform Part A: Users JSON-a clean Customer table-ah mathurom
    users_list = []
    for u in raw_users:
        users_list.append({
            "user_id": u["id"],
            "customer_name": f"{u['firstName']} {u['lastName']}",
            "email": u["email"],
            "city": u.get("address", {}).get("city", "Unknown")
        })
    users_df = pd.DataFrame(users_list)

    # 4. Transform Part B: Nested Carts & Products JSON-a Flatten panrom
    flattened_orders = []
    for cart in raw_carts:
        cart_id = cart["id"]
        user_id = cart["userId"]
        # Ovvoru cart-kullayum irukkara products list-a thani rows-ah mathurom
        for item in cart["products"]:
            flattened_orders.append({
                "cart_id": cart_id,
                "user_id": user_id,
                "product_id": item["id"],
                "product_name": item["title"],
                "unit_price": item["price"],
                "quantity": item["quantity"],
                "gross_total": round(item["total"], 2),
                "net_total": round(item["discountedTotal"], 2)
            })
    orders_df = pd.DataFrame(flattened_orders)

    # 5. Integrate: Orders API + Users API rendaiyum Join panrom
    integrated_df = orders_df.merge(users_df, on="user_id", how="left")
    integrated_df["customer_name"] = integrated_df["customer_name"].fillna("Guest User")
    integrated_df["city"] = integrated_df["city"].fillna("Unknown")

    # 6. Incremental Load: SQLite Database-la pudhu records-a mattum load panrom
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='fact_api_sales';")
    table_exists = cursor.fetchone() is not None

    if table_exists:
        existing_carts = pd.read_sql_query("SELECT DISTINCT cart_id FROM fact_api_sales", conn)["cart_id"].tolist()
        new_records = integrated_df[~integrated_df["cart_id"].isin(existing_carts)]
    else:
        new_records = integrated_df

    if len(new_records) > 0:
        new_records.to_sql("fact_api_sales", conn, if_exists="append", index=False)
        logging.info(f"✅ Incremental Load: {len(new_records)} new line-items inserted into '{DB_NAME}'.")
    else:
        logging.info("ℹ️ No new carts found. Duplicate insertion skipped.")

    # CSV reports-um save panrom
    integrated_df.to_csv("integrated_api_sales.csv", index=False)
    users_df.to_csv("api_customers.csv", index=False)
    conn.close()

    logging.info("🎉 Web API ETL Pipeline completed successfully!")

if __name__ == "__main__":
    run_api_etl()
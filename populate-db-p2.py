# populate_db.py  (updated - streaming + batched order inserts)
import psycopg2
from psycopg2 import extras
from datetime import datetime
from utils import get_db_url
import time
import sys
import csv

DATA_FILE = "data.csv"

DDL_SQL = """
DROP TABLE IF EXISTS OrderDetail CASCADE;
DROP TABLE IF EXISTS Product CASCADE;
DROP TABLE IF EXISTS ProductCategory CASCADE;
DROP TABLE IF EXISTS Customer CASCADE;
DROP TABLE IF EXISTS Country CASCADE;
DROP TABLE IF EXISTS Region CASCADE;

CREATE TABLE Region (
    RegionID   SERIAL PRIMARY KEY,
    Region     TEXT NOT NULL
);

CREATE TABLE Country (
    CountryID  SERIAL PRIMARY KEY,
    Country    TEXT NOT NULL,
    RegionID   INTEGER NOT NULL REFERENCES Region(RegionID)
);

CREATE TABLE Customer (
    CustomerID SERIAL PRIMARY KEY,
    FirstName  TEXT NOT NULL,
    LastName   TEXT NOT NULL,
    Address    TEXT NOT NULL,
    City       TEXT NOT NULL,
    CountryID  INTEGER NOT NULL REFERENCES Country(CountryID)
);

CREATE TABLE ProductCategory (
    ProductCategoryID SERIAL PRIMARY KEY,
    ProductCategory   TEXT NOT NULL,
    ProductCategoryDescription TEXT NOT NULL
);

CREATE TABLE Product (
    ProductID   SERIAL PRIMARY KEY,
    ProductName TEXT NOT NULL,
    ProductUnitPrice REAL NOT NULL,
    ProductCategoryID INTEGER NOT NULL REFERENCES ProductCategory(ProductCategoryID)
);

CREATE TABLE OrderDetail (
    OrderID        SERIAL PRIMARY KEY,
    CustomerID     INTEGER NOT NULL REFERENCES Customer(CustomerID),
    ProductID      INTEGER NOT NULL REFERENCES Product(ProductID),
    OrderDate      DATE NOT NULL,
    QuantityOrdered INTEGER NOT NULL
);
"""

# Increase CSV field size limit for very large fields
try:
    csv.field_size_limit(sys.maxsize)
except OverflowError:
    csv.field_size_limit(10**9)


def fetch_regions(path):
    region_set = set()
    with open(path, encoding="utf-8") as f:
        next(f)
        for line in f:
            columns = line.rstrip("\n").split("\t")
            if len(columns) > 4 and columns[4].strip():
                region_set.add(columns[4].strip())
    return sorted(region_set)

def fetch_countries(path):
    country_set = set()
    with open(path, encoding="utf-8") as f:
        next(f)
        for line in f:
            columns = line.rstrip("\n").split("\t")
            if len(columns) > 4:
                country = columns[3].strip()
                region = columns[4].strip()
                if country and region:
                    country_set.add((country, region))
    return sorted(country_set, key=lambda x: x[0])


def fetch_product_categories(path):
    category_set = set()
    with open(path, encoding="utf-8") as f:
        next(f)
        for line in f:
            columns = line.rstrip("\n").split("\t")
            if len(columns) > 7:
                pc_raw = columns[6] or ""
                pcd_raw = columns[7] or ""
                cat_list = [c.strip() for c in pc_raw.split(";") if c.strip()]
                desc_list = [d.strip() for d in pcd_raw.split(";")] if pcd_raw else []
                for i, cat in enumerate(cat_list):
                    desc = desc_list[i] if i < len(desc_list) else ""
                    category_set.add((cat, desc))
    return sorted(category_set, key=lambda x: x[0])


def fetch_products(path):
    pro_cat_set = set()
    with open(path, encoding="utf-8") as f:
        next(f)
        for line in f:
            column = line.rstrip("\n").split("\t")
            if len(column) > 8:
                names_raw = column[5] or ""
                cats_raw = column[6] or ""
                prices_raw = column[8] or ""
                names = [n.strip() for n in names_raw.split(";") if n.strip()]
                cats = [c.strip() for c in cats_raw.split(";")] if cats_raw else []
                prices = [p.strip() for p in prices_raw.split(";")] if prices_raw else []
                for i, n in enumerate(names):
                    if not n:
                        continue
                    cat = cats[i] if i < len(cats) else ""
                    price_raw = prices[i] if i < len(prices) else ""
                    try:
                        price = float(price_raw) if price_raw else 0.0
                    except Exception:
                        try:
                            price = float(price_raw.replace(",", "")) if price_raw else 0.0
                        except Exception:
                            price = 0.0
                    if cat:
                        pro_cat_set.add((n, cat, price))
    return sorted(pro_cat_set, key=lambda x: x[0])


def fetch_customers(path, valid_countries):
    cust_set = set()
    with open(path, encoding="utf-8") as f:
        next(f)
        for line in f:
            column = line.rstrip("\n").split("\t")
            if len(column) > 4:
                name = (column[0] or "").strip()
                address = (column[1] or "").strip()
                city = (column[2] or "").strip()
                country = (column[3] or "").strip()
                if not country or country not in valid_countries:
                    continue
                if not name:
                    continue
                name_parts = name.split()
                first = name_parts[0]
                last = " ".join(name_parts[1:]) if len(name_parts) > 1 else ""
                cust_set.add((first, last, address, city, country))
    return sorted(cust_set, key=lambda x: (x[0] + " " + x[1]))


def fetch_order_details(path):
    with open(path, encoding="utf-8") as f:
        next(f)  # skip header
        for line in f:
            column = line.rstrip("\n").split("\t")
            # be tolerant of short lines
            if len(column) < 6:
                continue
            name = " ".join(column[0].split()).strip()
            address = (column[1] or "").strip() if len(column) > 1 else ""
            city = (column[2] or "").strip() if len(column) > 2 else ""
            country = (column[3] or "").strip() if len(column) > 3 else ""
            product_names = (column[5] or "").strip() if len(column) > 5 else ""
            product_unit_price = (column[8] or "").strip() if len(column) > 8 else ""
            product_category = (column[6] or "").strip() if len(column) > 6 else ""
            quantities = (column[9] or "").strip() if len(column) > 9 else ""
            order_dates = (column[10] or "").strip() if len(column) > 10 else ""
            yield (name, address, city, country, product_names, product_unit_price, product_category, quantities, order_dates)


def main(batch_size_orders=5000):
    db_url = get_db_url()
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()

    # print("Dropping and creating tables...")
    cur.execute(DDL_SQL)
    conn.commit()


    # ---------- REGION ----------
    print("Inserting regions...")
    regions = fetch_regions(DATA_FILE)
    if regions:
        extras.execute_batch(cur, "INSERT INTO Region (Region) VALUES (%s)", [(r,) for r in regions], page_size=1000)
        conn.commit()
    cur.execute("SELECT Region, RegionID FROM Region")
    region_map = {r: rid for r, rid in cur.fetchall()}

    # ---------- COUNTRY ----------
    print("Inserting countries...")
    country_pairs = fetch_countries(DATA_FILE)
    country_rows = [(country, region_map[region]) for (country, region) in country_pairs if region in region_map]
    if country_rows:
        extras.execute_batch(cur, "INSERT INTO Country (Country, RegionID) VALUES (%s, %s)", country_rows, page_size=1000)
        conn.commit()
    cur.execute("SELECT Country, CountryID FROM Country")
    country_map = {c: cid for c, cid in cur.fetchall()}

    # ---------- PRODUCT CATEGORY ----------
    print("Inserting product categories...")
    categories = fetch_product_categories(DATA_FILE)
    if categories:
        extras.execute_batch(cur, "INSERT INTO ProductCategory (ProductCategory, ProductCategoryDescription) VALUES (%s, %s)", categories, page_size=1000)
        conn.commit()
    cur.execute("SELECT ProductCategory, ProductCategoryID FROM ProductCategory")
    cat_map = {c: cid for c, cid in cur.fetchall()}

    # ---------- PRODUCT ----------
    print("Inserting products...")
    products_raw = fetch_products(DATA_FILE)
    product_rows = [(name, price, cat_map[cat]) for (name, cat, price) in products_raw if cat in cat_map]
    if product_rows:
        extras.execute_batch(cur, "INSERT INTO Product (ProductName, ProductUnitPrice, ProductCategoryID) VALUES (%s, %s, %s)", product_rows, page_size=1000)
        conn.commit()
    cur.execute("SELECT ProductName, ProductID FROM Product")
    product_map = {n: pid for n, pid in cur.fetchall()}

    # ---------- CUSTOMER ----------
    print("Inserting customers...")
    customers_raw = fetch_customers(DATA_FILE, set(country_map.keys()))
    customer_rows = [(first, last, address, city, country_map[country]) for (first, last, address, city, country) in customers_raw]
    if customer_rows:
        extras.execute_batch(cur, "INSERT INTO Customer (FirstName, LastName, Address, City, CountryID) VALUES (%s, %s, %s, %s, %s)", customer_rows, page_size=1000)
        conn.commit()
    cur.execute("SELECT FirstName, LastName, CustomerID FROM Customer")
    cust_map = {f"{f} {l}".strip(): cid for f, l, cid in cur.fetchall()}

    # ---------- ORDERDETAIL (stream + batch insert) ----------
    print("Inserting order details (streaming + batched inserts)...")
    start_time = time.time()
    pg_cur = conn.cursor()
    insert_rows = []
    total_inserted = 0
    processed_lines = 0

    # iterate source rows
    parse_orders_iterable = fetch_order_details(DATA_FILE)
    for (name, address, city, country, pnames_raw, prices_raw, pcats_raw, qtys_raw, dates_raw) in parse_orders_iterable :
        processed_lines += 1
        # resolve customer id from cust_map by First Last
        if not name:
            continue
        name_parts = name.split()
        first = name_parts[0]
        last = " ".join(name_parts[1:]) if len(name_parts) > 1 else ""
        customer_key = f"{first} {last}".strip()
        customer_id = cust_map.get(customer_key)
        if customer_id is None:
            # fallback: try to find customer by first+last+country
            if country:
                cid = country_map.get(country)
                if cid:
                    pg_cur.execute("SELECT CustomerID FROM Customer WHERE FirstName=%s AND LastName=%s AND CountryID=%s LIMIT 1", (first, last, cid))
                    rr = pg_cur.fetchone()
                    if rr:
                        customer_id = rr[0]
            if customer_id is None:
                # if we can't resolve, skip this customer's order lines
                continue

        # prepare lists
        pnames = [p.strip() for p in (pnames_raw or "").split(";")] if pnames_raw else []
        qtys = [q.strip() for q in (qtys_raw or "").split(";")] if qtys_raw else []
        dates = [d.strip() for d in (dates_raw or "").split(";")] if dates_raw else []
        prices = [p.strip() for p in (prices_raw or "").split(";")] if prices_raw else []
        pcats = [pc.strip() for pc in (pcats_raw or "").split(";")] if pcats_raw else []

        max_len = max(len(pnames), len(qtys), len(dates), len(prices), len(pcats))
        for i in range(max_len):
            pname = pnames[i] if i < len(pnames) else ""
            if not pname:
                continue

            # quantity
            qty = 0
            if i < len(qtys):
                try:
                    qty = int(float(qtys[i]))
                except Exception:
                    try:
                        qty = int(float(qtys[i].replace(",", "")))
                    except Exception:
                        qty = 0

            # date normalization
            date_str = None
            if i < len(dates):
                d_raw = dates[i].strip()
                if len(d_raw) == 8 and d_raw.isdigit():
                    try:
                        date_str = datetime.strptime(d_raw, "%Y%m%d").date()
                    except Exception:
                        date_str = None
                else:
                    # try parse common formats, else skip storing date
                    try:
                        date_str = datetime.fromisoformat(d_raw).date()
                    except Exception:
                        try:
                            # day/month/year or etc - best-effort
                            date_str = datetime.strptime(d_raw, "%Y-%m-%d").date()
                        except Exception:
                            date_str = None

            if date_str is None:
                # if no valid date, skip this order line
                continue

            product_id = product_map.get(pname)
            if product_id is None:
                # Optionally: try to insert missing product on-the-fly using price & category (skipped here)
                continue

            insert_rows.append((customer_id, product_id, date_str, qty))

            # When batch is full, flush to DB
            if len(insert_rows) >= batch_size_orders:
                try:
                    extras.execute_values(pg_cur,
                                          "INSERT INTO OrderDetail (CustomerID, ProductID, OrderDate, QuantityOrdered) VALUES %s",
                                          insert_rows,
                                          page_size=1000)
                    conn.commit()
                    total_inserted += len(insert_rows)
                    elapsed = time.time() - start_time
                    print(f"Inserted {total_inserted:,} order rows (processed {processed_lines:,} input lines) — elapsed {elapsed:.1f}s")
                    insert_rows = []
                except Exception as e:
                    conn.rollback()
                    print("Error inserting batch of OrderDetail rows:", e)
                    # try a per-row insert fallback for the batch (skip harmful rows)
                    for r in insert_rows:
                        try:
                            pg_cur.execute("INSERT INTO OrderDetail (CustomerID, ProductID, OrderDate, QuantityOrdered) VALUES (%s, %s, %s, %s)", r)
                            conn.commit()
                            total_inserted += 1
                        except Exception as e2:
                            conn.rollback()
                            print("Skipping problematic order row due to error:", e2)
                    insert_rows = []

    # final flush
    if insert_rows:
        try:
            extras.execute_values(pg_cur,
                                  "INSERT INTO OrderDetail (CustomerID, ProductID, OrderDate, QuantityOrdered) VALUES %s",
                                  insert_rows,
                                  page_size=1000)
            conn.commit()
            total_inserted += len(insert_rows)
            elapsed = time.time() - start_time
            print(f"Inserted final {len(insert_rows):,} order rows — total {total_inserted:,} — elapsed {elapsed:.1f}s")
        except Exception as e:
            conn.rollback()
            print("Error inserting final batch:", e)

    pg_cur.close()
    cur.close()
    conn.close()
    print(f"Total orderdetail rows inserted: {total_inserted:,}")


if __name__ == "__main__":
    # you can pass smaller batch sizes for testing
    main(batch_size_orders=5000)

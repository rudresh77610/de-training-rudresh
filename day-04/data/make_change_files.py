# Makes the two change files and the stock file (fixed values, no random numbers, so every run gives the same files).
#   python3 data/make_change_files.py
# store_master_changes.csv     one baseline row for each of the 100 stores, then the planted changes
# material_master_changes.csv  one baseline row for each of the 22 items, then the planted changes
# Column "changed_at" is when the change was written down. If two changes have the same effective_from,
# the one with the later changed_at wins.

import csv
import os
from datetime import datetime

here = os.path.dirname(os.path.abspath(__file__))


# Change log: one line is added to data_change_log.txt every time this script writes its file(s).
def write_log(file_name, note):
    with open(os.path.join(here, "data_change_log.txt"), "a") as log_file:
        log_file.write(datetime.now().strftime("%Y-%m-%d %H:%M:%S") + " | " + file_name + " | " + note + "\n")

# ---- stores: 100 stores (from the sales files). country of each store
IN_STORES = list(range(1, 21)) + list(range(51, 71))
AE_STORES = list(range(21, 36)) + list(range(71, 86))
SA_STORES = list(range(36, 51)) + list(range(86, 101))
REGIONS = {"IN": ["North India", "South India", "East India", "West India"],
           "AE": ["Dubai", "Abu Dhabi", "Sharjah"],
           "SA": ["Central", "Western", "Eastern"]}
FIRST = ["Aarav", "Vivaan", "Diya", "Ishaan", "Anaya", "Kabir", "Meera", "Rohit", "Sana", "Arjun",
         "Zara", "Imran", "Farah", "Omar", "Layla", "Yusuf", "Noor", "Khalid", "Huda", "Tariq"]
LAST = ["Sharma", "Verma", "Khan", "Nair", "Iyer", "Al Farsi", "Al Mansoori", "Al Harbi", "Rao", "Gupta"]

store_rows = []
for country, numbers in [("IN", IN_STORES), ("AE", AE_STORES), ("SA", SA_STORES)]:
    for position, number in enumerate(numbers):
        store_id = "S" + str(number).zfill(3)
        manager = FIRST[number % len(FIRST)] + " " + LAST[(number * 3) % len(LAST)]
        region = REGIONS[country][position % len(REGIONS[country])]
        store_rows.append([store_id, "Store " + store_id, country, manager, region, "2026-01-01", "2026-01-01 08:00:00"])
base = {row[0]: row for row in store_rows}


def store_change(store_id, effective_from, changed_at, manager=None, region=None, name=None):
    old = base[store_id]
    store_rows.append([store_id, name or old[1], old[2], manager or old[3], region or old[4], effective_from, changed_at])


store_change("S010", "2026-11-20", "2026-11-19 18:00:00", region="West India")           # region move
store_change("S010", "2026-12-01", "2026-11-30 17:00:00", region="West India", manager="Rohan Mehta")  # then a new manager
store_change("S012", "2026-11-25", "2026-11-24 12:00:00", manager="Priya Nambiar")       # manager change
store_change("S020", "2026-11-22", "2026-11-22 09:00:00", manager="Temp Manager")        # two changes on one day:
store_change("S020", "2026-11-22", "2026-11-22 17:30:00", manager="Karan Malhotra")      # the later one wins
store_change("S065", "2026-11-15", "2026-11-14 10:00:00", region="North India")          # region move
store_change("S025", "2026-11-18", "2026-11-17 10:00:00", region="Sharjah")             # region move (UAE)
store_change("S090", "2026-11-28", "2026-11-27 10:00:00", manager="Fahad Al Otaibi")    # manager change (Saudi)
store_change("S030", "2026-11-30", "2026-11-30 09:00:00", name="Store S030 Marina")     # name only = Type 1, no new version
store_change("S040", "2026-11-12", "2026-12-06 09:00:00", manager="Nasser Al Qahtani")  # reported LATE (6 Dec) for 12 Nov

with open(os.path.join(here, "store_master_changes.csv"), "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["store_id", "store_name", "country_code", "manager", "region", "effective_from", "changed_at"])
    writer.writerows(store_rows)

# ---- items: type, category and the price used in the sales files
ITEMS = ("I001|Staple|Grocery|16.71;I002|Staple|Grocery|2.58;I003|Staple|Grocery|8.33;I004|Staple|Grocery|7.13;"
         "I005|Beverage Mix|Grocery|18.94;I006|Snack|Grocery|17.56;I007|Juice|Beverages|7.25;I008|Soft Drink|Beverages|1.61;"
         "I009|Water|Beverages|3.95;I010|Soft Drink|Beverages|1.21;I011|Accessory|Electronics|19.37;"
         "I012|Accessory|Electronics|34.28;I013|Accessory|Electronics|9.38;I014|Lighting|Electronics|18.34;"
         "I015|Cleaning|Home|27.75;I016|Textile|Home|24.07;I017|Kitchenware|Home|12.72;I018|Textile|Home|25.62;"
         "I019|Hair Care|Personal Care|16.76;I020|Body Care|Personal Care|3.11;I021|Oral Care|Personal Care|16.7;"
         "I022|Skin Care|Personal Care|14.87")
item_rows = []
for text in ITEMS.split(";"):
    item_id, item_type, category, price = text.split("|")
    item_rows.append([item_id, item_type + " " + item_id, item_type, category, price, "2026-01-01", "2026-01-01 08:00:00"])
ibase = {row[0]: row for row in item_rows}


def item_change(item_id, effective_from, changed_at, price=None, description=None):
    old = ibase[item_id]
    item_rows.append([item_id, description or old[1], old[2], old[3], price or old[4], effective_from, changed_at])


item_change("I011", "2026-11-20", "2026-11-19 09:00:00", price="21.50")                  # price change
item_change("I014", "2026-11-25", "2026-11-25 08:00:00", price="19.00")                  # two price changes on one day:
item_change("I014", "2026-11-25", "2026-11-25 16:00:00", price="20.00")                  # the later one wins
item_change("I008", "2026-12-01", "2026-11-30 09:00:00", price="1.75")                   # price change
item_change("I012", "2026-12-05", "2026-12-04 09:00:00", price="31.00")                  # price drop
item_change("I005", "2026-11-10", "2026-11-10 09:00:00", description="Beverage Mix (instant)")  # description fix = Type 1
item_rows.append(["I023", "Herbal Tea", "Beverage Mix", "Grocery", "6.50", "2026-12-01", "2026-11-30 09:00:00"])  # new product

with open(os.path.join(here, "material_master_changes.csv"), "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["item_id", "description", "item_type", "item_category", "list_price", "effective_from", "changed_at"])
    writer.writerows(item_rows)
write_log("store_master_changes.csv", "rewritten: " + str(len(store_rows)) + " rows")
write_log("material_master_changes.csv", "rewritten: " + str(len(item_rows)) + " rows")
print("store rows:", len(store_rows), "| item rows:", len(item_rows))

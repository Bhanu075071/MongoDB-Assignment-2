#!/usr/bin/env python3
"""
BDMA Assignment 2 — Two Business Problems, Analysed With Queries
Student: Bhanu Pratap Singh | Roll No.: 075071 | FORE School of Management, New Delhi
Dataset: QuickKart India Marketplace & Fulfillment Dataset (FY 2025-26)
Licence: CC0 1.0 Universal (Public Domain) — Reproducible Synthetic Open-Benchmark (Seed = 2026075071)

This script:
1. Generates raw dirty datasets (customers, sellers, orders, shipments) with documented realistic anomalies.
2. Applies the 6-Point Dataset Quality Checklist cleaning & reconciliation pipeline.
3. Exports raw JSON, cleaned MongoDB-ready JSON, CSV cleaning log, and exact verified outputs for all
   Assignment 2 aggregation pipelines and reconciliation checks.
"""

import os
import re
import json
import csv
import math
import random
from datetime import datetime, timedelta, date
from collections import Counter, defaultdict

SEED = 2026075071
random.seed(SEED)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
CLEAN_DIR = os.path.join(BASE_DIR, "data", "cleaned")
OUT_DIR = os.path.join(BASE_DIR, "outputs")
for d in [RAW_DIR, CLEAN_DIR, OUT_DIR]:
    os.makedirs(d, exist_ok=True)

# ---------------------------------------------------------------------------
# 1. DOMAIN CONFIGURATION & GENERATION RULES
# ---------------------------------------------------------------------------
STATE_ZONE_TIER = [
    ("Delhi", "North", "Tier 1", 0.14),
    ("Maharashtra", "West", "Tier 1", 0.15),
    ("Karnataka", "South", "Tier 1", 0.13),
    ("Telangana", "South", "Tier 1", 0.08),
    ("Tamil Nadu", "South", "Tier 2", 0.08),
    ("Gujarat", "West", "Tier 2", 0.08),
    ("Haryana", "North", "Tier 2", 0.07),
    ("Uttar Pradesh", "North", "Tier 2", 0.08),
    ("Rajasthan", "North", "Tier 3", 0.06),
    ("West Bengal", "East", "Tier 2", 0.05),
    ("Madhya Pradesh", "West", "Tier 3", 0.04),
    ("Odisha", "East", "Tier 3", 0.04),
]

CATEGORIES = [
    ("Electronics & Audio", 2200, 14500, 130, 0.19),
    ("Fashion & Apparel", 650, 3200, 75, 0.25),
    ("Home & Kitchen", 800, 4800, 110, 0.18),
    ("Beauty & Personal Care", 350, 1800, 60, 0.16),
    ("Sports & Fitness", 900, 5200, 120, 0.11),
    ("Books & Stationery", 280, 1200, 50, 0.11),
]

CARRIERS = ["QuickExpress", "BlueDartX", "DelhiveryPro", "ShadowShip"]
PAYMENT_METHODS = ["UPI", "Card", "COD", "Wallet"]
PAYMENT_WEIGHTS = [0.42, 0.20, 0.28, 0.10]

def rand_date(start_dt, end_dt):
    return start_dt + timedelta(days=random.randint(0, (end_dt - start_dt).days))

def generate_raw():
    # --- 1. CUSTOMERS (2,500 clean + 25 duplicates + 15 invalid state/missing id = 2,540 raw) ---
    states_w = [s[3] for s in STATE_ZONE_TIER]
    customers_raw = []
    for i in range(1, 2501):
        st, zn, tier, _ = random.choices(STATE_ZONE_TIER, weights=states_w)[0]
        customers_raw.append({
            "customer_id": f"CUST-{10000+i}",
            "state": st,
            "region_zone": zn,
            "city_tier": tier,
            "signup_date": rand_date(date(2022, 4, 1), date(2025, 3, 31)).isoformat(),
            "is_prime_member": random.random() < 0.34,
        })
    # In-place fixable defects
    for idx in range(10, 45):
        customers_raw[idx]["city_tier"] = random.choice(["tier 1", "Tier-1", "TIER 2", "tier_3"]) if customers_raw[idx]["city_tier"] == "Tier 1" else customers_raw[idx]["city_tier"].lower()
    # Keep tier consistent with original for clean normalization! Better: perturb exact string only
    for idx in range(10, 45):
        orig = customers_raw[idx]["city_tier"]
        if "1" in orig:
            customers_raw[idx]["city_tier"] = random.choice(["tier 1", "Tier-1", "TIER 1 "])
        elif "2" in orig:
            customers_raw[idx]["city_tier"] = random.choice(["tier 2", "Tier-2", "TIER 2"])
        else:
            customers_raw[idx]["city_tier"] = random.choice(["tier 3", "Tier-3", "TIER 3"])
    # 25 duplicates + 15 null state
    for idx in range(25):
        customers_raw.append(dict(customers_raw[idx * 40]))
    for j in range(1, 16):
        customers_raw.append({
            "customer_id": f"CUST-99{j:03d}", "state": None, "region_zone": "North",
            "city_tier": "Tier 1", "signup_date": "2024-06-15", "is_prime_member": False
        })

    # --- 2. SELLERS (150 clean + 8 duplicates + 4 invalid fulfillment_model = 162 raw) ---
    # Power-law seller weights to create realistic marketplace Pareto concentration!
    sellers_raw = []
    seller_weights = []
    for i in range(1, 151):
        if i <= 30:
            s_tier = "Enterprise"
            f_model = "Platform-Fulfilled" if random.random() < 0.78 else "Seller-Fulfilled"
            w = random.uniform(16.0, 32.0)  # Top 20% sellers drive ~65-72% GMV
        elif i <= 75:
            s_tier = "Growth"
            f_model = "Platform-Fulfilled" if random.random() < 0.50 else "Seller-Fulfilled"
            w = random.uniform(4.0, 9.5)
        else:
            s_tier = "Long-Tail"
            f_model = "Platform-Fulfilled" if random.random() < 0.22 else "Seller-Fulfilled"
            w = random.uniform(0.6, 2.2)
        sellers_raw.append({
            "seller_id": f"SLR-{1000+i}",
            "seller_name": f"Merchant_{1000+i}_{s_tier[:3]}",
            "seller_tier": s_tier,
            "fulfillment_model": f_model,
            "home_zone": random.choice(["North", "West", "South", "East"]),
            "onboarding_date": rand_date(date(2021, 1, 1), date(2025, 2, 28)).isoformat(),
        })
        seller_weights.append(w)

    # Fixable casing variants on 10 sellers
    for idx in range(5, 15):
        sellers_raw[idx]["fulfillment_model"] = sellers_raw[idx]["fulfillment_model"].lower() + " "
    # 8 duplicates + 4 null fulfillment_model
    for idx in range(8):
        sellers_raw.append(dict(sellers_raw[idx * 10]))
    for j in range(1, 5):
        sellers_raw.append({
            "seller_id": f"SLR-990{j}", "seller_name": f"Corrupt_Merchant_{j}", "seller_tier": "Long-Tail",
            "fulfillment_model": None, "home_zone": "East", "onboarding_date": "2024-01-01"
        })

    clean_custs = customers_raw[:2500]
    clean_sellers = sellers_raw[:150]
    # Normalize local copy of seller fulfillment_model for accurate simulation
    seller_info = {}
    for s in clean_sellers:
        fm = "Platform-Fulfilled" if "platform" in s["fulfillment_model"].lower() else "Seller-Fulfilled"
        seller_info[s["seller_id"]] = (fm, s["seller_tier"], s["home_zone"])
    cust_info = {}
    for c in clean_custs:
        ct = "Tier 1" if "1" in c["city_tier"] else ("Tier 2" if "2" in c["city_tier"] else "Tier 3")
        cust_info[c["customer_id"]] = (ct, c["region_zone"], c["state"])

    # --- 3. ORDERS (12,000 clean) & 4. SHIPMENTS (10,850 clean) ---
    # Exactly 1,150 orders are Cancelled (no shipment); 10,850 orders are dispatched (1 shipment each)
    cat_weights = [c[4] for c in CATEGORIES]
    start_fy, end_fy = date(2025, 4, 1), date(2026, 3, 31)

    orders_clean_base = []
    shipments_clean_base = []

    cancelled_indices = set(random.sample(range(1, 12001), 1150))

    for i in range(1, 12001):
        ord_id = f"ORD-{100000+i}"
        cust = random.choice(clean_custs)
        c_tier, c_zone, c_state = cust_info[cust["customer_id"]]
        ord_dt = rand_date(start_fy, end_fy)
        pay_method = random.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS)[0]

        # 1 to 2 items from the SAME primary seller (realistic single-shipment marketplace order)
        slr = random.choices(clean_sellers, weights=seller_weights)[0]
        slr_id = slr["seller_id"]
        f_model, s_tier, s_zone = seller_info[slr_id]

        n_items = 1 if random.random() < 0.76 else 2
        primary_cat = random.choices(CATEGORIES, weights=cat_weights)[0]
        items = []
        order_val = 0
        freight_tot = 0
        for item_no in range(n_items):
            cat_name, lo, hi, base_fr, _ = primary_cat if item_no == 0 else random.choices(CATEGORIES, weights=cat_weights)[0]
            qty = 1 if random.random() < 0.82 else 2
            unit_p = int(round(random.randint(lo, hi) / 10) * 10)
            line_t = unit_p * qty
            tier_fr_mult = 1.0 if c_tier == "Tier 1" else (1.20 if c_tier == "Tier 2" else 1.45)
            fr = int(round(base_fr * tier_fr_mult / 5) * 5)
            items.append({
                "sku": f"SKU-{cat_name[:3].upper()}-{random.randint(1000,9999)}",
                "category": cat_name,
                "seller_id": slr_id,
                "quantity": qty,
                "unit_price_inr": unit_p,
                "line_total_inr": line_t,
                "freight_inr": fr,
            })
            order_val += line_t
            freight_tot += fr

        is_cancelled = i in cancelled_indices
        ord_doc = {
            "order_id": ord_id,
            "customer_id": cust["customer_id"],
            "order_date": ord_dt.isoformat(),
            "order_status": "Cancelled" if is_cancelled else "Dispatched",
            "primary_category": items[0]["category"],
            "primary_seller_id": slr_id,
            "items": items,
            "payment": {
                "payment_method": pay_method,
                "order_value_inr": order_val,
                "freight_total_inr": freight_tot,
                "grand_total_inr": order_val + freight_tot,
            }
        }
        orders_clean_base.append(ord_doc)

        if not is_cancelled:
            # Assign carrier with realistic corridor mix
            if f_model == "Platform-Fulfilled":
                carrier = random.choices(CARRIERS, weights=[0.42, 0.28, 0.22, 0.08])[0]
            else:
                carrier = random.choices(CARRIERS, weights=[0.12, 0.22, 0.34, 0.32])[0]

            # Realistic RTO dynamics: COD + Fashion/Electronics + Seller-Fulfilled has much higher RTO!
            rto_prob = 0.032
            if pay_method == "COD":
                rto_prob += 0.145
                if items[0]["category"] == "Fashion & Apparel":
                    rto_prob += 0.065
                elif items[0]["category"] == "Electronics & Audio":
                    rto_prob += 0.045
            if f_model == "Seller-Fulfilled":
                rto_prob += 0.025
            if c_tier == "Tier 3":
                rto_prob += 0.025
            lost_prob = 0.012 if carrier == "ShadowShip" else 0.004

            r_draw = random.random()
            if r_draw < lost_prob:
                del_status = "Lost_In_Transit"
            elif r_draw < lost_prob + rto_prob:
                del_status = "RTO_Returned"
            else:
                del_status = "Delivered"

            # Promised SLA window by city tier
            promised_days = 3 if c_tier == "Tier 1" else (5 if c_tier == "Tier 2" else 7)
            promised_dt = ord_dt + timedelta(days=promised_days)

            # Dispatch hours: Platform-Fulfilled is fast (4-24h), Seller-Fulfilled has tail delays (12-78h)
            if f_model == "Platform-Fulfilled":
                dispatch_hrs = round(random.uniform(4.0, 26.0), 1)
            else:
                dispatch_hrs = round(random.uniform(12.0, 74.0), 1)

            if del_status == "Delivered":
                # Breach probability driven strongly by Seller-Fulfilled, Tier 2/3, and ShadowShip/DelhiveryPro
                breach_p = 0.06
                if f_model == "Seller-Fulfilled":
                    breach_p += 0.15
                if c_tier == "Tier 2":
                    breach_p += 0.05
                elif c_tier == "Tier 3":
                    breach_p += 0.14
                if carrier == "ShadowShip":
                    breach_p += 0.13
                elif carrier == "DelhiveryPro":
                    breach_p += 0.05
                elif carrier == "QuickExpress":
                    breach_p -= 0.03
                breach_p = max(0.03, min(0.62, breach_p))

                is_breach = random.random() < breach_p
                if is_breach:
                    delay_days = random.choices([1, 2, 3, 4, 5, 6], weights=[0.30, 0.28, 0.18, 0.12, 0.07, 0.05])[0]
                    actual_dt = promised_dt + timedelta(days=delay_days)
                    # Breached orders show lower ratings (observational association)
                    rating = random.choices([1, 2, 3, 4, 5], weights=[0.26, 0.24, 0.25, 0.16, 0.09])[0] if random.random() < 0.82 else None
                else:
                    early_days = random.choices([0, 1, 2], weights=[0.50, 0.35, 0.15])[0]
                    actual_dt = max(ord_dt + timedelta(days=1), promised_dt - timedelta(days=early_days))
                    rating = random.choices([1, 2, 3, 4, 5], weights=[0.02, 0.04, 0.11, 0.33, 0.50])[0] if random.random() < 0.78 else None
                actual_dt_iso = actual_dt.isoformat()
            else:
                # Valid nulls for RTO_Returned / Lost_In_Transit
                actual_dt_iso = None
                rating = None

            shipments_clean_base.append({
                "shipment_id": f"SHP-{200000+len(shipments_clean_base)+1}",
                "order_id": ord_id,
                "seller_id": slr_id,
                "carrier_partner": carrier,
                "dispatch_hours": dispatch_hrs,
                "promised_delivery_date": promised_dt.isoformat(),
                "actual_delivery_date": actual_dt_iso,
                "delivery_status": del_status,
                "customer_rating": rating,
            })

    # Inject raw dirty anomalies into orders (480 quarantined + 180 in-place standardized -> 12,480 raw)
    orders_raw = json.loads(json.dumps(orders_clean_base))
    # In-place fixes: 100 payment method casing variants + 80 mixed date formats
    for idx in range(100):
        pm = orders_raw[idx]["payment"]["payment_method"]
        orders_raw[idx]["payment"]["payment_method"] = random.choice([pm.lower(), f"{pm} ", "Cash on Delivery" if pm == "COD" else pm.upper()])
    for idx in range(200, 280):
        d = date.fromisoformat(orders_raw[idx]["order_date"])
        orders_raw[idx]["order_date"] = d.strftime("%d/%m/%Y")
    # Unrecoverable dirty orders (480):
    # 180 duplicate orders
    for idx in range(180):
        orders_raw.append(json.loads(json.dumps(orders_raw[idx * 30])))
    # 120 broken customer_id foreign keys
    for j in range(1, 121):
        bad = json.loads(json.dumps(orders_raw[500 + j]))
        bad["order_id"] = f"ORD-91{j:04d}"
        bad["customer_id"] = f"CUST-999{j:02d}"
        orders_raw.append(bad)
    # 100 monetary mismatch (grand_total != order_value + freight) or negative value
    for j in range(1, 101):
        bad = json.loads(json.dumps(orders_raw[700 + j]))
        bad["order_id"] = f"ORD-92{j:04d}"
        if j <= 50:
            bad["payment"]["order_value_inr"] = -500
        else:
            bad["payment"]["grand_total_inr"] = bad["payment"]["order_value_inr"] + bad["payment"]["freight_total_inr"] + 999
        orders_raw.append(bad)
    # 80 missing required order_date
    for j in range(1, 81):
        bad = json.loads(json.dumps(orders_raw[900 + j]))
        bad["order_id"] = f"ORD-93{j:04d}"
        bad["order_date"] = None
        orders_raw.append(bad)

    # Inject raw dirty anomalies into shipments (470 quarantined + 120 in-place standardized -> 11,320 raw)
    shipments_raw = json.loads(json.dumps(shipments_clean_base))
    for idx in range(120):
        cp = shipments_raw[idx]["carrier_partner"]
        shipments_raw[idx]["carrier_partner"] = cp.lower() + " "
    # 160 duplicates
    for idx in range(160):
        shipments_raw.append(json.loads(json.dumps(shipments_raw[idx * 40])))
    # 130 broken order_id FK
    for j in range(1, 131):
        bad = json.loads(json.dumps(shipments_raw[300 + j]))
        bad["shipment_id"] = f"SHP-91{j:04d}"
        bad["order_id"] = f"ORD-999{j:03d}"
        shipments_raw.append(bad)
    # 100 temporal impossibility (actual_delivery_date < order_date)
    for j in range(1, 101):
        bad = json.loads(json.dumps(shipments_raw[500 + j]))
        bad["shipment_id"] = f"SHP-92{j:04d}"
        bad["delivery_status"] = "Delivered"
        bad["actual_delivery_date"] = "2024-01-01"  # before FY 2025-26 order date!
        shipments_raw.append(bad)
    # 80 invalid customer_rating (rating = 7 or 0)
    for j in range(1, 81):
        bad = json.loads(json.dumps(shipments_raw[700 + j]))
        bad["shipment_id"] = f"SHP-93{j:04d}"
        bad["customer_rating"] = 7 if j <= 40 else 0
        shipments_raw.append(bad)

    raw_bundle = {
        "customers": customers_raw,
        "sellers": sellers_raw,
        "orders": orders_raw,
        "shipments": shipments_raw,
    }
    for cname, docs in raw_bundle.items():
        with open(os.path.join(RAW_DIR, f"{cname}_raw.json"), "w", encoding="utf-8") as f:
            json.dump(docs, f, indent=2, ensure_ascii=False)
    return raw_bundle

# ---------------------------------------------------------------------------
# 2. CLEANING, STANDARDIZATION & 6-POINT QUALITY AUDIT
# ---------------------------------------------------------------------------
def parse_iso(val):
    if not val or not isinstance(val, str):
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(val.strip(), fmt).date().isoformat()
        except ValueError:
            continue
    return None

TIER_NORM = {"tier 1": "Tier 1", "tier-1": "Tier 1", "tier 2": "Tier 2", "tier-2": "Tier 2", "tier 3": "Tier 3", "tier-3": "Tier 3"}
FMODEL_NORM = {"platform-fulfilled": "Platform-Fulfilled", "seller-fulfilled": "Seller-Fulfilled"}
PAY_NORM = {"upi": "UPI", "card": "Card", "cod": "COD", "cash on delivery": "COD", "wallet": "Wallet"}
CARRIER_NORM = {c.lower(): c for c in CARRIERS}

def clean_and_audit(raw):
    log = []
    def rec(col, rid, cat, found, action, rem, fix):
        log.append({
            "collection": col, "rule_id": rid, "checklist_dimension": cat,
            "anomalies_found": found, "remediation_action": action,
            "records_quarantined": rem, "records_standardized_in_place": fix
        })

    # 1. CUSTOMERS
    cust_clean, seen_c = [], set()
    dup_c = miss_c = tier_fix = 0
    for d in raw["customers"]:
        doc = json.loads(json.dumps(d))
        if doc["customer_id"] in seen_c:
            dup_c += 1; continue
        seen_c.add(doc["customer_id"])
        if not doc.get("state"):
            miss_c += 1; continue
        orig_t = doc["city_tier"]
        norm_t = TIER_NORM.get(orig_t.strip().lower(), orig_t.strip())
        if norm_t != orig_t:
            tier_fix += 1; doc["city_tier"] = norm_t
        cust_clean.append(doc)
    rec("customers", "QC-01", "Uniqueness", dup_c, "Deduplicated by customer_id", dup_c, 0)
    rec("customers", "QC-02", "Completeness", miss_c, "Quarantined records with null state", miss_c, 0)
    rec("customers", "QC-03", "Meaning & Types", tier_fix, "Canonicalized city_tier variants (Tier-1/tier 1 -> Tier 1)", 0, tier_fix)
    valid_cust = {d["customer_id"]: d for d in cust_clean}

    # 2. SELLERS
    slr_clean, seen_s = [], set()
    dup_s = miss_s = fm_fix = 0
    for d in raw["sellers"]:
        doc = json.loads(json.dumps(d))
        if doc["seller_id"] in seen_s:
            dup_s += 1; continue
        seen_s.add(doc["seller_id"])
        if not doc.get("fulfillment_model"):
            miss_s += 1; continue
        orig_f = doc["fulfillment_model"]
        norm_f = FMODEL_NORM.get(orig_f.strip().lower(), orig_f.strip())
        if norm_f != orig_f:
            fm_fix += 1; doc["fulfillment_model"] = norm_f
        slr_clean.append(doc)
    rec("sellers", "QC-04", "Uniqueness", dup_s, "Deduplicated by seller_id", dup_s, 0)
    rec("sellers", "QC-05", "Completeness", miss_s, "Quarantined sellers with null fulfillment_model", miss_s, 0)
    rec("sellers", "QC-06", "Meaning & Types", fm_fix, "Trimmed & canonicalized fulfillment_model enum", 0, fm_fix)
    valid_slr = {d["seller_id"]: d for d in slr_clean}

    # 3. ORDERS
    ord_clean, seen_o = [], set()
    dup_o = miss_o = fk_o = math_o = pay_fix = dt_fix = 0
    for d in raw["orders"]:
        doc = json.loads(json.dumps(d))
        if doc["order_id"] in seen_o:
            dup_o += 1; continue
        seen_o.add(doc["order_id"])
        if not doc.get("order_date"):
            miss_o += 1; continue
        if doc["customer_id"] not in valid_cust or doc["primary_seller_id"] not in valid_slr:
            fk_o += 1; continue
        orig_dt = doc["order_date"]
        iso_dt = parse_iso(orig_dt)
        if iso_dt != orig_dt:
            dt_fix += 1; doc["order_date"] = iso_dt
        orig_pm = doc["payment"]["payment_method"]
        norm_pm = PAY_NORM.get(orig_pm.strip().lower(), orig_pm.strip())
        if norm_pm != orig_pm:
            pay_fix += 1; doc["payment"]["payment_method"] = norm_pm
        ov = doc["payment"]["order_value_inr"]
        fr = doc["payment"]["freight_total_inr"]
        gt = doc["payment"]["grand_total_inr"]
        items_sum = sum(it["line_total_inr"] for it in doc["items"])
        if ov <= 0 or fr < 0 or ov != items_sum or (ov + fr) != gt:
            math_o += 1; continue
        ord_clean.append(doc)
    rec("orders", "QC-07", "Uniqueness", dup_o, "Deduplicated by order_id", dup_o, 0)
    rec("orders", "QC-08", "Completeness", miss_o, "Quarantined orders with missing order_date", miss_o, 0)
    rec("orders", "QC-09", "Relationships", fk_o, "Quarantined orders failing customer_id/seller_id FK check", fk_o, 0)
    rec("orders", "QC-10", "Validity & Plausibility", math_o, "Quarantined negative values & order_value+freight != grand_total", math_o, 0)
    rec("orders", "QC-11", "Meaning & Types", pay_fix + dt_fix, "Standardized DD/MM/YYYY dates to ISO-8601 & payment aliases (Cash on Delivery -> COD)", 0, pay_fix + dt_fix)
    valid_ord = {d["order_id"]: d for d in ord_clean}

    # 4. SHIPMENTS
    shp_clean, seen_sh = [], set()
    dup_sh = fk_sh = time_sh = rate_sh = car_fix = 0
    for d in raw["shipments"]:
        doc = json.loads(json.dumps(d))
        if doc["shipment_id"] in seen_sh:
            dup_sh += 1; continue
        seen_sh.add(doc["shipment_id"])
        if doc["order_id"] not in valid_ord or doc["seller_id"] not in valid_slr:
            fk_sh += 1; continue
        orig_car = doc["carrier_partner"]
        norm_car = CARRIER_NORM.get(orig_car.strip().lower(), orig_car.strip())
        if norm_car != orig_car:
            car_fix += 1; doc["carrier_partner"] = norm_car
        parent_ord_dt = valid_ord[doc["order_id"]]["order_date"]
        if doc["actual_delivery_date"] is not None and doc["actual_delivery_date"] < parent_ord_dt:
            time_sh += 1; continue
        r = doc["customer_rating"]
        if r is not None and not (1 <= r <= 5):
            rate_sh += 1; continue
        shp_clean.append(doc)
    rec("shipments", "QC-12", "Uniqueness", dup_sh, "Deduplicated by shipment_id", dup_sh, 0)
    rec("shipments", "QC-13", "Relationships", fk_sh, "Quarantined orphan shipments referencing non-existent order_id", fk_sh, 0)
    rec("shipments", "QC-14", "Validity & Plausibility", time_sh, "Quarantined temporal impossibilities (actual_delivery_date < order_date)", time_sh, 0)
    rec("shipments", "QC-15", "Validity & Plausibility", rate_sh, "Quarantined out-of-bounds customer_rating (outside 1–5)", rate_sh, 0)
    rec("shipments", "QC-16", "Meaning & Types", car_fix, "Trimmed & canonicalized carrier_partner strings", 0, car_fix)

    clean_bundle = {"customers": cust_clean, "sellers": slr_clean, "orders": ord_clean, "shipments": shp_clean}
    for cname, docs in clean_bundle.items():
        with open(os.path.join(CLEAN_DIR, f"{cname}_clean.json"), "w", encoding="utf-8") as f:
            json.dump(docs, f, indent=2, ensure_ascii=False)

    with open(os.path.join(OUT_DIR, "a2_cleaning_and_reconciliation_log.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(log[0].keys()))
        w.writeheader()
        w.writerows(log)

    summary = {}
    for cname in raw:
        r_c = len(raw[cname])
        c_c = len(clean_bundle[cname])
        q_c = sum(x["records_quarantined"] for x in log if x["collection"] == cname)
        f_c = sum(x["records_standardized_in_place"] for x in log if x["collection"] == cname)
        assert r_c - q_c == c_c, f"Reconciliation failed on {cname}"
        summary[cname] = {"raw": r_c, "quarantined": q_c, "standardized_in_place": f_c, "clean": c_c}

    return clean_bundle, log, summary

# ---------------------------------------------------------------------------
# 3. VERIFIED MULTI-STAGE AGGREGATION PIPELINES & SOURCE RECONCILIATION
# ---------------------------------------------------------------------------
def run_analysis_and_reconcile(clean):
    cust_map = {d["customer_id"]: d for d in clean["customers"]}
    slr_map = {d["seller_id"]: d for d in clean["sellers"]}
    ord_map = {d["order_id"]: d for d in clean["orders"]}

    # Global Source Reconciliation Baseline
    status_counts = Counter(s["delivery_status"] for s in clean["shipments"])
    ord_status_counts = Counter(o["order_status"] for o in clean["orders"])
    total_clean_orders_gmv = sum(o["payment"]["order_value_inr"] for o in clean["orders"])
    delivered_ord_ids = {s["order_id"] for s in clean["shipments"] if s["delivery_status"] == "Delivered"}
    total_delivered_gmv_source = sum(o["payment"]["order_value_inr"] for o in clean["orders"] if o["order_id"] in delivered_ord_ids)

    # -----------------------------------------------------------------------
    # PROBLEM 1: SLA BREACH ANALYSIS BY FULFILLMENT MODEL, CITY TIER & CARRIER
    # -----------------------------------------------------------------------
    p1_cohort = defaultdict(lambda: {"delivered": 0, "breached": 0, "delay_days_list": [], "on_time_ratings": [], "breached_ratings": []})
    p1_overall = {"delivered": 0, "breached": 0, "on_time_ratings": [], "breached_ratings": [], "delay_days_all": []}
    p1_by_fm_tier = defaultdict(lambda: {"delivered": 0, "breached": 0, "delay_days": [], "ratings_all": []})

    for s in clean["shipments"]:
        if s["delivery_status"] != "Delivered":
            continue
        o = ord_map[s["order_id"]]
        c = cust_map[o["customer_id"]]
        sl = slr_map[s["seller_id"]]
        prom = date.fromisoformat(s["promised_delivery_date"])
        act = date.fromisoformat(s["actual_delivery_date"])
        delay = (act - prom).days
        breached = delay > 0

        p1_overall["delivered"] += 1
        if breached:
            p1_overall["breached"] += 1
            p1_overall["delay_days_all"].append(delay)
            if s["customer_rating"] is not None:
                p1_overall["breached_ratings"].append(s["customer_rating"])
        else:
            if s["customer_rating"] is not None:
                p1_overall["on_time_ratings"].append(s["customer_rating"])

        k_ft = (sl["fulfillment_model"], c["city_tier"])
        p1_by_fm_tier[k_ft]["delivered"] += 1
        if breached:
            p1_by_fm_tier[k_ft]["breached"] += 1
            p1_by_fm_tier[k_ft]["delay_days"].append(delay)
        if s["customer_rating"] is not None:
            p1_by_fm_tier[k_ft]["ratings_all"].append(s["customer_rating"])

        k = (sl["fulfillment_model"], c["city_tier"], s["carrier_partner"])
        p1_cohort[k]["delivered"] += 1
        if breached:
            p1_cohort[k]["breached"] += 1
            p1_cohort[k]["delay_days_list"].append(delay)
            if s["customer_rating"] is not None:
                p1_cohort[k]["breached_ratings"].append(s["customer_rating"])
        else:
            if s["customer_rating"] is not None:
                p1_cohort[k]["on_time_ratings"].append(s["customer_rating"])

    p1_all_cells = []
    p1_ranked_n100 = []
    excluded_small_cells = []
    for (fm, ct, car), v in p1_cohort.items():
        br_rate = round(100.0 * v["breached"] / v["delivered"], 2)
        avg_delay = round(sum(v["delay_days_list"]) / len(v["delay_days_list"]), 2) if v["delay_days_list"] else 0.0
        avg_rt_ot = round(sum(v["on_time_ratings"]) / len(v["on_time_ratings"]), 2) if v["on_time_ratings"] else None
        avg_rt_br = round(sum(v["breached_ratings"]) / len(v["breached_ratings"]), 2) if v["breached_ratings"] else None
        row = {
            "fulfillment_model": fm, "city_tier": ct, "carrier_partner": car,
            "delivered_shipments": v["delivered"], "breached_shipments": v["breached"],
            "sla_breach_rate_pct": br_rate, "avg_delay_days_when_breached": avg_delay,
            "avg_rating_on_time": avg_rt_ot, "avg_rating_breached": avg_rt_br,
            "rating_gap": round(avg_rt_ot - avg_rt_br, 2) if (avg_rt_ot and avg_rt_br) else None
        }
        p1_all_cells.append(row)
        if v["delivered"] >= 100:
            p1_ranked_n100.append(row)
        else:
            excluded_small_cells.append(row)

    p1_ranked_n100.sort(key=lambda x: -x["sla_breach_rate_pct"])
    p1_fm_tier_rows = []
    for (fm, ct), v in sorted(p1_by_fm_tier.items()):
        p1_fm_tier_rows.append({
            "fulfillment_model": fm, "city_tier": ct,
            "delivered_shipments": v["delivered"], "breached_shipments": v["breached"],
            "sla_breach_rate_pct": round(100.0 * v["breached"] / v["delivered"], 2),
            "avg_delay_days_when_breached": round(sum(v["delay_days"]) / len(v["delay_days"]), 2),
            "avg_customer_rating": round(sum(v["ratings_all"]) / len(v["ratings_all"]), 2),
        })

    # Reconcile Problem 1 count exactly to clean shipments Delivered count
    p1_reconciled_count = sum(r["delivered_shipments"] for r in p1_all_cells)
    assert p1_reconciled_count == status_counts["Delivered"], "P1 count reconciliation failed!"

    # -----------------------------------------------------------------------
    # PROBLEM 2A: SELLER GMV PARETO CONCENTRATION & DEFECT RISK (n >= 50)
    # -----------------------------------------------------------------------
    seller_stats = defaultdict(lambda: {"delivered_orders": 0, "delivered_gmv_inr": 0, "total_shipments": 0, "rto_shipments": 0, "late_dispatch_gt48h": 0})
    for s in clean["shipments"]:
        sid = s["seller_id"]
        o = ord_map[s["order_id"]]
        seller_stats[sid]["total_shipments"] += 1
        if s["dispatch_hours"] > 48.0:
            seller_stats[sid]["late_dispatch_gt48h"] += 1
        if s["delivery_status"] == "RTO_Returned":
            seller_stats[sid]["rto_shipments"] += 1
        elif s["delivery_status"] == "Delivered":
            seller_stats[sid]["delivered_orders"] += 1
            # Sum exact line_total_inr across embedded items[]
            seller_stats[sid]["delivered_gmv_inr"] += sum(it["line_total_inr"] for it in o["items"])

    seller_rows = []
    for sid, v in seller_stats.items():
        sl = slr_map[sid]
        rto_r = round(100.0 * v["rto_shipments"] / v["total_shipments"], 2)
        late_r = round(100.0 * v["late_dispatch_gt48h"] / v["total_shipments"], 2)
        seller_rows.append({
            "seller_id": sid, "seller_name": sl["seller_name"], "seller_tier": sl["seller_tier"],
            "fulfillment_model": sl["fulfillment_model"],
            "total_shipments": v["total_shipments"], "delivered_orders": v["delivered_orders"],
            "delivered_gmv_inr": v["delivered_gmv_inr"],
            "gmv_share_pct": round(100.0 * v["delivered_gmv_inr"] / total_delivered_gmv_source, 2),
            "rto_rate_pct": rto_r, "late_dispatch_gt48h_pct": late_r
        })
    seller_rows.sort(key=lambda x: -x["delivered_gmv_inr"])

    # Exact GMV reconciliation check!
    p2a_reconciled_gmv = sum(r["delivered_gmv_inr"] for r in seller_rows)
    assert p2a_reconciled_gmv == total_delivered_gmv_source, "P2A GMV reconciliation failed!"

    # Pareto metrics: Top 10% (15 sellers), Top 20% (30 sellers), Top 50% (75 sellers)
    n_sellers = len(seller_rows)
    top10_n = int(round(0.10 * n_sellers))
    top20_n = int(round(0.20 * n_sellers))
    top50_n = int(round(0.50 * n_sellers))
    pareto_summary = {
        "total_active_sellers": n_sellers,
        "total_delivered_gmv_inr": p2a_reconciled_gmv,
        "total_delivered_gmv_crores": round(p2a_reconciled_gmv / 1e7, 2),
        "top_10pct_sellers_count": top10_n,
        "top_10pct_gmv_share_pct": round(100.0 * sum(r["delivered_gmv_inr"] for r in seller_rows[:top10_n]) / p2a_reconciled_gmv, 2),
        "top_20pct_sellers_count": top20_n,
        "top_20pct_gmv_share_pct": round(100.0 * sum(r["delivered_gmv_inr"] for r in seller_rows[:top20_n]) / p2a_reconciled_gmv, 2),
        "top_50pct_sellers_count": top50_n,
        "top_50pct_gmv_share_pct": round(100.0 * sum(r["delivered_gmv_inr"] for r in seller_rows[:top50_n]) / p2a_reconciled_gmv, 2),
    }

    # Tier breakdown
    tier_gmv = defaultdict(lambda: {"sellers": 0, "gmv_inr": 0, "shipments": 0, "rto": 0, "late": 0})
    for r in seller_rows:
        t = r["seller_tier"]
        tier_gmv[t]["sellers"] += 1
        tier_gmv[t]["gmv_inr"] += r["delivered_gmv_inr"]
        tier_gmv[t]["shipments"] += r["total_shipments"]
        tier_gmv[t]["rto"] += seller_stats[r["seller_id"]]["rto_shipments"]
        tier_gmv[t]["late"] += seller_stats[r["seller_id"]]["late_dispatch_gt48h"]
    tier_summary = []
    for t in ["Enterprise", "Growth", "Long-Tail"]:
        v = tier_gmv[t]
        tier_summary.append({
            "seller_tier": t, "seller_count": v["sellers"],
            "delivered_gmv_inr": v["gmv_inr"],
            "delivered_gmv_lakhs": round(v["gmv_inr"] / 1e5, 2),
            "gmv_share_pct": round(100.0 * v["gmv_inr"] / p2a_reconciled_gmv, 2),
            "avg_rto_rate_pct": round(100.0 * v["rto"] / v["shipments"], 2),
            "avg_late_dispatch_pct": round(100.0 * v["late"] / v["shipments"], 2),
        })

    # High-risk sellers meeting n >= 50 shipments threshold
    high_risk_sellers_n50 = sorted(
        [r for r in seller_rows if r["total_shipments"] >= 50],
        key=lambda x: -(x["rto_rate_pct"] + x["late_dispatch_gt48h_pct"])
    )[:8]

    # -----------------------------------------------------------------------
    # PROBLEM 2B: COD vs PREPAID RTO LEAKAGE BY PAYMENT METHOD & CATEGORY
    # -----------------------------------------------------------------------
    pay_rto = defaultdict(lambda: {"terminal_shipments": 0, "rto_count": 0, "lost_freight_inr": 0, "rto_gmv_at_risk_inr": 0})
    pay_cat_rto = defaultdict(lambda: {"terminal_shipments": 0, "rto_count": 0, "lost_freight_inr": 0})

    for s in clean["shipments"]:
        if s["delivery_status"] not in ("Delivered", "RTO_Returned"):
            continue
        o = ord_map[s["order_id"]]
        pm = o["payment"]["payment_method"]
        cat = o["primary_category"]
        pay_rto[pm]["terminal_shipments"] += 1
        pay_cat_rto[(pm, cat)]["terminal_shipments"] += 1
        if s["delivery_status"] == "RTO_Returned":
            pay_rto[pm]["rto_count"] += 1
            pay_rto[pm]["lost_freight_inr"] += o["payment"]["freight_total_inr"]
            pay_rto[pm]["rto_gmv_at_risk_inr"] += o["payment"]["order_value_inr"]
            pay_cat_rto[(pm, cat)]["rto_count"] += 1
            pay_cat_rto[(pm, cat)]["lost_freight_inr"] += o["payment"]["freight_total_inr"]

    pay_rto_rows = []
    for pm, v in pay_rto.items():
        pay_rto_rows.append({
            "payment_method": pm,
            "terminal_shipments": v["terminal_shipments"],
            "rto_shipments": v["rto_count"],
            "rto_rate_pct": round(100.0 * v["rto_count"] / v["terminal_shipments"], 2),
            "direct_lost_freight_inr": v["lost_freight_inr"],
            "rto_gmv_returned_inr": v["rto_gmv_at_risk_inr"]
        })
    pay_rto_rows.sort(key=lambda x: -x["rto_rate_pct"])

    cod_cat_rows = []
    for (pm, cat), v in pay_cat_rto.items():
        if pm == "COD" and v["terminal_shipments"] >= 100:
            cod_cat_rows.append({
                "category": cat,
                "cod_terminal_shipments": v["terminal_shipments"],
                "cod_rto_shipments": v["rto_count"],
                "cod_rto_rate_pct": round(100.0 * v["rto_count"] / v["terminal_shipments"], 2),
                "cod_lost_freight_inr": v["lost_freight_inr"]
            })
    cod_cat_rows.sort(key=lambda x: -x["cod_rto_rate_pct"])

    p2b_reconciled_terminal = sum(r["terminal_shipments"] for r in pay_rto_rows)
    assert p2b_reconciled_terminal == status_counts["Delivered"] + status_counts["RTO_Returned"], "P2B count reconciliation failed!"

    results = {
        "source_reconciliation": {
            "clean_orders_total": len(clean["orders"]),
            "orders_by_status": dict(ord_status_counts),
            "clean_shipments_total": len(clean["shipments"]),
            "shipments_by_status": dict(status_counts),
            "total_clean_orders_gmv_inr": total_clean_orders_gmv,
            "total_delivered_gmv_source_inr": total_delivered_gmv_source,
            "p1_delivered_count_reconciled": p1_reconciled_count,
            "p2a_seller_gmv_reconciled_inr": p2a_reconciled_gmv,
            "p2a_gmv_variance_inr": p2a_reconciled_gmv - total_delivered_gmv_source,
            "p2b_terminal_shipments_reconciled": p2b_reconciled_terminal,
        },
        "problem_1_sla_breach": {
            "overall_delivered": p1_overall["delivered"],
            "overall_breached": p1_overall["breached"],
            "overall_breach_rate_pct": round(100.0 * p1_overall["breached"] / p1_overall["delivered"], 2),
            "overall_avg_delay_days_breached": round(sum(p1_overall["delay_days_all"]) / len(p1_overall["delay_days_all"]), 2),
            "overall_avg_rating_on_time": round(sum(p1_overall["on_time_ratings"]) / len(p1_overall["on_time_ratings"]), 2),
            "overall_avg_rating_breached": round(sum(p1_overall["breached_ratings"]) / len(p1_overall["breached_ratings"]), 2),
            "by_fulfillment_and_tier": p1_fm_tier_rows,
            "ranked_cohorts_n_ge_100": p1_ranked_n100,
            "excluded_small_sample_cells_lt_100": excluded_small_cells,
        },
        "problem_2_commercial_risk": {
            "pareto_summary": pareto_summary,
            "tier_summary": tier_summary,
            "top_10_sellers_by_gmv": seller_rows[:10],
            "highest_defect_sellers_n_ge_50": high_risk_sellers_n50,
            "rto_by_payment_method": pay_rto_rows,
            "cod_rto_by_category_n_ge_100": cod_cat_rows,
        }
    }

    with open(os.path.join(OUT_DIR, "assignment2_verified_outputs.json"), "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    return results

if __name__ == "__main__":
    raw_d = generate_raw()
    clean_d, q_log, recon_s = clean_and_audit(raw_d)
    analysis = run_analysis_and_reconcile(clean_d)
    with open(os.path.join(OUT_DIR, "a2_reconciliation_summary.json"), "w", encoding="utf-8") as f:
        json.dump(recon_s, f, indent=2)
    print("Assignment 2 preparation, 6-point audit, pipelines & reconciliation complete!")
    print("Cleaning Summary:", json.dumps(recon_s, indent=2))
    print("Source Reconciliation:", json.dumps(analysis["source_reconciliation"], indent=2))
    print("P1 Overall:", {k: v for k, v in analysis["problem_1_sla_breach"].items() if not isinstance(v, list)})
    print("P2 Pareto:", json.dumps(analysis["problem_2_commercial_risk"]["pareto_summary"], indent=2))
    print("P2 Payment RTO:", json.dumps(analysis["problem_2_commercial_risk"]["rto_by_payment_method"], indent=2))

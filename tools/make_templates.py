#!/usr/bin/env python3
"""Generates the built-in industry templates (backend/templates/*.json).

Run:  python3 tools/make_templates.py
Each template is an ordinary project, so anything here can also be built by
hand in the editor. Positions are laid out automatically (left → right by
dependency depth).
"""
import json
import os
from collections import defaultdict

OUT = os.path.join(os.path.dirname(__file__), "..", "backend", "templates")

# Core tables of each template that are also loaded into PostgreSQL and DuckDB
# (one table per Kafka topic of the same name). File outputs are always mirrored.
DB_TABLES = {
    "01-ecommerce": {"customers", "products", "orders", "payments", "shipments"},
    "02-banking": {"bank_customers", "accounts", "transactions"},
    "03-healthcare": {"patients", "appointments", "encounters"},
    "04-logistics": {"shipments", "tracking_events"},
    "05-saas": {"accounts", "users", "invoices"},
    "06-insurance": {"policyholders", "policies", "claims"},
    "07-telecom": {"subscribers", "cdr"},
    "08-manufacturing": {"sensor_readings", "maintenance_alerts"},
    "09-social-media": {"users", "posts"},
}


class T:
    def __init__(self, tid, name, domain, description, **settings):
        self.tid, self.name, self.domain, self.description = tid, name, domain, description
        self.nodes, self.edges, self.settings = [], [], settings

    def node(self, nid, kind, label, **config):
        self.nodes.append({"id": nid, "type": "sim", "position": {"x": 0, "y": 0},
                           "data": {"kind": kind, "label": label, "config": config}})
        return nid

    def edge(self, src, dst, handle="out"):
        if any(e["source"] == src and e["target"] == dst and e["sourceHandle"] == handle for e in self.edges):
            return   # already connected (e.g. a table fed by both a Kafka and a file output helper)
        self.edges.append({"id": f"e-{src}-{handle}-{dst}", "source": src, "target": dst,
                           "sourceHandle": handle, "targetHandle": "in"})

    def kafka(self, src, topic, handle="out", key=None, label=None, fmt="json"):
        nid = f"k_{topic}"
        if not any(n["id"] == nid for n in self.nodes):
            self.node(nid, "kafka_sink", label or f"Kafka · {topic}" + (" (Avro)" if fmt == "avro" else ""),
                      topic=topic, key_field=key or "", format=fmt)
        self.edge(src, nid, handle)
        if topic in DB_TABLES.get(self.tid, ()):
            self.db(src, topic, handle)
        return nid

    def db(self, src, table, handle="out"):
        """PostgreSQL table + DuckDB table fed from the same stream."""
        for kind, prefix, title in (("postgres_sink", "pg", "PostgreSQL"), ("duckdb_sink", "dk", "DuckDB")):
            nid = f"{prefix}_{table}"
            if not any(n["id"] == nid for n in self.nodes):
                self.node(nid, kind, f"{title} · {table}", table=table)
            self.edge(src, nid, handle)

    def file(self, src, name, fmt="json", handle="out"):
        nid = f"f_{name}"
        if not any(n["id"] == nid for n in self.nodes):
            self.node(nid, "file_sink", f"File · {name}", name=name, format=fmt)
        self.edge(src, nid, handle)
        self.db(src, name, handle)
        return nid

    def layout(self):
        incoming = defaultdict(list)
        for e in self.edges:
            incoming[e["target"]].append(e["source"])
        depth = {}

        def d(n, seen=()):
            if n in depth:
                return depth[n]
            if n in seen:
                return 0
            depth[n] = 0 if not incoming[n] else 1 + max(d(s, seen + (n,)) for s in incoming[n])
            return depth[n]

        for n in self.nodes:
            d(n["id"])
        # sinks go one column after their deepest source
        cols = defaultdict(list)
        for n in self.nodes:
            cols[depth[n["id"]]].append(n)
        for c, ns in cols.items():
            for i, n in enumerate(ns):
                n["position"] = {"x": 60 + c * 300, "y": 40 + i * 150}

    def save(self):
        self.layout()
        settings = {"users": 2000, "seed": 42, "start_time": "2026-06-01T00:00:00Z", "end_time": "2026-12-01T00:00:00Z",
                    "postgres": {"enabled": True, "schema": "public"},
                    "duckdb": {"enabled": True, "file": "simulator.duckdb"}}
        settings.update(self.settings)
        p = {"id": self.tid, "name": self.name, "domain": self.domain, "description": self.description,
             "version": 0, "settings": settings, "workflow": {"nodes": self.nodes, "edges": self.edges}}
        with open(os.path.join(OUT, f"{self.tid}.json"), "w") as f:
            json.dump(p, f, indent=1)
        print(f"{self.tid}: {len(self.nodes)} nodes, {len(self.edges)} edges")


def F(name, kind, **kw):
    return {"name": name, "kind": kind, **kw}


def choice(name, values, weights=None):
    d = {"name": name, "kind": "choice", "values": values}
    if weights:
        d["weights"] = weights
    return d


# ---------------------------------------------------------------------------
# E-commerce
# ---------------------------------------------------------------------------
def ecommerce():
    t = T("01-ecommerce", "E-commerce store", "ecommerce",
          "Customers browse a web/app store: sessions → page views → product views → cart / wishlist / buy now → "
          "checkout → inventory check → payment → shipment. Every page visit lands in page_views, every funnel "
          "checkpoint in the funnel stream, and revenue is aggregated hourly.",
          realism={"daily_profile": "consumer", "weekend_factor": 1.3, "monthly_factors": {"11": 1.6, "12": 1.9}})
    t.node("customers", "entity", "Customers", entity="customer", fields=[
        F("first_name", "first_name"), F("last_name", "last_name"), F("email", "email"), F("phone", "phone"),
        F("city", "city"), F("country", "country"), F("country_code", "country_code"), F("age", "age"),
        F("gender", "gender"), choice("segment", ["new", "regular", "loyal", "vip"], [40, 35, 20, 5]),
        choice("signup_channel", ["web", "android_app", "ios_app", "marketplace"], [45, 30, 20, 5]),
        F("marketing_opt_in", "bool", p=0.62)])
    t.node("products", "entity", "Product catalogue", entity="product", count=800, id_format="sequence", id_prefix="SKU-", fields=[
        F("product_name", "product_name"),
        choice("category", ["Electronics", "Fashion", "Home & Kitchen", "Beauty", "Sports", "Books", "Grocery", "Toys"], [18, 24, 15, 10, 9, 8, 11, 5]),
        choice("brand", ["Nimbus", "Acme", "Orbit", "Lumen", "Kestrel", "Vanta", "Pebble", "Atlas"]),
        F("price", "float", min=1.5, max=2500, dist="lognormal", median=32, sigma=1.0),
        F("rating", "float", min=1, max=5, dist="normal", mean=4.1, std=0.5, decimals=1),
        F("is_active", "bool", p=0.97)])
    t.node("sessions", "event", "Web/App sessions", event_type="session_started", id_field="session_id",
           count={"kind": "poisson", "mean": 4}, delay={"kind": "exponential", "mean_secs": 864000}, fields=[
               F("device_type", "device_type"), F("os", "os"), F("os_version", "os_version"), F("browser", "browser"),
               F("screen_resolution", "screen_resolution"), F("app_version", "app_version"), F("ip_address", "ip"),
               F("user_agent", "user_agent"), F("city", "city"), F("country_code", "country_code"),
               choice("traffic_source", ["organic", "paid_search", "social", "email", "direct", "referral", "push"], [30, 20, 15, 10, 15, 5, 5]),
               choice("landing_page", ["home", "category", "product", "search", "deal"], [45, 20, 20, 10, 5]),
               choice("language", ["en", "hi", "es", "pt", "de", "fr", "ja"], [50, 10, 12, 8, 7, 7, 6])])
    t.node("page_views", "event", "Page views (visits)", event_type="page_viewed", id_field="page_view_id",
           count={"kind": "poisson", "mean": 7}, delay={"kind": "exponential", "mean_secs": 35}, fields=[
               choice("page_type", ["home", "category", "search", "product", "cart", "account", "deals"], [25, 20, 12, 28, 7, 4, 4]),
               F("page_id", "pattern", pattern="PG-####"), F("referrer_page", "pattern", pattern="PG-####"),
               F("time_on_page_secs", "int", min=1, max=900, dist="lognormal", median=28),
               F("scroll_depth_pct", "int", min=0, max=100), F("load_time_ms", "int", min=80, max=6000, dist="lognormal", median=650)])
    t.node("product_views", "event", "Product clicks", event_type="product_viewed",
           count={"kind": "poisson", "mean": 4}, delay={"kind": "exponential", "mean_secs": 50}, fields=[
               F("product_id", "ref", node="products", fields=["category", "brand", "price"]),
               choice("click_source", ["home_feed", "category_grid", "search_results", "recommendation", "deal_banner"], [25, 30, 25, 15, 5]),
               F("list_position", "int", min=1, max=48, dist="exponential", mean=6),
               F("images_viewed", "int", min=0, max=8)])
    t.node("action", "router", "Product action", mode="probability", routes=[
        {"name": "add_to_cart", "weight": 14}, {"name": "wishlist", "weight": 6}, {"name": "buy_now", "weight": 3},
        {"name": "no_action", "weight": 77}])
    t.edge("customers", "sessions", "active")
    t.edge("sessions", "page_views")
    t.edge("sessions", "product_views")
    t.edge("product_views", "action")
    t.node("cart", "event", "Add to cart", event_type="cart_item_added", id_field="cart_item_id", inherit="all",
           count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 25},
           fields=[F("quantity", "int", min=1, max=4, dist="exponential", mean=1.4)])
    t.node("wishlist", "event", "Wishlist", event_type="wishlist_added", count={"kind": "fixed", "value": 1},
           delay={"kind": "exponential", "mean_secs": 20}, inherit=["customer_id", "session_id", "product_id"])
    t.node("buy_now", "event", "Buy now", event_type="buy_now_clicked", inherit="all", count={"kind": "fixed", "value": 1},
           delay={"kind": "exponential", "mean_secs": 10}, fields=[F("quantity", "const", value=1)])
    t.edge("action", "cart", "add_to_cart")
    t.edge("action", "wishlist", "wishlist")
    t.edge("action", "buy_now", "buy_now")
    t.node("checkout", "event", "Checkout / order", event_type="order_placed", id_field="order_id", id_format="short", id_prefix="ORD-",
           inherit="all", count={"kind": "bernoulli", "p": 0.42}, delay={"kind": "exponential", "mean_secs": 240}, fields=[
               choice("payment_method", ["card", "upi", "wallet", "netbanking", "cod", "bnpl"], [38, 25, 12, 8, 12, 5]),
               choice("shipping_method", ["standard", "express", "same_day", "pickup"], [60, 25, 8, 7]),
               choice("discount_pct", [0, 0, 0, 5, 10, 15, 20]),
               F("amount", "expr", expr="round(price * quantity * (100 - discount_pct)) / 100"),
               F("currency", "const", value="USD")])
    # buy-now skips the cart: every buy_now becomes an order attempt
    t.edge("cart", "checkout")
    t.edge("buy_now", "checkout")
    t.node("inventory", "counter", "Inventory check", key_field="product_id", initial=40, initial_max=400,
           delta="-quantity", reject_when="state < 0", state_field="stock_after_order", refill_to=300)
    t.edge("checkout", "inventory")
    t.node("payments", "event", "Payment attempts", event_type="payment_attempted", id_field="payment_id",
           inherit=["order_id", "customer_id", "session_id", "amount", "currency", "payment_method"],
           count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 20}, fields=[
               choice("payment_status", ["success", "failed", "pending"], [92, 6, 2]),
               choice("gateway", ["stripe", "razorpay", "adyen", "paypal"], [35, 30, 20, 15]),
               F("card_brand", "card_brand"), F("risk_score", "float", min=0, max=1, dist="exponential", mean=0.12, decimals=3),
               F("latency_ms", "int", min=40, max=4000, dist="lognormal", median=380)])
    t.edge("inventory", "payments", "out")
    t.node("paid", "filter", "Payment succeeded?", condition='payment_status == "success"')
    t.edge("payments", "paid")
    t.node("shipments", "event", "Shipments", event_type="order_shipped", id_field="shipment_id",
           inherit=["order_id", "customer_id"], count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 129600},
           fields=[choice("carrier", ["DHL", "FedEx", "UPS", "BlueDart", "Delhivery", "Local courier"]),
                   F("tracking_number", "pattern", pattern="??##########"),
                   F("promised_days", "int", min=1, max=7)])
    t.edge("paid", "shipments")
    t.node("funnel", "sql", "Funnel checkpoints",
           query="SELECT event_id, correlation_id, customer_id, session_id, event_type AS funnel_stage, event_time FROM input")
    for s in ["sessions", "product_views", "cart", "checkout", "paid"]:
        t.edge(s, "funnel")
    t.node("revenue", "aggregate", "Hourly revenue", group_by=["payment_method"], window_secs=3600,
           aggregations=[{"op": "count", "as": "orders"}, {"op": "sum", "field": "amount", "as": "revenue"},
                         {"op": "avg", "field": "amount", "as": "avg_order_value"}], event_type="revenue_hourly")
    t.edge("paid", "revenue")
    # the customers table as a source database sees it: profile changes and account deletions over time
    t.node("customer_changes", "changes", "Customer profile changes (CDC)", entity="customer", key_field="customer_id",
           count={"kind": "poisson", "mean": 1.5}, delay={"kind": "exponential", "mean_secs": 1728000},
           delete_probability=0.03, fields_per_update=1,
           fields=[F("email", "email"), F("phone", "phone"), F("city", "city"),
                   choice("segment", ["new", "regular", "loyal", "vip"], [10, 45, 35, 10]),
                   F("marketing_opt_in", "bool", p=0.5)])
    t.edge("customers", "customer_changes")
    t.node("pg_customers_current", "postgres_sink", "PostgreSQL · customers_current (upsert)", table="customers_current",
           write_mode="upsert", key_field="customer_id")
    t.edge("customer_changes", "pg_customers_current")
    t.node("k_customers_cdc", "kafka_sink", "Kafka · customers_cdc (Debezium)", topic="customers_cdc", key_field="customer_id", format="debezium")
    t.edge("customer_changes", "k_customers_cdc")
    # destinations
    t.kafka("customers", "customers", key="customer_id")
    t.kafka("products", "products", key="product_id")
    t.kafka("sessions", "sessions", key="customer_id")
    t.kafka("page_views", "page_views", key="session_id")
    t.kafka("product_views", "product_clicks", key="session_id")
    t.kafka("cart", "cart_events", key="customer_id")
    t.kafka("wishlist", "cart_events", key="customer_id")
    t.kafka("buy_now", "cart_events", key="customer_id")
    t.kafka("checkout", "orders", key="order_id")
    t.kafka("payments", "payments", key="order_id", fmt="avro")   # registered in the schema registry
    t.kafka("shipments", "shipments", key="order_id")
    t.kafka("funnel", "funnel", key="customer_id")
    t.file("inventory", "out_of_stock_orders", "json", handle="rejected")
    t.file("revenue", "revenue_hourly", "parquet")
    t.file("customers", "customers", "parquet")
    t.save()


# ---------------------------------------------------------------------------
# Banking
# ---------------------------------------------------------------------------
def banking():
    t = T("02-banking", "Retail banking", "banking",
          "Customers open accounts and transact across channels. Balances are tracked per account (declined when "
          "overdrawn), merchant transactions reference a merchant directory, and a share of transactions is "
          "flagged by a fraud rule. Daily volumes are aggregated per channel.",
          realism={"daily_profile": "business", "weekend_factor": 0.6, "monthly_factors": {"12": 1.3}})
    t.node("customers", "entity", "Bank customers", entity="customer", id_format="short", id_prefix="CUS-", fields=[
        F("full_name", "full_name"), F("email", "email"), F("phone", "phone"), F("city", "city"),
        F("country_code", "country_code"), F("age", "age"), F("occupation", "job_title"),
        F("annual_income", "float", min=8000, max=900000, dist="lognormal", median=52000, decimals=0),
        choice("kyc_status", ["verified", "pending", "rejected"], [93, 6, 1]),
        choice("risk_band", ["low", "medium", "high"], [75, 20, 5])])
    t.node("merchants", "entity", "Merchants", entity="merchant", count=600, id_format="sequence", id_prefix="M-", fields=[
        F("merchant_name", "company"),
        choice("mcc", ["5411 grocery", "5812 restaurants", "5541 fuel", "4111 transit", "5999 retail", "4900 utilities", "7011 hotels", "5732 electronics"], [22, 18, 12, 10, 18, 8, 4, 8]),
        F("merchant_city", "city")])
    t.node("accounts", "event", "Accounts opened", event_type="account_opened", id_field="account_id", id_format="short", id_prefix="AC-",
           count={"kind": "uniform", "min": 1, "max": 3}, delay={"kind": "exponential", "mean_secs": 604800}, fields=[
               choice("account_type", ["savings", "checking", "credit_card", "loan"], [45, 35, 15, 5]),
               F("iban", "iban"), F("opening_balance", "float", min=0, max=50000, dist="lognormal", median=1800),
               F("currency", "currency"), choice("branch", ["BR-001", "BR-002", "BR-003", "BR-004", "online"], [15, 15, 10, 10, 50])])
    t.edge("customers", "accounts", "active")
    t.node("txns", "event", "Transactions", event_type="transaction", id_field="transaction_id",
           inherit=["customer_id", "account_id", "currency"], count={"kind": "poisson", "mean": 45},
           delay={"kind": "exponential", "mean_secs": 259200}, fields=[
               choice("txn_type", ["debit", "credit"], [78, 22]),
               choice("channel", ["card_pos", "card_online", "upi", "atm", "transfer", "direct_debit"], [30, 22, 20, 8, 12, 8]),
               F("amount", "float", min=0.5, max=25000, dist="lognormal", median=42),
               F("merchant_id", "ref", node="merchants", fields=["merchant_name", "mcc"]),
               F("device_id", "pattern", pattern="DEV-******"), F("ip_address", "ip")])
    t.edge("accounts", "txns")
    t.node("balance", "counter", "Running balance", key_field="account_id", initial=500, initial_max=20000,
           delta='if(txn_type == "credit", amount, -amount)', reject_when="state < -500", state_field="balance_after")
    t.edge("txns", "balance")
    t.node("fraud", "filter", "Fraud rule", condition='amount > 3000 && channel == "card_online"', probability=0.6)
    t.edge("balance", "fraud", "out")
    t.node("alerts", "event", "Fraud alerts", event_type="fraud_alert", id_field="alert_id",
           inherit=["customer_id", "account_id", "transaction_id"], count={"kind": "fixed", "value": 1},
           delay={"kind": "exponential", "mean_secs": 5}, fields=[
               F("score", "float", min=0.6, max=1, decimals=3), choice("rule", ["velocity", "geo_mismatch", "amount_spike", "new_device"]),
               choice("action", ["block", "step_up_auth", "review"], [30, 50, 20])])
    t.edge("fraud", "alerts")
    t.node("daily", "aggregate", "Daily volume by channel", group_by=["channel"], window_secs=86400,
           aggregations=[{"op": "count", "as": "txn_count"}, {"op": "sum", "field": "amount", "as": "total_amount"},
                         {"op": "count_distinct", "field": "account_id", "as": "active_accounts"}])
    t.edge("balance", "daily", "out")
    t.kafka("customers", "bank_customers", key="customer_id")
    t.kafka("accounts", "accounts", key="customer_id")
    t.kafka("balance", "transactions", key="account_id")
    t.kafka("alerts", "fraud_alerts", key="account_id")
    t.file("balance", "declined_transactions", "json", handle="rejected")
    t.file("daily", "daily_channel_volume", "parquet")
    t.file("merchants", "merchants", "csv")
    t.save()


# ---------------------------------------------------------------------------
# Healthcare
# ---------------------------------------------------------------------------
def healthcare():
    t = T("03-healthcare", "Hospital & clinics", "healthcare",
          "Patients book appointments with doctors; visits complete, get cancelled or are no-shows. Completed visits "
          "produce diagnoses, prescriptions, lab orders and insurance claims; claims are adjudicated.",
          realism={"daily_profile": "business", "weekend_factor": 0.3, "monthly_factors": {"1": 1.3, "2": 1.2}})
    t.node("patients", "entity", "Patients", entity="patient", id_format="short", id_prefix="PT-", fields=[
        F("first_name", "first_name"), F("last_name", "last_name"), F("gender", "gender"), F("age", "age"),
        F("phone", "phone"), F("city", "city"), choice("blood_group", ["O+", "A+", "B+", "AB+", "O-", "A-", "B-", "AB-"], [37, 30, 9, 4, 7, 6, 2, 1]),
        choice("insurance_plan", ["basic", "standard", "premium", "uninsured"], [30, 40, 20, 10])])
    t.node("doctors", "entity", "Doctors", entity="doctor", count=120, id_format="sequence", id_prefix="DR-", fields=[
        F("doctor_name", "full_name"),
        choice("department", ["General Medicine", "Cardiology", "Orthopedics", "Pediatrics", "Dermatology", "Neurology", "Oncology", "ENT"], [30, 12, 12, 14, 10, 8, 6, 8]),
        F("years_experience", "int", min=1, max=40)])
    t.node("appts", "event", "Appointments", event_type="appointment_booked", id_field="appointment_id",
           count={"kind": "poisson", "mean": 3}, delay={"kind": "exponential", "mean_secs": 2592000}, fields=[
               F("doctor_id", "ref", node="doctors", fields=["department"]),
               choice("visit_type", ["in_person", "telehealth", "follow_up", "emergency"], [55, 20, 20, 5]),
               F("lead_time_days", "int", min=0, max=45, dist="exponential", mean=6)])
    t.edge("patients", "appts", "active")
    t.node("outcome", "router", "Visit outcome", mode="probability", routes=[
        {"name": "completed", "weight": 82}, {"name": "no_show", "weight": 10}, {"name": "cancelled", "weight": 8}])
    t.edge("appts", "outcome")
    t.node("encounters", "event", "Encounters", event_type="encounter_completed", id_field="encounter_id", inherit="all",
           count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 1800}, fields=[
               F("systolic_bp", "int", min=85, max=200, dist="normal", mean=122, std=15),
               F("diastolic_bp", "int", min=50, max=120, dist="normal", mean=79, std=10),
               F("heart_rate", "int", min=40, max=160, dist="normal", mean=76, std=12),
               F("temperature_c", "float", min=35, max=41, dist="normal", mean=36.9, std=0.5, decimals=1),
               F("duration_minutes", "int", min=5, max=120, dist="lognormal", median=18)])
    t.edge("outcome", "encounters", "completed")
    t.node("dx", "event", "Diagnoses", event_type="diagnosis_recorded", id_field="diagnosis_id",
           inherit=["patient_id", "encounter_id", "doctor_id"], count={"kind": "uniform", "min": 1, "max": 3},
           delay={"kind": "fixed", "mean_secs": 0}, fields=[
               choice("icd10_code", ["J06.9", "I10", "E11.9", "M54.5", "K21.9", "F41.1", "J45.909", "R51", "L20.9", "N39.0"]),
               choice("severity", ["mild", "moderate", "severe"], [60, 32, 8])])
    t.node("rx", "event", "Prescriptions", event_type="prescription_issued", id_field="prescription_id",
           inherit=["patient_id", "encounter_id", "doctor_id"], count={"kind": "poisson", "mean": 1.3},
           delay={"kind": "exponential", "mean_secs": 300}, fields=[
               choice("drug", ["amoxicillin", "metformin", "lisinopril", "atorvastatin", "omeprazole", "ibuprofen", "salbutamol", "sertraline"]),
               choice("dosage", ["250mg", "500mg", "10mg", "20mg", "40mg"]), F("days_supply", "int", min=3, max=90)])
    t.node("labs", "event", "Lab orders", event_type="lab_ordered", id_field="lab_order_id",
           inherit=["patient_id", "encounter_id"], count={"kind": "bernoulli", "p": 0.35}, delay={"kind": "exponential", "mean_secs": 3600},
           fields=[choice("test", ["CBC", "HbA1c", "Lipid panel", "TSH", "Urinalysis", "CMP"]),
                   F("result_value", "float", min=0, max=300, dist="lognormal", median=60), F("abnormal", "bool", p=0.18)])
    t.node("claims", "event", "Insurance claims", event_type="claim_submitted", id_field="claim_id",
           inherit=["patient_id", "encounter_id"], count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 172800},
           fields=[F("billed_amount", "float", min=20, max=20000, dist="lognormal", median=240),
                   choice("payer", ["Aetna", "Cigna", "UnitedHealth", "Medicare", "Self-pay"], [20, 18, 25, 27, 10])])
    t.node("adjudication", "router", "Claim adjudication", mode="probability", routes=[
        {"name": "approved", "weight": 78}, {"name": "denied", "weight": 12}, {"name": "pended", "weight": 10}])
    for n in ["dx", "rx", "labs", "claims"]:
        t.edge("encounters", n)
    t.edge("claims", "adjudication")
    t.kafka("patients", "patients", key="patient_id")
    t.kafka("appts", "appointments", key="patient_id")
    t.kafka("encounters", "encounters", key="patient_id")
    t.kafka("dx", "diagnoses", key="patient_id")
    t.kafka("rx", "prescriptions", key="patient_id")
    t.kafka("labs", "lab_results", key="patient_id")
    t.kafka("adjudication", "claims_approved", handle="approved", key="claim_id")
    t.file("adjudication", "claims_denied", "json", handle="denied")
    t.file("outcome", "no_shows", "csv", handle="no_show")
    t.file("doctors", "doctors", "csv")
    t.save()


# ---------------------------------------------------------------------------
# Logistics
# ---------------------------------------------------------------------------
def logistics():
    t = T("04-logistics", "Parcel logistics", "logistics",
          "Shipments are created at warehouses, picked up, tracked by GPS pings from vehicles, and delivered "
          "after one or more attempts (some fail or are returned). Hourly scan volumes are aggregated per hub.",
          users=3000, realism={"daily_profile": "business", "weekend_factor": 0.7, "monthly_factors": {"11": 1.5, "12": 1.8}})
    t.node("warehouses", "entity", "Hubs & warehouses", entity="hub", count=25, id_format="sequence", id_prefix="HUB-",
           fields=[F("hub_city", "city"), F("hub_country", "country_code"), F("latitude", "latitude"), F("longitude", "longitude"),
                   F("capacity_parcels", "int", min=2000, max=80000)])
    t.node("vehicles", "entity", "Vehicles", entity="vehicle", count=300, id_format="sequence", id_prefix="VH-",
           fields=[choice("vehicle_type", ["bike", "van", "truck", "ev_van"], [25, 45, 15, 15]), F("plate", "pattern", pattern="??-##-????")])
    t.node("shipments", "entity", "Shipments created", entity="shipment", id_format="short", id_prefix="SHP-", users_multiplier=1,
           fields=[F("origin_hub", "ref", node="warehouses", fields=["hub_city"]), F("destination_city", "city"),
                   F("weight_kg", "float", min=0.1, max=60, dist="lognormal", median=1.8),
                   choice("service_level", ["economy", "standard", "express"], [30, 55, 15]),
                   F("declared_value", "float", min=5, max=5000, dist="lognormal", median=60), F("cod", "bool", p=0.18)])
    t.node("pickup", "event", "Picked up", event_type="shipment_picked_up", count={"kind": "fixed", "value": 1},
           delay={"kind": "exponential", "mean_secs": 14400}, fields=[F("vehicle_id", "ref", node="vehicles", fields=["vehicle_type"])])
    t.edge("shipments", "pickup", "active")
    t.node("gps", "event", "GPS pings", event_type="gps_ping", inherit=["shipment_id", "vehicle_id"],
           count={"kind": "poisson", "mean": 18}, delay={"kind": "fixed", "mean_secs": 600}, fields=[
               F("latitude", "latitude"), F("longitude", "longitude"), F("speed_kmh", "float", min=0, max=110, dist="normal", mean=38, std=18, decimals=1),
               F("battery_pct", "int", min=5, max=100)])
    t.edge("pickup", "gps")
    t.node("attempts", "event", "Delivery attempts", event_type="delivery_attempted", id_field="attempt_id", inherit="all",
           count={"kind": "geometric", "p": 0.2}, delay={"kind": "exponential", "mean_secs": 86400}, fields=[
               choice("result", ["delivered", "customer_absent", "address_issue", "refused"], [86, 8, 4, 2])])
    t.node("first_attempt", "event", "First attempt", event_type="delivery_attempted", id_field="attempt_id", inherit="all",
           count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 129600}, fields=[
               choice("result", ["delivered", "customer_absent", "address_issue", "refused"], [86, 8, 4, 2])])
    t.edge("pickup", "first_attempt")
    t.node("failed", "filter", "Not delivered?", condition='result != "delivered"')
    t.edge("first_attempt", "failed")
    t.edge("failed", "attempts")
    t.node("returns", "filter", "Returned to sender", condition='result == "refused"')
    t.edge("attempts", "returns")
    t.node("scans", "aggregate", "Hourly scans per hub", group_by=["origin_hub"], window_secs=3600,
           aggregations=[{"op": "count", "as": "scans"}, {"op": "count_distinct", "field": "shipment_id", "as": "parcels"}])
    t.edge("pickup", "scans")
    t.kafka("shipments", "shipments", key="shipment_id")
    t.kafka("pickup", "tracking_events", key="shipment_id")
    t.kafka("first_attempt", "tracking_events", key="shipment_id")
    t.kafka("attempts", "tracking_events", key="shipment_id")
    t.kafka("gps", "gps_pings", key="vehicle_id")
    t.file("returns", "returns", "json")
    t.file("scans", "hub_scans_hourly", "parquet")
    t.file("warehouses", "hubs", "csv")
    t.save()


# ---------------------------------------------------------------------------
# SaaS
# ---------------------------------------------------------------------------
def saas():
    t = T("05-saas", "B2B SaaS product", "saas",
          "Companies sign up, add seats, and their users log in and use features. Subscriptions produce monthly "
          "invoices that are paid or fail; a share of accounts churns. Daily active users are aggregated per plan.",
          users=400, realism={"daily_profile": "business", "weekend_factor": 0.25, "monthly_factors": {}})
    t.node("companies", "entity", "Companies (tenants)", entity="account", id_format="short", id_prefix="ACC-", fields=[
        F("company_name", "company"), F("country_code", "country_code"),
        choice("industry", ["fintech", "retail", "healthcare", "education", "media", "manufacturing"]),
        choice("company_size", ["1-10", "11-50", "51-200", "201-1000", "1000+"], [30, 30, 22, 12, 6])])
    t.node("subs", "event", "Subscriptions", event_type="subscription_started", id_field="subscription_id",
           count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 86400}, fields=[
               choice("plan", ["free", "starter", "pro", "enterprise"], [35, 30, 27, 8]),
               choice("billing_cycle", ["monthly", "annual"], [70, 30]), F("mrr", "float", min=0, max=20000, dist="lognormal", median=180)])
    t.node("users", "event", "Users / seats", event_type="user_invited", id_field="user_id",
           count={"kind": "uniform", "min": 2, "max": 25}, delay={"kind": "exponential", "mean_secs": 172800}, fields=[
               F("email", "email"), choice("role", ["owner", "admin", "member", "viewer"], [5, 15, 60, 20]), F("timezone_offset", "choice", values=[-8, -5, 0, 1, 5.5, 8, 9])])
    t.edge("companies", "subs", "active")
    t.edge("companies", "users", "active")
    t.node("logins", "event", "Logins", event_type="user_login", id_field="session_id", count={"kind": "poisson", "mean": 35},
           delay={"kind": "exponential", "mean_secs": 259200}, fields=[
               F("ip_address", "ip"), F("browser", "browser"), F("os", "os"), choice("auth_method", ["password", "sso", "magic_link", "2fa"], [35, 40, 10, 15]),
               F("success", "bool", p=0.97)])
    t.edge("users", "logins")
    t.node("usage", "event", "Feature usage", event_type="feature_used", count={"kind": "poisson", "mean": 6},
           delay={"kind": "exponential", "mean_secs": 240}, fields=[
               choice("feature", ["dashboard", "reports", "export", "api", "integrations", "automation", "billing", "settings"], [30, 18, 8, 12, 8, 10, 4, 10]),
               F("duration_secs", "int", min=1, max=3600, dist="lognormal", median=45), F("api_calls", "int", min=0, max=500, dist="exponential", mean=12)])
    t.edge("logins", "usage")
    t.node("invoices", "event", "Invoices", event_type="invoice_issued", id_field="invoice_id", id_format="sequence", id_prefix="INV-",
           inherit=["account_id", "subscription_id", "mrr"], count={"kind": "uniform", "min": 3, "max": 6},
           delay={"kind": "fixed", "mean_secs": 2592000}, fields=[F("amount_due", "expr", expr="mrr"), F("tax_pct", "choice", values=[0, 5, 18, 20])])
    t.edge("subs", "invoices")
    t.node("payment", "router", "Invoice payment", mode="probability", routes=[
        {"name": "paid", "weight": 90}, {"name": "failed", "weight": 7}, {"name": "disputed", "weight": 3}])
    t.edge("invoices", "payment")
    t.node("churn", "filter", "Churned accounts", probability=0.08)
    t.edge("subs", "churn")
    t.node("churn_ev", "event", "Churn events", event_type="subscription_cancelled", inherit=["account_id", "subscription_id"],
           count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 7776000},
           fields=[choice("reason", ["price", "missing_feature", "switched_competitor", "company_closed", "poor_support"])])
    t.edge("churn", "churn_ev")
    t.node("dau", "aggregate", "Daily active users", group_by=[], window_secs=86400,
           aggregations=[{"op": "count_distinct", "field": "user_id", "as": "dau"}, {"op": "count", "as": "logins"}])
    t.edge("logins", "dau")
    t.kafka("companies", "accounts", key="account_id")
    t.kafka("users", "users", key="account_id")
    t.kafka("logins", "auth_events", key="user_id")
    t.kafka("usage", "product_usage", key="account_id")
    t.kafka("invoices", "invoices", key="account_id")
    t.file("payment", "failed_payments", "json", handle="failed")
    t.file("churn_ev", "churn", "json")
    t.file("dau", "daily_active_users", "parquet")
    t.save()


# ---------------------------------------------------------------------------
# Insurance
# ---------------------------------------------------------------------------
def insurance():
    t = T("06-insurance", "Insurance policies & claims", "insurance",
          "Policyholders buy motor, home, health and life policies, pay premiums, and file claims that are "
          "assessed (approved, rejected or sent to fraud investigation) and paid out.",
          realism={"daily_profile": "business", "weekend_factor": 0.4, "monthly_factors": {"1": 1.2, "7": 1.2}})
    t.node("holders", "entity", "Policyholders", entity="policyholder", id_format="short", id_prefix="PH-", fields=[
        F("full_name", "full_name"), F("age", "age"), F("city", "city"), F("email", "email"),
        F("credit_score", "int", min=300, max=850, dist="normal", mean=690, std=70)])
    t.node("policies", "event", "Policies", event_type="policy_issued", id_field="policy_id", id_format="short", id_prefix="POL-",
           count={"kind": "uniform", "min": 1, "max": 2}, delay={"kind": "exponential", "mean_secs": 1209600}, fields=[
               choice("product", ["motor", "home", "health", "life", "travel"], [35, 25, 20, 12, 8]),
               F("sum_insured", "float", min=1000, max=2000000, dist="lognormal", median=60000, decimals=0),
               F("annual_premium", "float", min=50, max=20000, dist="lognormal", median=780),
               F("deductible", "choice", values=[0, 250, 500, 1000, 2500]), choice("channel", ["agent", "online", "broker", "bancassurance"], [35, 40, 15, 10])])
    t.edge("holders", "policies", "active")
    t.node("premiums", "event", "Premium payments", event_type="premium_paid", id_field="payment_id",
           inherit=["policyholder_id", "policy_id", "annual_premium"], count={"kind": "uniform", "min": 1, "max": 6},
           delay={"kind": "fixed", "mean_secs": 2592000}, fields=[F("amount", "expr", expr="round(annual_premium / 12 * 100) / 100"),
                                                                   choice("status", ["paid", "late", "missed"], [90, 7, 3])])
    t.edge("policies", "premiums")
    t.node("claims", "event", "Claims filed", event_type="claim_filed", id_field="claim_id", id_format="short", id_prefix="CLM-", inherit="all",
           count={"kind": "bernoulli", "p": 0.18}, delay={"kind": "exponential", "mean_secs": 5184000}, fields=[
               F("claim_amount", "float", min=100, max=250000, dist="lognormal", median=2800),
               choice("cause", ["accident", "theft", "water_damage", "fire", "illness", "natural_disaster"], [30, 12, 18, 6, 26, 8]),
               F("days_to_report", "int", min=0, max=120, dist="exponential", mean=6)])
    t.edge("policies", "claims")
    t.node("assess", "router", "Assessment", mode="condition", routes=[
        {"name": "investigate", "condition": "claim_amount > sum_insured * 0.8 || days_to_report > 60"},
        {"name": "rejected", "condition": "claim_amount < deductible"}])
    t.edge("claims", "assess")
    t.node("payouts", "event", "Payouts", event_type="claim_paid", inherit=["policyholder_id", "policy_id", "claim_id", "claim_amount", "deductible"],
           count={"kind": "fixed", "value": 1}, delay={"kind": "exponential", "mean_secs": 1209600},
           fields=[F("payout_amount", "expr", expr="claim_amount - deductible")])
    t.edge("assess", "payouts", "default")
    t.kafka("holders", "policyholders", key="policyholder_id")
    t.kafka("policies", "policies", key="policy_id")
    t.kafka("premiums", "premiums", key="policy_id")
    t.kafka("claims", "claims", key="claim_id")
    t.kafka("payouts", "payouts", key="claim_id")
    t.file("assess", "fraud_investigations", "json", handle="investigate")
    t.file("assess", "rejected_claims", "csv", handle="rejected")
    t.save()


# ---------------------------------------------------------------------------
# Telecommunications
# ---------------------------------------------------------------------------
def telecom():
    t = T("07-telecom", "Mobile network operator", "telecom",
          "Subscribers make calls and use data through cell towers. Call detail records (CDRs) and data sessions "
          "reference the tower; dropped calls are split out; towers report health every 5 minutes; usage is "
          "aggregated daily per plan.",
          realism={"daily_profile": "consumer", "weekend_factor": 1.1, "monthly_factors": {"12": 1.2}})
    t.node("subs", "entity", "Subscribers", entity="subscriber", id_format="short", id_prefix="SUB-", fields=[
        F("msisdn", "phone"), F("full_name", "full_name"), F("city", "city"),
        choice("plan", ["prepaid_basic", "prepaid_plus", "postpaid_standard", "postpaid_unlimited", "family"], [30, 25, 20, 15, 10]),
        F("device_os", "os"), choice("network", ["4G", "5G"], [62, 38])])
    t.node("towers", "entity", "Cell towers", entity="tower", count=400, id_format="sequence", id_prefix="CELL-", fields=[
        F("tower_city", "city"), F("latitude", "latitude"), F("longitude", "longitude"), choice("technology", ["4G", "5G", "4G/5G"], [40, 20, 40])])
    t.node("cdr", "event", "Call records (CDR)", event_type="call", id_field="call_id", count={"kind": "poisson", "mean": 60},
           delay={"kind": "exponential", "mean_secs": 172800}, fields=[
               F("callee", "phone"), F("tower_id", "ref", node="towers", fields=["technology"]),
               choice("call_type", ["voice", "video", "sms", "roaming_voice"], [60, 10, 27, 3]),
               F("duration_secs", "int", min=0, max=7200, dist="lognormal", median=95),
               choice("termination", ["normal", "dropped", "busy", "no_answer"], [86, 4, 4, 6])])
    t.node("data", "event", "Data sessions", event_type="data_session", id_field="data_session_id", count={"kind": "poisson", "mean": 45},
           delay={"kind": "exponential", "mean_secs": 115200}, fields=[
               F("tower_id", "ref", node="towers"), F("bytes_down", "int", min=1000, max=5_000_000_000, dist="lognormal", median=42_000_000),
               F("bytes_up", "int", min=500, max=800_000_000, dist="lognormal", median=3_000_000),
               choice("app_category", ["video", "social", "web", "gaming", "music", "messaging"], [35, 25, 15, 8, 7, 10])])
    t.edge("subs", "cdr", "active")
    t.edge("subs", "data", "active")
    t.node("dropped", "filter", "Dropped calls", condition='termination == "dropped"')
    t.edge("cdr", "dropped")
    t.node("health", "ticker", "Tower health (5 min)", interval_secs=300, per_tick={"kind": "fixed", "value": 3}, event_type="tower_health", fields=[
        F("tower_id", "ref", node="towers"), F("latency_ms", "float", min=5, max=400, dist="lognormal", median=32),
        F("packet_loss_pct", "float", min=0, max=15, dist="exponential", mean=0.4, decimals=2), F("load_pct", "int", min=0, max=100, dist="normal", mean=55, std=20)])
    t.node("usage", "aggregate", "Daily usage per app category", group_by=["app_category"], window_secs=86400,
           aggregations=[{"op": "sum", "field": "bytes_down", "as": "bytes_down"}, {"op": "count_distinct", "field": "subscriber_id", "as": "subscribers"}])
    t.edge("data", "usage")
    t.kafka("subs", "subscribers", key="subscriber_id")
    t.kafka("cdr", "cdr", key="subscriber_id")
    t.kafka("data", "data_sessions", key="subscriber_id")
    t.kafka("health", "network_health", key="tower_id")
    t.file("dropped", "dropped_calls", "csv")
    t.file("usage", "daily_usage", "parquet")
    t.file("towers", "towers", "csv")
    t.save()


# ---------------------------------------------------------------------------
# Manufacturing
# ---------------------------------------------------------------------------
def manufacturing():
    t = T("08-manufacturing", "Smart factory (IoT)", "manufacturing",
          "Machines on production lines stream sensor readings; readings over thresholds raise maintenance alerts; "
          "hourly production batches are quality-checked (pass / rework / scrap); sensor averages are aggregated "
          "hourly per line.",
          users=60, realism={"daily_profile": "flat", "weekend_factor": 0.8, "monthly_factors": {}},
          start_time="2026-11-01T00:00:00Z", end_time="2026-11-15T00:00:00Z")
    t.node("machines", "entity", "Machines", entity="machine", id_format="sequence", id_prefix="MCH-", fields=[
        choice("line", ["L1", "L2", "L3", "L4"]), choice("machine_type", ["cnc", "press", "robot_arm", "conveyor", "furnace"]),
        F("vendor", "company"), F("install_year", "int", min=2008, max=2026)])
    t.node("readings", "event", "Sensor readings", event_type="sensor_reading", count={"kind": "fixed", "value": 400},
           delay={"kind": "fixed", "mean_secs": 3000}, inherit=["machine_id"], fields=[
               F("line", "choice", values=["L1", "L2", "L3", "L4"]),
               F("temperature_c", "float", min=20, max=140, dist="normal", mean=72, std=9, decimals=2),
               F("vibration_mm_s", "float", min=0, max=20, dist="lognormal", median=2.4, sigma=0.5, decimals=2),
               F("pressure_bar", "float", min=0, max=12, dist="normal", mean=6, std=0.8, decimals=2),
               F("rpm", "int", min=0, max=6000, dist="normal", mean=2800, std=400), F("power_kw", "float", min=0, max=80, dist="normal", mean=22, std=5)])
    t.edge("machines", "readings", "active")
    t.node("anomaly", "filter", "Threshold breach", condition="temperature_c > 95 || vibration_mm_s > 7.5 || pressure_bar > 8.5")
    t.edge("readings", "anomaly")
    t.node("alerts", "event", "Maintenance alerts", event_type="maintenance_alert", id_field="alert_id", inherit="all",
           count={"kind": "fixed", "value": 1}, delay={"kind": "fixed", "mean_secs": 2},
           fields=[choice("priority", ["low", "medium", "high", "critical"], [30, 40, 22, 8]), choice("assigned_team", ["mechanical", "electrical", "controls"])])
    t.edge("anomaly", "alerts")
    t.node("batches", "ticker", "Production batches (hourly)", interval_secs=3600, per_tick={"kind": "uniform", "min": 2, "max": 6}, id_field="batch_id",
           event_type="batch_completed", fields=[F("machine_id", "ref", node="machines", fields=["line"]),
                                                  choice("sku", ["WIDGET-A", "WIDGET-B", "GEAR-12", "BRACKET-7", "VALVE-3"]),
                                                  F("units", "int", min=50, max=2000, dist="normal", mean=600, std=180)])
    t.node("qc", "event", "Quality checks", event_type="quality_check", inherit="all", count={"kind": "fixed", "value": 1},
           delay={"kind": "exponential", "mean_secs": 900}, fields=[
               choice("qc_result", ["pass", "rework", "scrap"], [93, 5, 2]), F("defects_found", "int", min=0, max=40, dist="exponential", mean=1.5)])
    t.edge("batches", "qc")
    t.node("hourly", "aggregate", "Hourly sensor averages", group_by=["machine_id"], window_secs=3600,
           aggregations=[{"op": "avg", "field": "temperature_c", "as": "avg_temp"}, {"op": "max", "field": "vibration_mm_s", "as": "max_vibration"},
                         {"op": "count", "as": "readings"}])
    t.edge("readings", "hourly")
    t.kafka("readings", "sensor_readings", key="machine_id")
    t.kafka("alerts", "maintenance_alerts", key="machine_id")
    t.kafka("qc", "quality_checks", key="batch_id")
    t.file("hourly", "sensor_hourly", "parquet")
    t.file("machines", "machines", "csv")
    t.save()


# ---------------------------------------------------------------------------
# Social media
# ---------------------------------------------------------------------------
def social():
    t = T("09-social-media", "Social media platform", "social_media",
          "Users follow each other, publish posts, and posts receive likes, comments and shares. A toxicity model "
          "flags content for moderation; engagement is aggregated hourly per content type.",
          realism={"daily_profile": "consumer", "weekend_factor": 1.4, "monthly_factors": {"12": 1.3}})
    t.node("users", "entity", "Users", entity="user", fields=[
        F("username", "username"), F("full_name", "full_name"), F("country_code", "country_code"), F("age", "age"),
        F("verified", "bool", p=0.03), F("followers_count", "int", min=0, max=5_000_000, dist="lognormal", median=180, sigma=1.8)])
    t.node("follows", "event", "Follows", event_type="user_followed", count={"kind": "poisson", "mean": 12},
           delay={"kind": "exponential", "mean_secs": 604800}, fields=[F("followed_user_id", "ref", node="users")])
    t.node("posts", "event", "Posts", event_type="post_created", id_field="post_id", count={"kind": "poisson", "mean": 9},
           delay={"kind": "exponential", "mean_secs": 432000}, fields=[
               choice("content_type", ["text", "image", "video", "link", "poll"], [30, 35, 22, 10, 3]),
               F("text", "sentence"), F("hashtag_count", "int", min=0, max=10, dist="exponential", mean=1.5),
               F("toxicity_score", "float", min=0, max=1, dist="exponential", mean=0.08, decimals=3),
               choice("language", ["en", "es", "pt", "hi", "ja", "fr"], [55, 12, 8, 10, 8, 7])])
    t.edge("users", "follows", "active")
    t.edge("users", "posts", "active")
    t.node("engagements", "event", "Engagements", event_type="engagement", inherit=["post_id", "content_type"],
           count={"kind": "poisson", "mean": 22}, delay={"kind": "exponential", "mean_secs": 5400}, fields=[
               F("actor_user_id", "ref", node="users"), choice("engagement_type", ["like", "comment", "share", "save"], [72, 15, 8, 5]),
               choice("surface", ["feed", "profile", "search", "notification", "explore"], [60, 10, 8, 10, 12])])
    t.edge("posts", "engagements")
    t.node("moderation", "filter", "Moderation flag", condition="toxicity_score > 0.4")
    t.edge("posts", "moderation")
    t.node("hourly", "aggregate", "Hourly engagement", group_by=["content_type", "engagement_type"], window_secs=3600,
           aggregations=[{"op": "count", "as": "engagements"}, {"op": "count_distinct", "field": "post_id", "as": "posts"}])
    t.edge("engagements", "hourly")
    t.kafka("users", "users", key="user_id")
    t.kafka("follows", "follows", key="user_id")
    t.kafka("posts", "posts", key="user_id")
    t.kafka("engagements", "engagements", key="post_id")
    t.file("moderation", "moderation_queue", "json")
    t.file("hourly", "engagement_hourly", "parquet")
    t.save()


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for f in [ecommerce, banking, healthcare, logistics, saas, insurance, telecom, manufacturing, social]:
        f()

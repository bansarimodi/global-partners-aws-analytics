"""Synthetic aggregate fixtures for offline dashboard tests; no customer data or AWS calls."""
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
import uuid
import pandas as pd
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
import numpy as np

def fixture(client, wg, db, secret, sql, parameters=()):
    q = " ".join(sql.lower().split())
    def frame(**kwargs):
        return pd.DataFrame(kwargs)
    if "pipeline_control.publications" in q:
        return frame(batch_id=["test"],run_id=["offline-fixture"],as_of_date=["2024-02-21"],published_at=["2027-01-01"])
    if "min(order_date)" in q:
        return frame(first_date=["2023-01-01"],last_date=["2024-02-21"])
    if "core.dim_restaurant" in q:
        return frame(restaurant_id=["restaurant-test"])
    if "distinct app_name" in q:
        return frame(app_name=["Test ordering app"])
    if "coalesce(sum(order_revenue)" in q:
        return frame(revenue=[100],orders=[10],customers=[8],aov=[10],guests=[2])
    if "date_trunc" in q:
        return frame(period=["2023-01-01","2023-02-01"],revenue=[40,60],orders=[4,6])
    if "distinct item_category from core.fact_order_items" in q:
        return frame(item_category=["Food", "Drinks"])
    if "core.fact_order_items" in q:
        return frame(category=["Food","Drinks"],revenue=[80,20],quantity=[8,2])
    if "customer_clv_current" in q:
        if "group by" in q:
            return frame(clv_tier=["High","Medium","Low"],customers=[2,4,2],revenue=[40,30,10],avg_clv=[20,7.5,5])
        return frame(customers=[8],total_clv=[80],avg_clv=[10],avg_orders=[1.25])
    if "customer_rfm" in q:
        if "r_score" in q:
            return frame(r_score=[1,5],f_score=[1,5],customers=[4,4])
        return frame(segment=["VIP","Other"],latest_loyalty=[True,False],customers=[4,4])
    if "customer_clv_daily" in q:
        return frame(snapshot_date=["2023-01-31","2024-02-21"],cumulative_clv=[20,80])
    if "customer_churn" in q:
        if "bucket" in q:
            return frame(bucket=["0–30","181+"],customers=[2,6])
        if "cohort" in q:
            return frame(cohort=["At risk","Active by rule"],customers=[6,2],avg_recency=[200,10],avg_gap_days=[20,3],avg_spend_change_pct=[-50,20],spend_change_observations=[4,2])
        return frame(customers=[8],at_risk=[6],avg_recency=[150],avg_gap=[20])
    if "loyalty_performance" in q:
        return frame(latest_loyalty=[True,False],customers=[4,4],avg_clv=[12,8],repeat_purchase_rate=[.5,.25])
    if "loyalty_orders" in q:
        return frame(is_loyalty=[True,False],avg_order_value=[12,8])
    if "loyalty_transaction_customer" in q:
        return frame(is_loyalty=[True,False],avg_repeat_orders=[1,0.5],avg_spend_per_customer=[20,10],avg_orders_per_customer=[2,1])
    if "location_performance" in q:
        return frame(restaurant_id=["restaurant-01","restaurant-02"],revenue=[60,40],revenue_rank=[1,2],orders=[6,4],orders_per_day=[.6,.4],avg_order_value=[10,10],avg_order_quantity=[2,3],repeat_customer_rate=[.5,.3])
    if "discount_summary" in q:
        return frame(has_discount=[0,1],orders=[10,0],orders_with_paid_options=[2,0],recorded_option_charges=[4,0],revenue=[100,0])
    if "distinct item_category" in q:
        return frame(item_category=["Food"])
    if "pricing_analysis" in q:
        return frame(item_category=["Food"],item_name=["Test product"],revenue=[40],quantity=[4],effective_avg_unit_price=[10],recorded_option_charges=[2],paid_option_lines=[1])
    if "holiday_performance" in q:
        return frame(is_holiday=[True,False],avg_daily_revenue=[10,5])
    if "data_quality_summary" in q:
        return frame(check_name=["source_order_item_rows","valid_order_item_rows","valid_option_rows","valid_orders"],record_count=[12,11,10,10])
    if "metric_definitions" in q:
        return frame(metric=["revenue"],interpretation=["Synthetic fixture"])
    raise AssertionError(q)

class FakeDataAPI:
    """Serialize synthetic fixtures through the same Data API adapter as the app."""
    def __init__(self):
        self.frames = {}
        self.requests = []
    def execute_statement(self, **request):
        sid = str(uuid.uuid4())
        self.requests.append(request)
        self.frames[sid] = fixture(None, None, None, None, request["Sql"])
        return {"Id": sid}
    def describe_statement(self, Id):
        return {"Status": "FINISHED"}
    def get_statement_result(self, Id):
        df = self.frames[Id]
        metadata = []
        for col in df:
            dtype = df[col].dtype
            type_name = ("bool" if pd.api.types.is_bool_dtype(dtype)
                         else "int8" if pd.api.types.is_integer_dtype(dtype)
                         else "float8" if pd.api.types.is_float_dtype(dtype)
                         else "varchar")
            metadata.append({"name": col, "typeName": type_name})
        def field(value):
            if pd.isna(value): return {"isNull": True}
            if isinstance(value, (bool, np.bool_)): return {"booleanValue": bool(value)}
            if isinstance(value, (int, np.integer)): return {"longValue": int(value)}
            if isinstance(value, (float, np.floating)): return {"doubleValue": float(value)}
            return {"stringValue": str(value)}
        return {"ColumnMetadata": metadata,
                "Records": [[field(value) for value in row]
                            for row in df.itertuples(index=False, name=None)]}

class DashboardTests(unittest.TestCase):
    def test_all_seven_views_and_category_filter(self):
        fake = FakeDataAPI()
        with patch.dict(os.environ, {"REDSHIFT_SECRET_ARN":"offline-fixture"}), \
             patch("boto3.client", return_value=fake):
            at = AppTest.from_file(str(ROOT / "dashboard/app.py"),default_timeout=30).run()
            for page in at.sidebar.radio[0].options:
                with self.subTest(page=page):
                    at.sidebar.radio[0].set_value(page).run()
                    self.assertFalse(list(at.exception),str(at.exception))
                    self.assertFalse(list(at.error),str(at.error))
            at.sidebar.radio[0].set_value("Business overview").run()
            at.selectbox[-1].set_value("Food").run()
            self.assertFalse(list(at.error),str(at.error))
            self.assertTrue(any({"name":"category","value":"Food"} in req.get("Parameters", [])
                                for req in fake.requests))

"""Reproducible source profiling. Outputs only aggregate counts, never identifiers."""
import argparse
import json
from pathlib import Path
import pandas as pd


def load(folder, name):
    candidates = list(folder.glob(f"*{name}.csv"))
    if len(candidates) != 1:
        raise ValueError(f"Expected exactly one CSV ending in {name}.csv")
    frame = pd.read_csv(candidates[0], low_memory=False)
    frame.columns = frame.columns.str.lower()
    return frame


def profile(folder):
    items = load(folder, "order_items")
    options = load(folder, "order_item_options")
    calendar = load(folder, "date_dim")
    frames = {"order_items": items, "order_item_options": options, "date_dim": calendar}
    raw = {
        name: {
            "rows": len(frame),
            "columns": len(frame.columns),
            "nulls": {k: int(v) for k, v in frame.isna().sum().items()},
            "exact_duplicate_rows": int(frame.duplicated().sum())
        }
        for name, frame in frames.items()
    }
    # Match Silver's rules for the supplied source files.
    for field in ["order_id", "lineitem_id", "restaurant_id", "user_id",
                  "item_name", "item_category", "app_name", "currency"]:
        items[field] = items[field].astype("string").str.strip().replace("", pd.NA)
    for field in ["order_id", "lineitem_id", "option_group_name", "option_name"]:
        options[field] = options[field].astype("string").str.strip().replace("", pd.NA)
    items["order_date"] = pd.to_datetime(
        items["creation_time_utc"], utc=True, format="mixed", errors="coerce"
    ).dt.normalize()
    development = items["app_name"].eq("Alltown Fresh - DEVELOPMENT").fillna(False)
    invalid = (
        items[["order_id", "lineitem_id", "restaurant_id", "order_date",
               "item_price", "item_quantity"]].isna().any(axis=1)
        | (items["item_quantity"] <= 0)
        | (items["item_price"] < 0)
        | items["currency"].ne("USD").fillna(True)
    )
    valid = items.loc[~development & ~invalid].drop_duplicates()
    order = valid.groupby("order_id").agg(
        user_id=("user_id", "first"), revenue=("item_price", "sum"),
        order_date=("order_date", "first")
    )
    guests = order["user_id"].isna()
    customer = order.loc[~guests].groupby("user_id").agg(
        clv=("revenue", "sum"), last_order=("order_date", "max")
    )
    latest = valid["order_date"].max()
    opt_invalid = (
        options[["order_id", "lineitem_id", "option_price", "option_quantity"]]
        .isna().any(axis=1) | (options["option_quantity"] <= 0)
    )
    dedup = options.loc[~opt_invalid].drop_duplicates()
    matched = dedup.merge(valid[["order_id", "lineitem_id"]],
                          on=["order_id", "lineitem_id"], how="inner")
    return {
        "raw": raw,
        "quality": {
            "development_rows": int(development.sum()),
            "invalid_non_development_rows": int((~development & invalid).sum()),
            "valid_order_items": len(valid),
            "duplicate_valid_order_line_keys": int(valid.duplicated(["order_id", "lineitem_id"]).sum()),
            "bulk_flag_rows": int(((valid["item_quantity"] >= 50) | (valid["item_price"] >= 1000)).sum()),
            "zero_price_rows": int(valid["item_price"].eq(0).sum()),
            "valid_orders": len(order),
            "identified_customers": len(customer),
            "guest_orders": int(guests.sum()),
            "restaurants": int(valid["restaurant_id"].nunique()),
            "revenue_assumption_recorded_line_total": round(float(valid["item_price"].sum()), 2),
            "guest_revenue": round(float(order.loc[guests, "revenue"].sum()), 2),
            "identified_customer_clv_total": round(float(customer["clv"].sum()), 2),
            "inactive_over_45_days": int(((latest - customer["last_order"]).dt.days > 45).sum()),
            "invalid_option_rows": int(opt_invalid.sum()),
            "deduplicated_options": len(dedup),
            "matched_options": len(matched),
            "unmatched_or_excluded_options": len(dedup) - len(matched),
            "recorded_option_charges": round(float((matched["option_price"] * matched["option_quantity"]).sum()), 2),
            "orders_with_paid_options": int(matched.loc[matched["option_price"] > 0, "order_id"].nunique()),
            "negative_option_prices": int(options["option_price"].lt(0).sum()),
            "first_order_date": valid["order_date"].min().date().isoformat(),
            "last_order_date": latest.date().isoformat(),
            "calendar_days": int((latest - valid["order_date"].min()).days + 1),
            "known_holiday_calendar_days": len(calendar),
            "holidays_marked_true": int(calendar["is_holiday"].sum()),
        }
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("source_profile.json"))
    args = parser.parse_args()
    result = profile(args.data_dir)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"Aggregate source profile written to {args.output}")

import os
import json
import pandas as pd
import xgboost as xgb
from sklearn.metrics import precision_score

# ============================================================
# CONFIGURATION
# ============================================================
INPUT_CSV  = "trade_logs/tickorb_ml_data.csv"
MODEL_OUT  = "orb_entry_brain.json"
META_OUT   = "orb_brain_meta.json"
TARGET_LEG = "hard"   # "lcl" or "hard"
MIN_TRADES = 30

STRATEGY_MAP = {"ORB_920": 0, "ORB_925": 1, "ORB_930": 2}

FEATURES = [
    # Timing & Setup
    "minute_of_day", "strategy_num", "trade_num_today", "opt_type_num",
    # ORB & Gap Structure
    "orb_range", "orb_range_pct", "opening_gap", "gap_to_range", "breakout_dist",
    # Order Block & POC Context
    "dist_poc", "signed_dist_poc", "near_poc",
    "in_bull_ob", "in_bear_ob", "opp_ob_dist", "in_opp_ob",
    # 5m Option & Spot Indicators
    "prev_rsi", "live_rsi", "opp_live_rsi", "ema_spread", "atr",
    "spot_rsi5", "spot_rsi14", "spot_ema_spread"
]

def main():
    if not os.path.exists(INPUT_CSV):
        print(f"Error: {INPUT_CSV} not found. Run tickORB.py during market hours first.")
        return

    df = pd.read_csv(INPUT_CSV)
    if df.empty:
        print(f"Error: {INPUT_CSV} is empty.")
        return

    # 1. Clean & encode entry-time features
    df["dt"] = pd.to_datetime(df["entry_time"])
    df = df[df["dt"].dt.dayofweek < 5].sort_values("dt").reset_index(drop=True)
    # ORB_920/925/930 can log the same breakout; keep one row for training
    df = df.drop_duplicates(subset=["entry_time", "symbol", "side"], keep="first").reset_index(drop=True)
    df["strategy_num"] = df["strategy"].map(STRATEGY_MAP).fillna(-1).astype(int)

    target_col = f"{TARGET_LEG}_win"
    pnl_col = f"{TARGET_LEG}_net"
    if target_col not in df.columns:
        df[target_col] = (pd.to_numeric(df[pnl_col], errors="coerce").fillna(0) > 0).astype(int)

    df = df.dropna(subset=FEATURES + [target_col]).reset_index(drop=True)

    if len(df) < MIN_TRADES:
        print(f"Only {len(df)} weekday ORB trades logged so far (need >= {MIN_TRADES}). Keep collecting data.")
        return

    # 2. Date-grouped 80/20 chronological split (prevents same-day leakage across strategies)
    unique_dates = sorted(df["date"].unique())
    if len(unique_dates) < 3:
        split_idx = int(len(df) * 0.80)
        train_df, test_df = df.iloc[:split_idx], df.iloc[split_idx:]
    else:
        split_day_idx = max(1, int(len(unique_dates) * 0.80))
        train_dates = set(unique_dates[:split_day_idx])
        train_df = df[df["date"].isin(train_dates)].copy()
        test_df  = df[~df["date"].isin(train_dates)].copy()

    X_train, y_train = train_df[FEATURES], train_df[target_col].astype(int)
    X_test,  y_test  = test_df[FEATURES],  test_df[target_col].astype(int)

    neg_count = (y_train == 0).sum()
    pos_count = max((y_train == 1).sum(), 1)
    weight = neg_count / pos_count

    # 3. Train shallow regularized XGBoost classifier
    model = xgb.XGBClassifier(
        n_estimators=100,
        max_depth=2,
        min_child_weight=3,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        scale_pos_weight=weight,
        eval_metric="logloss",
        random_state=42
    )
    model.fit(X_train, y_train)

    # 4. Evaluate thresholds on unseen test days
    probs = model.predict_proba(X_test)[:, 1]
    base_wr = y_test.mean() * 100
    base_pnl = pd.to_numeric(test_df[pnl_col], errors="coerce").fillna(0).sum()

    print(f"=== ORB META-MODEL ({TARGET_LEG.upper()} TARGET) ===")
    print(f"Train: {len(train_df)} trades ({train_df['date'].nunique()} days) | "
          f"Test: {len(test_df)} trades ({test_df['date'].nunique()} days)")
    print(f"Unfiltered Test Baseline -> Trades: {len(test_df):3d} | Win Rate: {base_wr:5.1f}% | Net PnL: {base_pnl:+9.2f}\n")

    best_thresh = 0.60
    for thresh in [0.50, 0.55, 0.60, 0.65, 0.70]:
        preds = (probs >= thresh).astype(int)
        taken = int(preds.sum())
        if taken > 0:
            wr = precision_score(y_test, preds, zero_division=0) * 100
            net_pnl = pd.to_numeric(test_df.loc[preds == 1, pnl_col], errors="coerce").fillna(0).sum()
            avg_pnl = net_pnl / taken
            print(f"Threshold >= {thresh:.2f} | Trades: {taken:3d} | Win Rate: {wr:5.1f}% | "
                  f"Net PnL: {net_pnl:+9.2f} | Avg: {avg_pnl:+7.2f}")
        else:
            print(f"Threshold >= {thresh:.2f} | Trades:   0")

    # 5. Print top structural & indicator drivers
    print("\n=== TOP 10 FEATURES ===")
    imp = pd.Series(model.feature_importances_, index=FEATURES).sort_values(ascending=False)
    for feat, score in imp.head(10).items():
        print(f"  {feat:<18}: {score:.4f}")

    # 6. Save model and feature metadata
    model.save_model(MODEL_OUT)
    with open(META_OUT, "w") as f:
        json.dump({
            "target_leg": TARGET_LEG,
            "features": FEATURES,
            "strategy_map": STRATEGY_MAP,
            "recommended_threshold": best_thresh
        }, f, indent=4)

    print(f"\nSaved {MODEL_OUT} and {META_OUT}")

if __name__ == "__main__":
    main()

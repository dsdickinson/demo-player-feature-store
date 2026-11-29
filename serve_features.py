"""Run and verify point-in-time training lookups and latest-value serving."""
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from feast import FeatureStore

ROOT = Path(__file__).resolve().parent


def main():
    store = FeatureStore(repo_path=str(ROOT / "feast_repo"))
    service = store.get_feature_service("player_scoring")
    examples = pd.DataFrame({
        "player_id": [101, 101, 101, 202, 101],
        "event_timestamp": pd.to_datetime([
            "2025-01-01 12:04:00",
            "2025-01-01 12:06:00",
            "2025-01-01 12:11:00",
            "2025-01-01 12:11:00",
            "2025-01-01 13:21:00",
        ], utc=True),
    })
    retrieved = store.get_historical_features(
        entity_df=examples, features=service
    ).to_df()
    # Keep prediction rows even when the local file store omits unmatched rows.
    keys = ["player_id", "event_timestamp"]
    history = examples.merge(retrieved, on=keys, how="left", validate="one_to_one")
    history = history.sort_values(["event_timestamp", "player_id"])
    print("\nTraining features at each prediction timestamp (UTC)")
    print(history.to_string(index=False))

    expected = [(None, None), (2, 19), (1, 20), (1, 6), (None, None)]
    actual = [
        tuple(None if pd.isna(value) else int(value) for value in row)
        for row in history[["events_5m", "score_5m"]].itertuples(index=False, name=None)
    ]
    if actual != expected:
        raise AssertionError(f"Historical features: expected {expected}, got {actual}")

    store.materialize(
        start_date=datetime(2025, 1, 1, 12, tzinfo=timezone.utc),
        end_date=datetime(2025, 1, 1, 12, 21, tzinfo=timezone.utc),
    )
    online = store.get_online_features(
        features=service, entity_rows=[{"player_id": 101}, {"player_id": 202}]
    ).to_dict()
    print("\nLatest materialized features")
    print(pd.DataFrame(online).to_string(index=False))
    if online["events_5m"] != [1, 1] or online["score_5m"] != [30, 10]:
        raise AssertionError(f"Unexpected online features: {online}")
    print("\nFeast checks passed.")


if __name__ == "__main__":
    main()

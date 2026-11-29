from datetime import timedelta
from pathlib import Path

from feast import Entity, FeatureService, FeatureView, Field, FileSource, ValueType
from feast.types import Int64

ROOT = Path(__file__).resolve().parents[1]

player = Entity(name="player", join_keys=["player_id"], value_type=ValueType.INT64)

activity_source = FileSource(
    name="spark_player_activity",
    path=str(ROOT / "build/feast_features"),
    timestamp_field="event_timestamp",
)

activity = FeatureView(
    name="player_activity",
    entities=[player],
    ttl=timedelta(hours=1),
    schema=[
        Field(name="events_5m", dtype=Int64),
        Field(name="score_5m", dtype=Int64),
    ],
    source=activity_source,
    online=True,
)

player_scoring = FeatureService(name="player_scoring", features=[activity])

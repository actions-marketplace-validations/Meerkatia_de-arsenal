"""Seoul public data into Redpanda topics, for the streaming lab.

    ./lab.sh feed bike --mock --polls 30          # what lab.sh runs (uv run ... feed.py bike ...)
    SEOUL_API_KEY=... ./lab.sh feed bike
    SEOUL_API_KEY=... ./lab.sh feed commerce --areas 강남역,홍대 관광특구,명동 관광특구
    SEOUL_API_KEY=... ./lab.sh feed parking --probe   # one call, no Kafka: check the fields

Feeds, chosen to sit next to Picca's card benefits (all public data; nothing personal):

- `bike` -> topic seoul.bike_status. Every 따릉이 station once a poll: station_id,
  station_name, racks, bikes, lat, lon, observed_at_ms, feed.
- `commerce` -> topic seoul.commerce_status. 서울시 실시간 상권현황 (OA-22385): card payments
  (Shinhan Card, Korean cardholders) by business type in each area named in --areas,
  refreshed every 10 minutes from the 10 minutes ending 15 minutes earlier. One call per area.
- `parking` -> topic seoul.parking_status. 서울시 시영주차장 실시간 주차대수 (OA-21709):
  free spaces per public car park, refreshed about every 5 minutes. 1,000 car parks a call.
- `culture` -> topic seoul.culture_events. 서울시 문화행사 정보 (`culturalEventInfo`): concerts,
  exhibitions and festivals, for card benefits on culture. A daily snapshot.
- `prices` -> topic seoul.market_prices. 생필품 농수축산물 가격 (`ListNecessariesPricesService`):
  prices of everyday goods by market, to put a won value on a discount. A daily snapshot of
  the newest records: the service keeps years of history (serial SN around 2.25 million in
  December 2026) and returns the newest first, so --max-rows 5000 covered survey days
  2026-12-16..21 across 62 markets.

`commerce`, `parking`, `culture` and `prices` carry each API record whole, as a JSON string
in `payload` (plus area, parking_id or record_id, observed_at_ms and feed). The raw tables
keep the record as sent and the SQL models pick fields out of it: a renamed field changes a
model, never the raw table. Service and field names were checked against live responses on
2026-12-24 (`--probe`), and the mocks follow those shapes; `--probe` prints the API's error
code if a service name stops working.

- The portal states 1,000 calls a day for its real-time subway API and no number we could
  find for other services; check the limit shown for your key. Until it is known, the
  default intervals fit the three live feeds into 1,000 calls a day together: `bike` every
  600 s (about 3 calls a poll: 432 a day), `commerce` every 1,800 s (6 areas: 288 a day),
  `parking` every 600 s (1 call: 144 a day), 864 in all. Registering the service in the
  portal's 활용사례 gallery lifts the limit; then pass --interval 300 (bike, parking) and
  600 (commerce, its refresh). With a second key in SEOUL_API_KEY_2, commerce and parking use
  it and the defaults become bike 300 s (about 860 a day on the first key), commerce 1,200 s
  and parking 600 s (about 576 a day on the second).
- `--mock` makes up the same shape (stations, areas or car parks that drift from poll to
  poll) and does not touch the network. `--polls N` stops after N polls; mock polls are
  stamped one minute apart from `--start-ms`, so 30 polls fill six 5-minute buckets at once.
- `culture` and `prices` poll once a day (a few calls, up to --max-rows records each).

Messages are keyed by station, area, car park or record, so one key's readings stay in order on one
partition. Standard library plus confluent-kafka. Keys are never printed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import sys
import time
import urllib.parse
import urllib.request
from collections.abc import Iterator
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

API = "http://openapi.seoul.go.kr:8088/{key}/json/bikeList/{start}/{end}/"
COMMERCE_API = "http://openapi.seoul.go.kr:8088/{key}/json/citydata_cmrcl/1/5/{area}"
PARKING_API = "http://openapi.seoul.go.kr:8088/{key}/json/GetParkingInfo/{start}/{end}/"
CULTURE_API = "http://openapi.seoul.go.kr:8088/{key}/json/culturalEventInfo/{start}/{end}/"
PRICES_API = (
    "http://openapi.seoul.go.kr:8088/{key}/json/ListNecessariesPricesService/{start}/{end}/"
)
# What tells two records of a list service apart. Both were unique in every live snapshot of
# 2026-12-24 and 25: one festival is listed under two categories, each with its own page.
ID_FIELDS = {
    "culture": ("TITLE", "STRTDATE", "PLACE", "HMPG_ADDR"),
    "prices": ("SN",),
}
PAGE = 1000
MOCK_STEP_MS = 60_000


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    for future in admin.create_topics([NewTopic(topic, partitions, 1)]).values():
        future.result()
    print(f"created topic {topic} with {partitions} partitions", file=sys.stderr)


def _int(value: Any) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def _float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def seoul_stations(key: str) -> Iterator[dict[str, Any]]:
    """Every station from the Seoul API, one page of 1,000 at a time."""

    start = 1
    while True:
        url = API.format(key=key, start=start, end=start + PAGE - 1)
        with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 - fixed http host
            body = json.load(response)
        status = body.get("rentBikeStatus")
        if status is None:
            # The API answers errors as {"CODE": ..., "MESSAGE": ...}; never print the key.
            result = body.get("RESULT", body)
            raise RuntimeError(f"Seoul API: {result.get('CODE')} {result.get('MESSAGE')}")
        rows = status.get("row", [])
        for row in rows:
            yield {
                "station_id": row.get("stationId"),
                "station_name": row.get("stationName"),
                "racks": _int(row.get("rackTotCnt")),
                "bikes": _int(row.get("parkingBikeTotCnt")),
                "lat": _float(row.get("stationLatitude")),
                "lon": _float(row.get("stationLongitude")),
            }
        if len(rows) < PAGE:
            return
        start += PAGE


class MockStations:
    """A fixed set of stations around Seoul whose bike counts drift between polls."""

    def __init__(self, count: int, seed: int) -> None:
        self.rng = random.Random(seed)
        self.stations = []
        for i in range(1, count + 1):
            racks = self.rng.choice([10, 15, 20, 30])
            self.stations.append(
                {
                    "station_id": f"ST-{i}",
                    "station_name": f"{i}. Mock station",
                    "racks": racks,
                    "bikes": self.rng.randint(0, racks),
                    "lat": round(37.45 + self.rng.random() * 0.2, 6),
                    "lon": round(126.85 + self.rng.random() * 0.3, 6),
                }
            )

    def poll(self) -> list[dict[str, Any]]:
        for station in self.stations:
            change = self.rng.randint(-3, 3)
            station["bikes"] = max(0, min(station["racks"], station["bikes"] + change))
        return [dict(s) for s in self.stations]


def _get_json(url: str) -> Any:
    with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 - fixed http hosts
        return json.load(response)


def _records(body: Any) -> list[dict[str, Any]]:
    """The first list of objects in a response, wherever the provider nests it."""

    if isinstance(body, list):
        return [r for r in body if isinstance(r, dict)]
    if isinstance(body, dict):
        for value in body.values():
            found = _records(value)
            if found:
                return found
    return []


def _area_records(body: Any) -> list[dict[str, Any]]:
    """The area record(s) in a citydata response: objects holding AREA_* fields.

    Wherever the provider nests them (a list or a single object under a wrapper key), the
    area record is the object with AREA_NM and friends, not a nested list such as CMRCL_RSB.
    """

    if isinstance(body, dict):
        if any(k.startswith("AREA_") for k in body):
            return [body]
        found: list[dict[str, Any]] = []
        for k, value in body.items():
            if k != "RESULT":
                found += _area_records(value)
        return found
    if isinstance(body, list):
        return [r for item in body for r in _area_records(item)]
    return []


def _payload(row: dict[str, Any]) -> str:
    return json.dumps(row, ensure_ascii=False, sort_keys=True)


def _seoul_error(body: Any) -> str:
    result = body.get("RESULT", body) if isinstance(body, dict) else {}
    return f"{result.get('CODE')} {result.get('MESSAGE')}"


def commerce(key: str, areas: list[str]) -> Iterator[dict[str, Any]]:
    for area in areas:
        body = _get_json(COMMERCE_API.format(key=key, area=urllib.parse.quote(area)))
        rows = _area_records(body)
        if not rows:
            raise RuntimeError(f"Seoul citydata_cmrcl, area {area!r}: {_seoul_error(body)}")
        for row in rows:
            record = {k: v for k, v in row.items() if k not in ("RESULT", "list_total_count")}
            yield {"area": area, "payload": _payload(record)}


def parking(key: str) -> Iterator[dict[str, Any]]:
    start = 1
    while True:
        body = _get_json(PARKING_API.format(key=key, start=start, end=start + PAGE - 1))
        rows = _records(body)
        if not rows and start == 1:
            raise RuntimeError(f"Seoul GetParkingInfo: {_seoul_error(body)}")
        for row in rows:
            parking_id = row.get("PKLT_CD") or row.get("PARKING_CODE") or ""
            yield {"parking_id": str(parking_id), "payload": _payload(row)}
        if len(rows) < PAGE:
            return
        start += PAGE


def _record_id(row: dict[str, Any], id_fields: tuple[str, ...]) -> str:
    if not any(row.get(f) for f in id_fields):
        # Every record would get the same id, and no check on the raw table would notice.
        raise RuntimeError(f"no {', '.join(id_fields)} in the record: {sorted(row)}")
    identity = "|".join(str(row.get(f, "")) for f in id_fields)
    return hashlib.sha1(identity.encode()).hexdigest()[:16]  # noqa: S324 - an id


def seoul_list(
    url: str, key: str, id_fields: tuple[str, ...], max_rows: int
) -> Iterator[dict[str, Any]]:
    """A paged Seoul list service, up to max_rows records, each with a stable record_id.

    `prices` is ordered by survey day only, so records of one day move between pages from call
    to call: a snapshot repeats some and misses others. The model drops the repeats.
    """

    start = 1
    while start <= max_rows:
        end = min(start + PAGE - 1, max_rows)
        body = _get_json(url.format(key=key, start=start, end=end))
        rows = _records(body)
        if not rows and start == 1:
            raise RuntimeError(f"Seoul {url.split('/')[-4]}: {_seoul_error(body)}")
        for row in rows:
            yield {"record_id": _record_id(row, id_fields), "payload": _payload(row)}
        if len(rows) < end - start + 1:
            return
        start = end + 1


class MockList:
    """Daily snapshot feeds (culture events, market prices); field names as on the provider page."""

    def __init__(self, feed: str, seed: int) -> None:
        self.feed = feed
        self.rng = random.Random(seed)

    def poll(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for i in range(1, 41):
            if self.feed == "culture":
                row = {
                    "HMPG_ADDR": f"https://culture.seoul.go.kr/?cultcode={i}",
                    "PLACE": "Mock hall",
                    "TITLE": f"Mock event {i}",
                    "CODENAME": self.rng.choice(["전시/미술", "클래식", "축제-문화/예술"]),
                    "GUNAME": self.rng.choice(["종로구", "강남구", "마포구"]),
                    "IS_FREE": self.rng.choice(["무료", "유료"]),
                    "STRTDATE": "2027-01-01 00:00:00.0",
                    "END_DATE": "2027-01-31 00:00:00.0",
                }
            else:
                row = {
                    "SN": float(2_252_000 + i),  # a float in the live response
                    "MRKT_MART_NM": f"Mock market {i % 5}",
                    "MRKT_TYPE_SE_NM": self.rng.choice(["전통시장", "대형마트"]),
                    "SGG_NM": self.rng.choice(["송파구", "마포구"]),
                    "ITEM_NAME": self.rng.choice(["쌀 20kg 1포", "배추 1포기", "달걀 30개"]),
                    "UNIT": "1개",
                    "PRC": str(self.rng.randint(1, 50) * 100),  # text in the live response
                    "CHCK_YMD": "2026-12-21",
                    "YM": "2026-12",
                }
            rows.append(row)
        if self.feed == "culture":  # one event listed twice, as in the live data
            rows.append(rows[-1] | {"HMPG_ADDR": rows[-1]["HMPG_ADDR"] + "b", "CODENAME": "연극"})
        else:  # pages that overlap, as in the live data
            rows += rows[-5:]
        fields = ID_FIELDS[self.feed]
        return [{"record_id": _record_id(row, fields), "payload": _payload(row)} for row in rows]


class MockCommerce:
    """Areas with card payments per business type, shaped like a live response (2026-12-24)."""

    LEVELS = ("한산한", "보통", "바쁜", "분주한")
    TYPES = {
        "음식·음료": ("한식", "카페"),
        "유통": ("편의점", "마트"),
        "여가·오락": ("영화", "숙박"),
    }

    def __init__(self, areas: list[str], seed: int) -> None:
        self.rng = random.Random(seed)
        self.areas = areas

    def poll(self) -> list[dict[str, Any]]:
        out = []
        for area in self.areas:
            rsb = [
                {
                    "RSB_LRG_CTGR": big,
                    "RSB_MID_CTGR": mid,
                    "RSB_SH_PAYMENT_CNT": self.rng.randint(0, 400),  # a JSON number
                    "RSB_MCT_CNT": self.rng.randint(10, 500),
                    "RSB_PAYMENT_LVL": self.rng.choice(self.LEVELS),
                }
                for big, mids in self.TYPES.items()
                for mid in mids
            ]
            row = {
                "AREA_CD": f"POI-{area}",
                "AREA_NM": area,
                "LIVE_CMRCL_STTS": {
                    "AREA_CMRCL_LVL": self.rng.choice(self.LEVELS),
                    "AREA_SH_PAYMENT_CNT": str(sum(r["RSB_SH_PAYMENT_CNT"] for r in rsb)),
                    "CMRCL_TIME": "20261224 2310",
                    "CMRCL_RSB": rsb,
                },
            }
            out.append({"area": area, "payload": _payload(row)})
        return out


class MockParking:
    """Car parks whose parked cars drift, shaped like a live response (2026-12-24)."""

    def __init__(self, count: int, seed: int) -> None:
        self.rng = random.Random(seed)
        self.parks = []
        for i in range(1, count + 1):
            total = self.rng.choice([30, 60, 120, 300])
            self.parks.append([f"PK-{i}", total, self.rng.randint(0, total), i % 10 != 0])

    def poll(self) -> list[dict[str, Any]]:
        out = []
        for park in self.parks:
            code, total, parked, live = park
            park[2] = parked = max(0, min(total, parked + self.rng.randint(-8, 8)))
            row = {
                "PKLT_CD": code,
                "PKLT_NM": f"Mock car park {code}",
                "TPKCT": float(total),  # decimals in the live response: 1260.0
                "NOW_PRK_VHCL_CNT": float(parked) if live else 0.0,
                "PRK_STTS_YN": "1" if live else "0",  # only "1" has a live count
            }
            out.append({"parking_id": code, "payload": _payload(row)})
        return out


TOPICS = {
    "bike": "seoul.bike_status",
    "commerce": "seoul.commerce_status",
    "parking": "seoul.parking_status",
    "culture": "seoul.culture_events",
    "prices": "seoul.market_prices",
}
KEY_FIELD = {
    "bike": "station_id",
    "commerce": "area",
    "parking": "parking_id",
    "culture": "record_id",
    "prices": "record_id",
}
# All three feeds together stay under a plain key's ~1,000 calls a day (see the docstring).
DEFAULT_INTERVAL = {
    "bike": 600.0,
    "commerce": 1800.0,
    "parking": 600.0,
    "culture": 86400.0,  # daily snapshots: a handful of calls a day
    "prices": 86400.0,
}
# With SEOUL_API_KEY_2: bike alone on the first key (about 860 a day), commerce and parking
# on the second (432 + 144 a day).
DEFAULT_INTERVAL_TWO_KEYS = DEFAULT_INTERVAL | {"bike": 300.0, "commerce": 1200.0}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("feed", choices=sorted(TOPICS), help="which public feed")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"))
    parser.add_argument("--topic", default=None, help="default: seoul.<feed table>")
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--mock", action="store_true", help="made-up records, no network")
    parser.add_argument("--stations", type=int, default=300, help="mock bike stations")
    parser.add_argument("--parks", type=int, default=120, help="mock car parks")
    parser.add_argument(
        "--max-rows", type=int, default=5000, help="culture, prices: records a poll at most"
    )
    parser.add_argument(
        "--areas",
        default="강남역,홍대 관광특구,명동 관광특구,잠실 관광특구,성수카페거리,광화문·덕수궁",
        help="commerce: area names (장소명) as the provider lists them",
    )
    parser.add_argument("--seed", type=int, default=20261224)
    parser.add_argument("--interval", type=float, default=None, help="seconds between polls")
    parser.add_argument("--polls", type=int, default=0, help="stop after N polls (0: run on)")
    parser.add_argument(
        "--probe",
        action="store_true",
        help="one real poll, no Kafka: print how many records came back and the first one",
    )
    parser.add_argument("--start-ms", type=int, default=1_798_675_200_000, help="mock clock")
    args = parser.parse_args()

    # commerce and parking use a second key when there is one, so bike keeps the first to itself.
    two_keys = bool(os.environ.get("SEOUL_API_KEY_2"))
    key_var = "SEOUL_API_KEY_2" if two_keys and args.feed != "bike" else "SEOUL_API_KEY"
    key = os.environ.get(key_var, "")
    if not args.mock and not key:
        parser.error("set SEOUL_API_KEY (and SEOUL_API_KEY_2 for commerce and parking), or --mock")
    defaults = DEFAULT_INTERVAL_TWO_KEYS if two_keys else DEFAULT_INTERVAL
    interval = (
        args.interval if args.interval is not None else (0.0 if args.mock else defaults[args.feed])
    )
    areas = [a.strip() for a in args.areas.split(",") if a.strip()]
    topic = args.topic or TOPICS[args.feed]

    fetch = {
        "bike": lambda: seoul_stations(key),
        "commerce": lambda: commerce(key, areas),
        "parking": lambda: parking(key),
        "culture": lambda: seoul_list(CULTURE_API, key, ID_FIELDS["culture"], args.max_rows),
        "prices": lambda: seoul_list(PRICES_API, key, ID_FIELDS["prices"], args.max_rows),
    }[args.feed]
    if args.probe:
        # Check a service name and its fields before streaming: public data, so the record
        # is printed as is; the key never is.
        try:
            records = list(fetch())
        except (OSError, RuntimeError, ValueError) as error:
            print(f"probe failed: {str(error).replace(key, '***')}", file=sys.stderr)
            return 1
        first = dict(records[0]) if records else {}
        if "payload" in first:
            first["payload"] = json.loads(first["payload"])
        print(
            json.dumps(
                {"feed": args.feed, "records": len(records), "first": first},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0 if records else 1

    ensure_topic(args.bootstrap, topic, args.partitions)
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})
    mock: Any = None
    if args.mock:
        mock = {
            "bike": lambda: MockStations(args.stations, args.seed),
            "commerce": lambda: MockCommerce(areas, args.seed),
            "parking": lambda: MockParking(args.parks, args.seed),
            "culture": lambda: MockList("culture", args.seed),
            "prices": lambda: MockList("prices", args.seed),
        }[args.feed]()
    polls = sent = 0
    while args.polls == 0 or polls < args.polls:
        if mock is not None:
            observed = args.start_ms + polls * MOCK_STEP_MS
            records = mock.poll()
        else:
            observed = int(time.time() * 1000)
            try:
                records = list(fetch())
            except (OSError, RuntimeError, ValueError) as error:
                # One failed poll (network, a provider error) is skipped, not fatal.
                message = str(error).replace(key, "***")
                print(f"poll failed, trying again next interval: {message}", file=sys.stderr)
                records = []
        for record in records:
            message = {**record, "observed_at_ms": observed, "feed": "mock" if mock else args.feed}
            producer.produce(
                topic,
                json.dumps(message, ensure_ascii=False).encode(),
                key=str(record.get(KEY_FIELD[args.feed], "")).encode(),
            )
            sent += 1
        producer.flush()
        polls += 1
        print(f"poll {polls}: {len(records)} records, {sent} messages in total", file=sys.stderr)
        if args.polls and polls >= args.polls:
            break
        time.sleep(interval)
    print(json.dumps({"feed": args.feed, "polls": polls, "messages": sent}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

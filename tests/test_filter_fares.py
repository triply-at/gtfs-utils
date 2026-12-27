import shutil

import pytest

from gtfs_utils import filter_gtfs, load_gtfs_delayed
from gtfs_utils.filter import BoundsFilter, RouteTypeFilter
from gtfs_utils.utils import compute_if_necessary


@pytest.fixture(params=[RouteTypeFilter([3]), BoundsFilter([-118, 36, -116, 37], True)])
def fare_filter(request):
    return request.param


def test_route_only_fares_without_zone_columns(data_dir, lazy, fare_filter):
    gtfs = load_gtfs_delayed(data_dir / "sample-feed.gtfs", lazy=lazy)
    gtfs["stops"] = gtfs["stops"].drop(columns="zone_id")
    gtfs["fare_rules"] = gtfs["fare_rules"][["fare_id", "route_id"]]

    filter_gtfs(gtfs, [fare_filter])

    routes = compute_if_necessary(gtfs["routes"]["route_id"])
    rules = compute_if_necessary(gtfs["fare_rules"])
    assert set(rules["route_id"]) == {"AB", "BFC", "STBA", "AAMV"} & set(routes)
    assert set(compute_if_necessary(gtfs["fare_attributes"]["fare_id"])) == {"p", "a"}


def test_check_only_populated_fare_references(data_dir, lazy, fare_filter, tmp_path):
    feed = shutil.copytree(data_dir / "sample-feed.gtfs", tmp_path / "feed")
    (feed / "fare_rules.txt").write_text(
        "fare_id,route_id,origin_id,destination_id,contains_id\n"
        "p,STBA,,,\n"
        "p,,Z,Z,\n"
        "a,BFC,Z,gone,Z\n"
        "a,BFC,gone,Z,Z\n"
        "a,BFC,Z,Z,gone\n"
    )
    gtfs = load_gtfs_delayed(feed, lazy=lazy)
    gtfs["stops"] = gtfs["stops"].assign(zone_id="Z")

    filter_gtfs(gtfs, [fare_filter])

    kept = compute_if_necessary(gtfs["fare_rules"])
    assert kept["fare_id"].tolist() == ["p", "p"]
    assert set(compute_if_necessary(gtfs["fare_attributes"]["fare_id"])) == {"p"}

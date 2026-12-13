from consistency_check import compare


def test_identical_brokers_are_consistent():
    same = {"q1": {"m1": "aaa", "m2": "bbb"}}

    report = compare({"broker1": same, "broker2": same, "broker3": same})

    assert report["consistent"] is True
    assert report["total"] == 2
    assert report["identical"] == 2
    assert report["missing"] == []
    assert report["different"] == []


def test_empty_brokers_are_consistent():
    report = compare({"broker1": {}, "broker2": {}, "broker3": {}})

    assert report["consistent"] is True
    assert report["total"] == 0


def test_a_message_missing_on_one_broker_is_reported():
    full = {"q1": {"m1": "aaa", "m2": "bbb"}}
    partial = {"q1": {"m1": "aaa"}}

    report = compare({"broker1": full, "broker2": full, "broker3": partial})

    assert report["consistent"] is False
    assert report["identical"] == 1
    assert report["missing"] == [
        {"queue": "q1", "id": "m2", "missing_on": ["broker3"]}
    ]


def test_same_id_with_different_content_is_reported():
    one = {"q1": {"m1": "aaa"}}
    other = {"q1": {"m1": "zzz"}}

    report = compare({"broker1": one, "broker2": other})

    assert report["consistent"] is False
    assert report["missing"] == []
    assert len(report["different"]) == 1
    assert report["different"][0]["id"] == "m1"
    assert report["different"][0]["digests"] == {"broker1": "aaa", "broker2": "zzz"}


def test_an_unreachable_broker_is_left_out_of_the_comparison():
    same = {"q1": {"m1": "aaa"}}

    report = compare({"broker1": same, "broker2": same, "broker3": None})

    assert report["consistent"] is True
    assert report["reachable"] == ["broker1", "broker2"]
    assert report["unreachable"] == ["broker3"]


def test_with_fewer_than_two_reachable_brokers_nothing_can_be_verified():
    same = {"q1": {"m1": "aaa"}}

    report = compare({"broker1": same, "broker2": None, "broker3": None})

    assert report["verifiable"] is False
    assert report["consistent"] is False


def test_only_queues_limits_the_comparison():
    first = {"q1": {"m1": "aaa"}, "noise": {"x": "111"}}
    second = {"q1": {"m1": "aaa"}}

    assert compare({"broker1": first, "broker2": second})["consistent"] is False

    filtered = compare({"broker1": first, "broker2": second}, only_queues=["q1"])

    assert filtered["consistent"] is True
    assert filtered["total"] == 1
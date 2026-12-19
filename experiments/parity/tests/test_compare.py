"""Unit tests for K4 compare helpers."""

from parity.compare import compare_entities, entity_id_hash, merge_results, values_equal


def test_values_equal_ints_and_decline_tol() -> None:
    assert values_equal("card_cnt_1m", 3, 3)
    assert not values_equal("card_cnt_1m", 3, 4)
    assert values_equal("merchant_decline_rate_24h", 0.5, 0.5 + 1e-10)
    assert not values_equal("merchant_decline_rate_24h", 0.5, 0.5 + 1e-6)


def test_count_zero_matches() -> None:
    online = {"m-1": {"merchant_cnt_24h": 0, "merchant_decline_rate_24h": 0.0}}
    offline = {"m-1": {"merchant_cnt_24h": 0, "merchant_decline_rate_24h": 0.0}}
    result = compare_entities(
        "merchant",
        online,
        offline,
        ("merchant_cnt_24h", "merchant_decline_rate_24h"),
    )
    assert result.k4 == 1.0
    assert result.mismatches == []


def test_mismatch_drops_entity_k4_but_counts_pairs() -> None:
    online = {
        "c-1": {"card_cnt_1m": 1, "card_sum_1m": 10},
        "c-2": {"card_cnt_1m": 2, "card_sum_1m": 20},
    }
    offline = {
        "c-1": {"card_cnt_1m": 1, "card_sum_1m": 10},
        "c-2": {"card_cnt_1m": 9, "card_sum_1m": 20},
    }
    result = compare_entities(
        "card",
        online,
        offline,
        ("card_cnt_1m", "card_sum_1m"),
    )
    assert result.entities_total == 2
    assert result.entities_matched == 1
    assert result.k4 == 0.5
    assert result.pairs_total == 4
    assert result.pairs_matched == 3
    assert len(result.mismatches) == 1
    assert result.mismatches[0].entity_id_hash == entity_id_hash("c-2")
    assert result.mismatches[0].feature == "card_cnt_1m"


def test_merge_results() -> None:
    a = compare_entities(
        "card",
        {"c": {"card_cnt_1m": 1}},
        {"c": {"card_cnt_1m": 1}},
        ("card_cnt_1m",),
    )
    b = compare_entities(
        "merchant",
        {"m": {"merchant_cnt_24h": 1}},
        {"m": {"merchant_cnt_24h": 2}},
        ("merchant_cnt_24h",),
    )
    merged = merge_results(a, b)
    assert merged.entities_total == 2
    assert merged.entities_matched == 1
    assert len(merged.mismatches) == 1

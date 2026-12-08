from vuelos.gold.queries import load_queries


def test_three_queries_are_loaded():
    assert len(load_queries()) == 3


def test_queries_only_use_gold_tables():
    for name, query in load_queries().items():
        assert "silver" not in query.lower(), name
        assert "fact_flights" in query, name
import pytest
from dscent.types_ import TimedVertexABC, SingleTimedVertex, MultiTimedVertex, FrozenTimeSequence

def test_timed_vertex_abc():
    """Test that TimedVertexABC cannot be instantiated and requires begin and upper_limit methods."""
    class ConcreteTimedVertex(TimedVertexABC):
        def begin(self):
            return 10

        def end(self):
            return 20

    with pytest.raises(TypeError, match="Can't instantiate abstract class TimedVertexABC"):
        TimedVertexABC("vertex1")

    vertex = ConcreteTimedVertex("vertex1")
    assert vertex.begin() == 10
    assert vertex.end() == 20


def test_single_timed_vertex():
    """Test the SingleTimedVertex class."""
    vertex = SingleTimedVertex("A", 100)

    assert vertex.vertex == "A"
    assert vertex.begin() == 100
    assert vertex.end() == 100
    assert str(vertex) == "(A, 100)"

    # Test ordering
    vertex2 = SingleTimedVertex("B", 200)
    assert vertex < vertex2  # Ordered by timestamp


def test_multi_timed_vertex():
    """Test the MultiTimedVertex class."""
    timestamps = FrozenTimeSequence([50, 100, 150])
    vertex = MultiTimedVertex("X", timestamps)

    assert vertex.vertex == "X"
    assert vertex.begin() == 50
    assert vertex.end() == 150
    assert str(vertex) == "(X, [50, 100, 150])"

    timestamps2 = FrozenTimeSequence([30, 120, 170])
    vertex2 = MultiTimedVertex("Y", timestamps2)

    assert vertex2.begin() == 30
    assert vertex2.end() == 170
    assert vertex2 < vertex  # Ordered by begin timestamp


def test_ordering_timed_vertices():
    """Test ordering of different TimedVertex instances."""
    single_vertex = SingleTimedVertex("A", 100)
    multi_vertex = MultiTimedVertex("B", FrozenTimeSequence([50, 200]))

    assert multi_vertex < single_vertex  # 50 < 100
    assert single_vertex > multi_vertex  # 100 > 50
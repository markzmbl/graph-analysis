import heapq
import itertools
import json
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Callable

import networkx as nx
import numpy as np
import pandas as pd
from matplotlib import pyplot as plt
from networkx.classes import MultiDiGraph
from scipy.stats import kendalltau
from tqdm import tqdm
from pandas.errors import ParserError

from dscent.graph import TransactionGraph
from dscent.time_sequence import get_sequence_after, get_sequence_before

from dscent.time_sequence import get_sequence_before, get_sequence_after
from collections import defaultdict

from collections import defaultdict
from datetime import timedelta, datetime

from serialize import serialize_graph, decode_graph, _CACHE_DIRECTORY


class AnalysisDataFrame(pd.DataFrame):
    _omega: np.timedelta64
    _name: str

    def __init__(self, *args, omega: np.timedelta64, name: str, graph_col: str = "graph", **kwargs):
        super().__init__(*args, **kwargs)
        self._omega = omega
        self._name = name

        if graph_col not in self.columns:
            raise ValueError(f"Must have graph column: '{graph_col}'")
        self._graph_col = graph_col
        self._decode_columns()

        self["vertices"] = self["graph"].apply(lambda g: list(g.nodes()))
        self["number_of_nodes"] = self["graph"].apply(lambda g: g.number_of_nodes())
        self["number_of_edges"] = self["graph"].apply(lambda g: g.number_of_edges())
        self["tokens"] = self["graph"].apply(get_token_ids)

        # self["dwell"] = self["graph"].apply(get_maximum_minimum_dwell_time)

        for index, cycle in self["graph"].items():
            first, *_, last = sorted(cycle.edges(data=True), key=lambda x: x[2]["timestamp"])
            begin, end = first[2]["timestamp"], last[2]["timestamp"]
            begin, end = datetime.fromtimestamp(begin), datetime.fromtimestamp(end)
            self.loc[index, "begin"] = begin
            self.loc[index, "end"] = end

        self[["begin", "end"]] = self[["begin", "end"]].apply(pd.to_datetime)
        self["duration"] = self["end"] - self["begin"]
        self["duration_minutes"] = self["duration"].dt.total_seconds() / 60
        self["duration_hours"] = self["duration"].dt.total_seconds() / 3600

        self["graph"].apply(compute_burstiness)

        self["price_delta"] = self["graph"].apply(get_average_price_delta)
        self["price_delta_minute"] = self["price_delta"] / self["duration_minutes"]
        self["tau"] = self["graph"].apply(get_average_kendall_tau)
        self["freq"] = self["graph"].apply(get_transaction_frequency)
        self["rscr"] = self["graph"].apply(get_average_repeated_subpath_compression_ratio)
        self["err"] = self["graph"].apply(get_edge_repetition_rate)
        self["hold"] = self["graph"].apply(get_maximum_holding_duration)
        self["hold_minutes"] = self["hold"] / 60
        self["hold_hours"] = self["hold"] / 3600

    @property
    def omega(self) -> np.timedelta64:
        return self._omega

    @property
    def name(self) -> str:
        return self._name

    def _decode_columns(self):
        for col, dtype in self.dtypes.items():
            if dtype == object:
                decoded_series = None
                if col == self._graph_col:
                    decoded_series = self[self._graph_col].apply(decode_graph)
                elif pd.api.types.is_string_dtype(self[col]):
                    try:
                        decoded_series = self[col].apply(json.loads)
                    except (json.JSONDecodeError, TypeError):
                        try:
                            decoded_series = pd.to_datetime(self[col])
                        except (ValueError, TypeError, ParserError):
                            decoded_series = pd.to_timedelta(self[col])
                if decoded_series is not None:
                    self[col] = decoded_series

    def to_serializable(self) -> pd.DataFrame:
        serializable_df = self.copy()
        for col, dtype in self.dtypes.items():
            if dtype == object:
                serializable_df[col] = (
                    self[self._graph_col].apply(serialize_graph)
                    if col == self._graph_col
                    else self[col].apply(json.dumps)
                )
        return serializable_df.drop(columns=[
            "vertices",
            "number_of_nodes",
            "number_of_edges",
            "begin",
            "end",
            "duration",
            "duration_minutes",
            "duration_hours",
            "dwell",
            "dwell_minutes",
            "dwell_hours",
            "price_delta",
            "rate",
        ])


def compute_burstiness(graph: TransactionGraph) -> None:
    for v in graph.nodes:
        market_timestamps = sorted(
            [(data["market"], k.timestamp) for *_, k, data in graph.in_edges(v, keys=True, data=True)], key=lambda x: x[1]
        )
        market_timeseries = defaultdict(list)
        for market, timestamp in market_timestamps:
            market_timeseries[market].append(timestamp)
            market_timeseries["all"].append(timestamp)

        for market, timestamps in market_timeseries.items():
            if len(timestamps) < 2:
                graph.nodes[v][market] = np.nan
                continue
            intervals = np.diff(timestamps)
            mean_interval = np.mean(intervals)
            std_interval = np.std(intervals)
            if (std_interval + mean_interval) == 0:
                graph.nodes[v][market] = np.nan
                continue
            graph.nodes[v][market] = (std_interval - mean_interval) / (std_interval + mean_interval)


def get_records(graph: TransactionGraph) -> tuple[tuple[str, str, float, float, int]]:
    edges = tuple(
        (u, v, k.timestamp, data["price_eth"], data["token_id"])
        for u, v, k, data in graph.edges(keys=True, data=True)
    )
    edges = sorted(edges, key=lambda x: x[2])
    return edges


def get_token_ids(graph: TransactionGraph) -> list[int]:
    token_ids = set()
    for _, _, _, data in graph.edges(keys=True, data=True):
        token_ids.add(data["token_id"])
    return list(token_ids)


def get_token_series(graph: TransactionGraph) -> dict[int, pd.Series]:
    edges = get_records(graph)
    token_prices = defaultdict(list)
    for u, v, timestamp, price_eth, token_id in edges:
        token_prices[token_id].append((timestamp, price_eth))
    return {
        token_id: pd.Series(dict(token_prices[token_id]))
        for token_id in token_prices
    }


def get_average_price_delta(graph: TransactionGraph) -> float:
    token_prices = get_token_series(graph)
    token_deltas = [
        series.values[-1] - series.values[0]
        for series in token_prices.values()
        if len(series) > 1
    ]
    if not token_deltas:
        return np.nan
    return float(np.mean(token_deltas))


def get_average_kendall_tau(graph: TransactionGraph) -> float:
    token_prices = get_token_series(graph)
    taus = [
        kendalltau(series.index, series.values)
        for series in token_prices.values()
        if len(series) > 1
    ]
    return float(np.nanmean(taus)) if taus else np.nan


def get_transaction_frequency(graph: TransactionGraph) -> float:
    token_prices = get_token_series(graph)
    freqs = [
        len(series) / (series.index[-1] - series.index[0])
        for series in token_prices.values()
        if len(series) > 1
    ]
    return float(np.mean(freqs)) if freqs else np.nan


def get_maximum_holding_duration(graph: TransactionGraph) -> float:
    token_prices = get_token_series(graph)
    max_holds = [
        np.max(np.diff(series.index))
        for series in token_prices.values()
        if len(series) > 1
    ]
    return float(np.max(max_holds)) if max_holds else np.nan


def get_edge_repetition_rate(graph: TransactionGraph) -> float:
    """
    Computes the edge repetition rate in the transaction graph.
    The rate is defined as the number of unique edges divided by the total number of edges.
    """
    if graph.number_of_edges() == 0:
        return np.nan
    unique_edges = len(set((u, v) for u, v, _ in graph.edges(keys=True)))
    return unique_edges / graph.number_of_edges()


def compute_rscr(path: list[str]) -> float:
    n = len(path)
    i = 0
    compressed = []

    while i < n:
        found = False
        # Try all possible subpath lengths from longest to 2
        for k in range(n - i - 1, 1, -1):
            sub = path[i:i + k]
            rest = path[i + k:]
            for j in range(len(rest) - k + 1):
                if rest[j:j + k] == sub:
                    compressed.append(tuple(sub))  # collapse subpath
                    i += k
                    found = True
                    break
            if found:
                break
        if not found:
            compressed.append(path[i])
            i += 1

    return 1 - len(compressed) / len(path) if path else 0.0


def get_average_repeated_subpath_compression_ratio(graph: TransactionGraph) -> float:
    records = get_records(graph)

    # Group transactions by token_id
    token_paths = defaultdict(list)
    for sender, recipient, timestamp, price_eth, token_id in records:
        token_paths[token_id].append((sender, recipient))

    rscr_values = []
    for token_id, transactions in token_paths.items():
        # Flatten to a path of addresses: sender -> recipient -> recipient -> ...
        path = []
        if transactions:
            path.append(transactions[0][0])  # start with first sender
            for _, recipient in transactions:
                path.append(recipient)
        if len(path) >= 2:
            rscr = compute_rscr(path)
            rscr_values.append(rscr)

    if not rscr_values:
        return 0.0

    return sum(rscr_values) / len(rscr_values)


def get_times(graph: TransactionGraph):
    times = set()
    for u, v, key in graph.edges(keys=True):
        times.add(key.timestamp)
    return times


def get_root(graph: TransactionGraph):
    return next(iter(u for u, *_ in sorted(graph.edges(keys=True), key=lambda e: e[2].timestamp)))


def get_path_bundle(graph: TransactionGraph):
    # Step 1: Identify the root based on earliest timestamp
    root = get_root(graph)
    vertex = root
    successor = None
    path_bundle = []

    # Step 2: Build the path bundle along the unique cycle
    while successor != root:
        successors = list(graph.successors(vertex))
        assert len(successors) == 1, f"Vertex {vertex} does not have exactly one successor"
        successor = successors[0]
        timestamps = [key.timestamp for key in graph[vertex][successor].keys()]
        path_bundle.append(sorted(timestamps))
        vertex = successor
    return path_bundle


import heapq
from typing import List


def get_cardinality(graph) -> int:
    """
    Compute the number of timestamp-increasing paths through the given path bundle.
    Each path_bundle[i] is a list of timestamps for transitions between nodes i → i+1.
    """
    path_bundle = get_path_bundle(graph)
    if not path_bundle:
        return 0

    k = len(path_bundle)
    # Initialize with dummy H0, one path with time -∞
    layers = [[(float('-inf'), 1)]]

    for i in range(k):
        current = []
        Ti = sorted(path_bundle[i])  # Current layer timestamps
        prev_layer = sorted(layers[-1])  # Previous layer: (timestamp, count)

        for t in Ti:
            count = sum(n for t_prev, n in prev_layer if t_prev < t)
            current.append((t, count))
        layers.append(current)

    final_layer = layers[-1]
    return sum(n for _, n in final_layer)


from intervaltree import Interval, IntervalTree
from tqdm import tqdm


def compute_component_df(cycle_df: AnalysisDataFrame):
    edge_list = []
    n = len(cycle_df)
    omega = cycle_df.omega

    # Build IntervalTree with cycle indices
    tree = IntervalTree()
    for idx in tqdm(range(n), desc="Building interval tree"):
        begin, end = cycle_df.at[idx, "begin"], cycle_df.at[idx, "end"]
        tree[(begin - omega).timestamp(): (end + omega).timestamp() + 1] = idx

    pbar = tqdm(total=n, desc="Building meta graph", unit_scale=True)

    sorted_df = cycle_df.sort_values(by=["begin", "end"], ascending=[True, False])
    grouped_by_begin = sorted_df.groupby("begin")

    for begin_i, begin_group in grouped_by_begin:
        max_end = begin_group["end"].iloc[0]

        current_intervals = sorted(
            tree[begin_i.timestamp(): max_end.timestamp() + 1],
            key=lambda iv: (iv.begin, -iv.end)
        )
        slice_index = len(current_intervals)

        for end_i, group in begin_group.groupby("end"):
            new_slice_index = bisect_right([iv.begin for iv in current_intervals], end_i.timestamp())
            if new_slice_index < slice_index:
                slice_index = new_slice_index
                current_intervals = current_intervals[: new_slice_index]
            overlap_indices = {iv.data for iv in current_intervals}

            for i in group.index:
                vertices_i = set(cycle_df.at[i, "vertices"])
                for j in overlap_indices:
                    vertices_j = set(cycle_df.at[j, "vertices"])
                    if j > i and not vertices_i.isdisjoint(vertices_j):
                        # assert (
                        #     Interval(
                        #         (cycle_df.at[i, "begin"] - omega).timestamp(),
                        #         (cycle_df.at[i, "end"] + omega).timestamp() + 1
                        #     )
                        #     .overlaps(Interval(
                        #         (cycle_df.at[j, "begin"] - omega).timestamp(),
                        #         (cycle_df.at[j, "end"] + omega).timestamp() + 1
                        #     ))
                        # )
                        edge_list.append((i, j))
            pbar.update(1)
    pbar.close()

    # Build and analyze the meta graph
    meta_graph = nx.Graph()
    meta_graph.add_edges_from(edge_list)

    components = list(nx.connected_components(meta_graph))

    # Assign 'component', 'min_begin', and 'max_end' attributes
    connected_components = list(nx.connected_components(meta_graph))
    for i, component in enumerate(connected_components):
        for cycle_index in component:
            cycle_df.loc[cycle_index, "component"] = i

    # Assign unique component IDs to rows that are still NaN
    start_id = len(connected_components)
    nan_mask = cycle_df["component"].isna()
    cycle_df.loc[nan_mask, "component"] = range(start_id, start_id + sum(nan_mask))

    # Group by 'component' and compute the desired statistics
    component_df = cycle_df.reset_index().groupby("component").agg(
        begin=("begin", "min"),
        end=("end", "max"),
        avg_cycle_duration=("duration", "mean"),
        cycles=("index", list),
        vertices=("vertices", lambda x: list(set().union(*x))),
        graph=("graph", lambda x: TransactionGraph.from_networkx(nx.compose_all(x)))
    ).reset_index()
    return component_df


def draw_graph(graph):
    # Define the layout
    pos = nx.spring_layout(graph)

    # Draw nodes and labels
    nx.draw_networkx_nodes(graph, pos, node_size=500)
    nx.draw_networkx_labels(graph, pos)

    # Draw each edge with a different curvature
    edges = list(graph.edges(keys=True))
    for i, (u, v, k) in enumerate(edges):
        nx.draw_networkx_edges(
            graph,
            pos,
            edgelist=[(u, v)],
            connectionstyle=f'arc3,rad={(i - len(edges) / 2) * 0.2}',
            edge_color='black'
        )

    plt.axis('off')
    plt.show()


def load_cycles(omega: np.timedelta64) -> AnalysisDataFrame:
    cycles_path = _CACHE_DIRECTORY / f"{omega}_cycles.csv"
    cycle_df = AnalysisDataFrame(
        pd.read_csv(cycles_path, delimiter=";"), omega=omega, name="Cycles"
    )
    cycle_df["cardinality"] = cycle_df["graph"].apply(get_cardinality)
    return cycle_df


def get_component_df(cycle_df, omega=None):
    cache_path = _CACHE_DIRECTORY / f"{cycle_df.omega}_components.csv"
    if cache_path.exists():
        component_df = AnalysisDataFrame(
            pd.read_csv(cache_path, delimiter=";"), omega=cycle_df.omega, name="Components"
        )
    else:
        component_df = AnalysisDataFrame(compute_component_df(cycle_df), omega=cycle_df.omega, name="Components")
        component_df.to_serializable().to_csv(cache_path, sep=";", index=False)
    return component_df

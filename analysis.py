# %%
import json
import pickle
from bisect import bisect_right
from collections import defaultdict
from functools import partial
from pathlib import Path

import networkx as nx
import numpy as np
import pandas as pd
from intervaltree import IntervalTree
from matplotlib import pyplot as plt
from networkx.readwrite.json_graph.node_link import node_link_graph
from tqdm import tqdm


# %%
raw_df = pd.read_csv("may-run-omega0050_cycles.csv", delimiter=";")
raw_df["candidates"] = raw_df["candidates"].apply(lambda x: set(json.loads(x)))
raw_df["bundled_cycle"] = raw_df["bundled_cycle"].apply(lambda x: (node_link_graph(json.loads(x), edges="edges")))
raw_df["vertices"] = raw_df["bundled_cycle"].apply(lambda x: set(x.nodes()))
# raw_df[["begin", "end"]] = pd.DataFrame(index=raw_df.index, columns=["begin", "end"], dtype=int)
for index, cycle in tqdm(raw_df["bundled_cycle"].items(), total=len(raw_df), desc="Processing cycles", unit_scale=True):
    first, *_, last = sorted(cycle.edges(keys=True), key=lambda x: x[2])
    raw_df.loc[index, "begin"] = first[2]
    raw_df.loc[index, "end"] = last[2]
raw_df[["begin", "end"]] = raw_df[["begin", "end"]].astype(int)
# %%
unique_keys = raw_df[['begin', 'end']].drop_duplicates()
print(f"Grouped Sizes: {len(unique_keys)}")
print(f"Number of cycles: {len(raw_df)}")
# %%
# Build interval tree with row index as data
intervals = IntervalTree()
for idx, row in tqdm(raw_df.iterrows(), total=len(raw_df), desc="Building intervals", unit_scale=True):
    intervals[row["begin"]: row["end"] + 1] = idx  # End is inclusive
# #%%
# chunk_size = 10_000
# sorted_keys, sorted_values = zip(*intervals.boundary_table.items())
#
# aggregated_keys = []
# aggregated_values = []
#
# for i in range(0, len(sorted_keys), chunk_size):
#     chunk_keys = sorted_keys[i:i + chunk_size]
#     chunk_values = sorted_values[i:i + chunk_size]
#
#     # Use the midpoint key as a representative key
#     aggregated_keys.append(np.mean(chunk_keys))
#     aggregated_values.append(sum(chunk_values))
#
# # Plotting
# plt.plot(aggregated_keys, aggregated_values)
# plt.yscale("log")
# plt.xlabel("Mean key of chunk")
# plt.ylabel("Sum of values in chunk")
# plt.title("Aggregated Boundary Table (100-key bins)")
# plt.show()
# %%
vertex_list = raw_df["vertices"].tolist()
edge_list = []

# Sort DataFrame: begin ascending, end descending
sorted_df = raw_df.sort_values(["begin", "end"], ascending=[True, False])

# Group by begin
grouped_by_begin = sorted_df.groupby("begin")
grouped_by_begin = list(grouped_by_begin)[155_000: 160_000]

for begin_i, begin_group in tqdm(
        grouped_by_begin, desc="Building meta graph", unit_scale=True, smoothing=1):
    # Determine the largest end from the current begin_group
    max_end = begin_group["end"].iloc[0]

    current_intervals = sorted(
        intervals[begin_i: max_end + 1],
        key=lambda iv: (iv.begin, -iv.end)
    )
    slice_index = len(current_intervals) - 1

    # Iterate over end groups, reducing interval size progressively
    for end_i, group in begin_group.groupby("end"):
        new_slice_index = bisect_right([iv.begin for iv in current_intervals], end_i)
        if new_slice_index < slice_index:
            slice_index = new_slice_index
            current_intervals = current_intervals[: new_slice_index]

        # Precompute overlaps for the current narrower range
        overlap_indices = {iv.data for iv in current_intervals}

        for i, vertices_i in group["vertices"].items():
            for j in overlap_indices:
                if j > i and not vertices_i.isdisjoint(vertex_list[j]):
                    edge_list.append((i, j))

meta_graph = nx.Graph()
meta_graph.add_edges_from(edge_list)

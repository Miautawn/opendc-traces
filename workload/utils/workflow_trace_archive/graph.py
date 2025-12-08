import networkx as nx
import pandas as pd


def create_graph(df: pd.DataFrame) -> nx.DiGraph:
    G = nx.DiGraph()

    for parent_id, parent_runtime, child_ids in df[
        ["id", "runtime", "children"]
    ].itertuples(index=False):
        G.add_node(int(parent_id), runtime=parent_runtime)

        for child_id in child_ids:
            # Add the child node
            G.add_node(int(child_id))

            # Add the edge: Parent (source) is connected to Child (target)
            G.add_edge(int(parent_id), int(child_id), runtime=parent_runtime)

    return G


def calculate_critical_path_runtime(G: nx.DiGraph) -> int:
    eft = {}
    for node in nx.topological_sort(G):
        current_runtime = G.nodes[node]["runtime"]

        # Calculate EST (Earliest Start Time): Max of the EFT of all predecessors
        max_predecessor_eft = max(
            [eft.get(pred, 0) for pred in G.predecessors(node)], default=0
        )

        # EFT (Earliest Finish Time) = EST + Runtime
        eft[node] = max_predecessor_eft + current_runtime

    end_nodes = [node for node in G.nodes() if not list(G.successors(node))]
    return max(eft[node] for node in end_nodes)


def calculate_latest_start_times(G: nx.DiGraph) -> dict:
    lst = {}
    lft = {}

    # 1. Find terminal nodes and set their LFT (Latest Finish Time)
    end_nodes = [node for node in G.nodes() if not list(G.successors(node))]

    # critical_path_runtime = nx.dag_longest_path_length(G, weight="runtime")
    critical_path_runtime = calculate_critical_path_runtime(G)
    target_finish_time = critical_path_runtime * 1.5

    # Initialize LFT and LST for end nodes
    for node in end_nodes:
        # LFT of the final task is the target finish time
        lft[node] = target_finish_time
        # LST = LFT - Runtime
        lst[node] = lft[node] - G.nodes[node]["runtime"]

    # 2. Backward Pass: Iterate through nodes in reverse topological order
    for node in reversed(list(nx.topological_sort(G))):
        if node in end_nodes:
            continue

        current_runtime = G.nodes[node]["runtime"]

        # LFT of current task = Min(LST of all successor tasks)
        min_successor_lst = min(lst[succ] for succ in G.successors(node))

        lft[node] = min_successor_lst
        lst[node] = lft[node] - current_runtime

    return lst

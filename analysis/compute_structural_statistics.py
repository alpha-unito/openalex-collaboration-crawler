import rustworkx as rwx
import alive_progress, subprocess, os, sys
import numpy as np
import pandas as pd


def compute_structural_stats(graph, graph_name):
    """
    Compute structural statistics of a graph.
    :param graph: NetworkX graph
    :return: Dictionary of structural statistics
    """

    # degree distribution
    degree_sequence = sorted([graph.degree(n) for n in graph.node_indices()], reverse=True)  # degree sequence
    min_degree = min(degree_sequence)
    max_degree = max(degree_sequence)
    mean_degree = np.mean(degree_sequence)
    median_degree = np.median(degree_sequence)
    degree_std = np.std(degree_sequence)

    #weighted degree distribution
    weighted_degree_sequence = sorted([sum([v if type(v) is int else v["weight"] for(k,v) in graph.adj(n).items()]) for n in graph.node_indices()], reverse=True)
    w_min_degree = min(weighted_degree_sequence)
    w_max_degree = max(weighted_degree_sequence)
    w_mean_degree = np.mean(weighted_degree_sequence)
    w_median_degree = np.median(weighted_degree_sequence)
    w_degree_std = np.std(weighted_degree_sequence)
    
    try:
        density = len(graph.edges()) / (len(graph.nodes()) * (len(graph.nodes()) - 1) / 2)
    except:
        density = -1


    stats = {
        'graph_name': graph_name,
        'number_of_nodes': len(graph.nodes()),
        'number_of_edges': len(graph.edges()),
        'min_degree': min_degree,
        'max_degree': max_degree,
        'mean_degree': mean_degree,
        'median_degree': median_degree,
        'degree_std': degree_std,
        'w_min_degree': w_min_degree,
        'w_max_degree': w_max_degree,
        'w_mean_degree': w_mean_degree,
        'w_median_degree': w_median_degree,
        'w_degree_std': w_degree_std,
        'density': density ,
        'transitivity': rwx.transitivity(graph),
        'n_connected_components': rwx.number_connected_components(graph)
    }

    return stats

def clustering_by_degree(degrees, clustering):
    """
    Average local clustering coefficient for each degree value.
    :param degrees: per-node degrees
    :param clustering: per-node local clustering coefficients (same order)
    :return: DataFrame with columns degree, mean_clustering, n_nodes
    """
    df = pd.DataFrame({"degree": degrees, "clustering": clustering})
    out = df.groupby("degree")["clustering"].agg(["mean", "size"]).reset_index()
    out.columns = ["degree", "mean_clustering", "n_nodes"]
    return out


def local_clustering_rwx(graph):
    """
    Local clustering coefficient of every node of a rustworkx PyGraph.
    :return: (degrees, clustering) lists ordered by node index
    """
    nodes = list(graph.node_indices())
    neigh = {n: set(graph.neighbors(n)) - {n} for n in nodes}
    degrees, clustering = [], []
    for n in nodes:
        nb = neigh[n]
        k = len(nb)
        degrees.append(k)
        if k < 2:
            clustering.append(0.0)
            continue
        links = sum(len(nb & neigh[m]) for m in nb) / 2
        clustering.append(2 * links / (k * (k - 1)))
    return degrees, clustering


def run(graph_input_directory, output_stats_file, output_stats_file_largest_cc, is_bacbone=False, clustering_by_degree_file=None):
    """
    clustering_by_degree_file: if set (backbones only), the clustering coefficient by degree
    of each graph is computed and written to this CSV (overwritten on each run).
    """
    clustering_frames = []

    for path in os.listdir(graph_input_directory):
        if not path.endswith(".csv"):
            continue
        
        
        graph_name = path.split("/")[-1].split(".")[0]
        graph_path = f"{graph_input_directory}/{path}"
        
        print(f"Loading graph {graph_name} from {graph_path}")
        # load the graph
        node_map = {}
        graph = rwx.PyGraph()
        
        num_lines = int(subprocess.run(["wc", "-l", graph_path], check=True, text=True, capture_output=True).stdout.split()[0])
        
        with alive_progress.alive_bar(num_lines) as bar:
            with open(graph_path, 'r') as f:
                
                if is_bacbone:
                    next(f)
           
                
                for data in f:
                    bar()
                    parts   = data.strip().split(",")
                    author1 = parts[0]
                    author2 = parts[1]
                    weight  = parts[-1]
            
                    # add the nodes to the graph
                    if author1 not in node_map:
                        node_map[author1] = graph.add_node(author1)
                    if author2 not in node_map:
                        node_map[author2] = graph.add_node(author2)
                        
                    # add the edge to the graph
                    graph.add_edge(node_map[author1], node_map[author2], int(weight))
                

        print(f"Graph {graph_name} loaded with {len(graph.nodes())} nodes and {len(graph.edges())} edges")
        
        print(f"Computing statistics for graph {graph_name}")
        if clustering_by_degree_file is not None:
            print(f"Computing clustering coefficient by degree for graph {graph_name}")
            degs, clus = local_clustering_rwx(graph)
            cbd = clustering_by_degree(degs, clus)
            cbd.insert(0, "graph_name", path)
            clustering_frames.append(cbd)

        # # compute the structural statistics
        stats = compute_structural_stats(graph, graph_name)
        
        # # dump the dict stats to a csv file
        df = pd.DataFrame.from_dict(stats, orient='index').T

        # # if output_path does not exist
        if not os.path.exists(output_stats_file):
            df.to_csv(output_stats_file, index=False)
        else:
            # append the new stats to the existing csv file
            df.to_csv(output_stats_file, mode='a', header=False, index=False)
            
        print(f"Computing statistics for the largest connected component of graph {graph_name}")
        # get the largest connected component
        largest_cc = list(max(rwx.connected_components(graph), key=len))
        graph = graph.subgraph(largest_cc)
        
        
        # compute the structural statistics
        stats = compute_structural_stats(graph, graph_name)
        
        # dump the dict stats to a csv file
        df = pd.DataFrame.from_dict(stats, orient='index').T
        
        if not os.path.exists(output_stats_file_largest_cc):
            df.to_csv(output_stats_file_largest_cc, index=False)
        else:
            # append the new stats to the existing csv file
            df.to_csv(output_stats_file_largest_cc, mode='a', header=False, index=False)

    if clustering_by_degree_file is not None and clustering_frames:
        pd.concat(clustering_frames).to_csv(clustering_by_degree_file, index=False)
        print(f"Stored clustering by degree to {clustering_by_degree_file}")

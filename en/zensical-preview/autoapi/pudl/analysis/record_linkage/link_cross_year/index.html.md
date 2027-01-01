# `pudl.analysis.record_linkage.link_cross_year`

Define a record linkage model interface and implement common functionality.

## `_DISTANCE_DECIMALS = 6`

Number of decimal places to which distances are rounded.

Distances are compared against hard thresholds and exact ties are broken by row order, so floating point noise can decide which records get clustered together. The error in a Euclidean distance computed by scikit-learn grows as the true distance shrinks: it is about 1e-8 for records that are identical or nearly so, and under 1e-14 near the thresholds, and it differs between platforms and library builds. A distance between identical records can come out as 1e-8 instead of 0. Rounding snaps that noise away. The meaningful distances between near-duplicate records go down to about 5e-6, so we can't round much more coarsely than this without turning real differences into ties.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `DBSCANConfig`

Bases: `Config`

Configuration for DBSCAN step.

### `eps = 0.5`

See [`sklearn.cluster.DBSCAN`](<https://scikit-learn.org/stable/modules/generated/sklearn.cluster.DBSCAN.html#sklearn.cluster.DBSCAN>) for details.

### `min_samples = 1`

## `DistanceMatrix`

Class to wrap a distance matrix saved in a np.memmap.

### `distance_matrix = np.memmap(filename, dtype=np.float64, mode='r', shape=(feature_matrix.shape[0], feature_matrix.shape[0]))`

### `file_buffer = TemporaryDirectory()`

## `MatchOrphanedRecordsConfig`

Bases: `Config`

Configuration for [`match_orphaned_records`](<#pudl.analysis.record_linkage.link_cross_year.match_orphaned_records>) op.

### `distance_threshold = 0.5`

See [`sklearn.cluster.AgglomerativeClustering`](<https://scikit-learn.org/stable/modules/generated/sklearn.cluster.AgglomerativeClustering.html#sklearn.cluster.AgglomerativeClustering>) for details.

## `PenalizeReportYearDistanceConfig`

Bases: `Config`

Compute distance between records and add penalty to records from same year.

The metric can be any string accepted by [`scipy.spatial.distance.pdist`](<https://docs.scipy.org/doc/scipy/reference/generated/scipy.spatial.distance.pdist.html#scipy.spatial.distance.pdist>), e.g. `cosine` or `euclidean`.

### `distance_penalty = 10000.0`

### `metric = 'euclidean'`

## `SplitClustersConfig`

Bases: `Config`

Configuration for AgglomerativeClustering used to split overmerged clusters.

### `distance_threshold = 0.5`

See [`sklearn.cluster.AgglomerativeClustering`](<https://scikit-learn.org/stable/modules/generated/sklearn.cluster.AgglomerativeClustering.html#sklearn.cluster.AgglomerativeClustering>) for details.

## `attach_record_labels(df, id_year_df)`

Attach final cluster labels to the (sorted) records that were clustered.

## `cluster_records_dbscan(config, distance_matrix, original_df, experiment_tracker)`

Generate initial IDs using DBSCAN algorithm.

## `compute_distance_with_year_penalty(config, feature_matrix, original_df)`

Compute a distance matrix and penalize records from the same year.

## `get_average_distance_matrix(distance_matrix, cluster_groups)`

Compute average distance between two clusters of records given indices of each cluster.

## `get_cluster_distance_matrix(distance_matrix, cluster_inds)`

Return a distance matrix with only distances within a cluster.

## `link_ids_cross_year(df, feature_matrix, experiment_tracker)`

Apply model and return input records annotated with cluster labels.

## `match_orphaned_records(config, distance_matrix, id_year_df, experiment_tracker)`

DBSCAN assigns 'noisy' records a label of '-1', which will be labeled by this step.

To label orphaned records, points are separated into clusters where each orphaned record is a cluster of a single point. Then, a distance matrix is computed with the average distance between each cluster, and is used in a round of agglomerative clustering. This will match orphaned records to existing clusters, or assign them unique ID's if they don't appear close enough to any existing clusters.

## `sort_records_for_clustering(df, feature_matrix)`

Put records in a canonical order and give the feature matrix a matching one.

Clustering results depend on the order of the input rows, and the other ops in this graph assume `df` and `feature_matrix.matrix` share a fresh RangeIndex in the same row order. Rather than relying on every caller to have already sorted `df` before embedding it (easy to forget, and silently wrong if missed), sort here and use `feature_matrix.index` to reorder its rows to match, regardless of what order they arrive in.

## `split_clusters(config, distance_matrix, id_year_df, experiment_tracker)`

Split clusters with multiple records from same report\_year.

DBSCAN will sometimes match records from the same report year, which breaks the assumption that there should only be one record for each entity from a single report year. To fix this, agglomerative clustering will be applied to each such cluster. Agglomerative clustering could replace DBSCAN in the initial linkage step to avoid these matches in the first place, however, it is very inneficient on a large number of records, so applying to smaller sets of overmerged records is much faster and uses much less memory.

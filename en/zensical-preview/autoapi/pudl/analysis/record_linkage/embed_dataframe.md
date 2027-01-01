# `pudl.analysis.record_linkage.embed_dataframe`

Tools for embedding a DataFrame to create feature matrix for models.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `CategoricalVectorizer`

Bases: `TransformStep`

Implement TransformStep for [`sklearn.preprocessing.OneHotEncoder`](<https://scikit-learn.org/stable/modules/generated/sklearn.preprocessing.OneHotEncoder.html#sklearn.preprocessing.OneHotEncoder>).

### `name = 'one_hot_encoder_vectorizer'`

### `options = {'categories': 'auto'}`

### `as_transformer()`

Return configured OneHotEncoder.

## `ColumnCleaner`

Bases: `TransformStep`

Implement ColumnTransformation for cleaning functions.

### `cleaning_function`

### `name = 'column_cleaner'`

### `as_transformer()`

Return configured NormalizerConfig.

## `ColumnVectorizer`

Bases: `BaseModel`

Define a set of transformations to apply to one or more columns.

### `columns`

### `transform_steps`

### `weight = 1.0`

### `as_config_dict()`

Return config dict formatted for logging to mlflow.

### `as_pipeline()`

Return [`sklearn.pipeline.Pipeline`](<https://scikit-learn.org/stable/modules/generated/sklearn.pipeline.Pipeline.html#sklearn.pipeline.Pipeline>) with configuration.

## `FeatureMatrix`

Class to wrap a feature matrix returned from dataframe embedding.

Depending on the transformations applied, a feature matrix may be sparse or dense matrix. Using this wrapper enables Dagsters type checking while allowing both dense and sparse matrices underneath.

### `index`

### `matrix`

## `FuelTypeFiller`

Bases: `TransformStep`

Fill missing fuel types from another column.

### `fuel_type_col = 'fuel_type_code_pudl'`

### `name = 'fuel_type_filler'`

### `name_col = 'plant_name'`

### `as_transformer()`

Return configured FuelTypeFiller.

## `NameCleaner`

Bases: `TransformStep`

Implement ColumnTransformation for CompanyNameCleaner.

### `company_cleaner = CompanyNameCleaner(legal_term_location=2)`

### `name = 'name_cleaner'`

### `return_as_dframe = False`

Whether to return a dataframe, rather than a Series of the cleaned names.

The vectorizers that follow a name cleaner in an embedding pipeline need a Series. A dataframe is needed by the cleaning pipeline, which builds a dataframe with a column for the output of each of its steps.

### `_clean_names_as_series(df)`

Clean the names in the one column of a dataframe, and return them as a Series.

### `as_transformer()`

Return configured CompanyNameCleaner.

## `NumericSimilarityScorer`

Bases: `TransformStep`

Vectorize two numeric columns with a similarity score.

If two values are the same the similarity is 1 and in case of complete disagreement it is 0. The implementation is adapted from the recordlinkage Python package Numeric comparison library and is similar with numeric comparing in ElasticSearch, a full-text search tool.

### `col1`

The name of the first column to compare. Must be a numeric column.

### `col2`

The name of the second column to compare. Must be a numeric column.

### `method = 'linear'`

The metric used. Options are "exponential", "linear", "exact".

### `missing_value = 0.0`

The value if one or both records have a missing value on the compared field.

### `name = 'numeric_sim'`

The name of the transformation step.

### `offset = 0.0`

Setting a nonzero offset expands the central point to cover a range of values instead of just the single point specified by the origin.

### `origin = 0.0`

The central point, or the best possible value for the difference between records. Differences that fall at the origin will get a similarity score of 1.0.

### `output_name`

The name of the output Series of compared values.

### `scale = 1.0`

The rate of decay, how quickly the score should drop the further from the origin that a value lies.

### `as_transformer()`

Return configured exponential similarity function.

## `NumericalNormalizer`

Bases: `TransformStep`

Implement ColumnTransformation for Normalizer.

### `name = 'numerical_normalizer'`

### `options = {}`

### `as_transformer()`

Return configured NormalizerConfig.

## `NumericalVectorizer`

Bases: `TransformStep`

Implement ColumnTransformation for MinMaxScaler.

### `name = 'numerical_vectorizer'`

### `options = {}`

### `as_transformer()`

Return configured MinMaxScalerConfig.

## `StringSimilarityScorer`

Bases: `TransformStep`

Vectorize two string columns with Jaro Winkler similarity.

### `col1`

### `col2`

### `metric`

### `name = 'string_sim'`

### `as_transformer()`

Return configured Jaro Winkler similarity function.

## `TextVectorizer`

Bases: `TransformStep`

Implement TransformStep for [`sklearn.feature_extraction.text.TfidfVectorizer`](<https://scikit-learn.org/stable/modules/generated/sklearn.feature_extraction.text.TfidfVectorizer.html#sklearn.feature_extraction.text.TfidfVectorizer>).

### `name = 'tfidf_vectorizer'`

### `options = {'analyzer': 'char', 'ngram_range': (2, 10)}`

See sklearn documentation for all options

### `as_transformer()`

Return configured TfidfVectorizer.

## `TransformStep`

Bases: `BaseModel`, `ABC`

TransformStep's can be combined to vectorize one or more columns.

This class defines a very simple interface for TransformStep's, which essentially says that a TransformStep should take configuration and implement the method as\_transformer.

### `name`

### `as_transformer()`

This method should use configuration to produce a [`sklearn.base.BaseEstimator`](<https://scikit-learn.org/stable/modules/generated/sklearn.base.BaseEstimator.html#sklearn.base.BaseEstimator>).

## `_apply_cleaning_func(df, function_key)`

## `_apply_numeric_similarity_func(df, function_key, col1, col2, scale, offset, origin, missing_value, label)`

## `_apply_string_similarity_func(df, function_key, col1, col2)`

## `_extract_keyword_from_column(ser, keyword_list)`

Extract keywords contained in a Pandas series with a regular expression.

## `_fill_fuel_type_from_name(df, fuel_type_col, name_col)`

Impute missing fuel type data from a name column.

If a missing fuel type code is contained in the plant name, fill in the fuel type code PUDL for that record. E.g. "Washington Hydro"

## `dataframe_cleaner_factory(name_prefix, vectorizers)`

Return a configured op graph to clean an input dataframe.

## `dataframe_embedder_factory(name_prefix, vectorizers)`

Return a configured op graph to embed an input dataframe.

## `log_dataframe_embedder_config(embedder_name, vectorizers, experiment_tracker)`

Log embedder config to mlflow experiment.

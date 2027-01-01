# `pudl.metadata.helpers`

Functions for manipulating metadata constants.

## `AggregationError`

Bases: `ValueError`

Error raised by aggregation functions.

## `_build_foreign_key_tree(resources)`

Build foreign key tree.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resources` | `dict[str, dict]` | Resource descriptors by name. | *required* |

Returns:

<table>       <thead>         <tr>           <th>Type</th>           <th>Description</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#str">str</a>, <a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#tuple">tuple</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#str">str</a>, ...], <a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>]]</code>             </td>             <td>               <div class="doc-md-description">                 <p>Foreign key tree where the first key is a resource name (str), the second key is resource field names (Tuple[str, ...]), and the value describes the reference resource (dict):</p> <ul> <li><code>reference['resource']</code> (str): Reference name.</li> <li><code>reference['fields']</code> (List[str]): Reference field names.</li> </ul>               </div>             </td>           </tr>       </tbody>     </table>

## `_parse_field_names(fields)`

Parse field names.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `fields` | `list[str \| dict]` | Either field names or field descriptors with a `name` key. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[str]` | Field names. |

## `_parse_foreign_key_rule(rule, name, key)`

Parse foreign key rule from resource descriptor.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `rule` | `dict` | Foreign key rule from the resource descriptor. | *required* |
| `name` | `str` | Resource name. | *required* |
| `key` | `list[str]` | Resource primary key. | *required* |

Returns:

<table>       <thead>         <tr>           <th>Type</th>           <th>Description</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#list">list</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>]</code>             </td>             <td>               <div class="doc-md-description">                 <p>Parsed foreign key rules:</p> <ul> <li><code>fields</code> (List[str]): Local fields.</li> <li><code>reference['resource']</code> (str): Reference resource name.</li> <li><code>reference['fields']</code> (List[str]): Reference primary key fields.</li> <li><code>exclude</code> (List[str]): Names of resources to exclude, including <code>name</code>.</li> </ul>               </div>             </td>           </tr>       </tbody>     </table>

## `_traverse_foreign_key_tree(tree, name, fields)`

Traverse foreign key tree.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `tree` | `dict[str, dict[tuple[str, ...], dict]]` | Foreign key tree (see [`_build_foreign_key_tree`](<#pudl.metadata.helpers._build_foreign_key_tree>)). | *required* |
| `name` | `str` | Local resource name. | *required* |
| `fields` | `tuple[str, ...]` | Local resource fields. | *required* |

Returns:

<table>       <thead>         <tr>           <th>Type</th>           <th>Description</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#list">list</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#str">str</a>, <a class="autorefs autorefs-external" href="https://docs.python.org/3/library/typing.html#typing.Any">Any</a>]]</code>             </td>             <td>               <div class="doc-md-description">                 <p>Sequence of foreign keys starting from <code>name</code> and <code>fields</code>:</p> <ul> <li><code>fields</code> (List[str]): Local fields.</li> <li><code>reference['resource']</code> (str): Reference resource name.</li> <li><code>reference['fields']</code> (List[str]): Reference primary key fields.</li> </ul>               </div>             </td>           </tr>       </tbody>     </table>

## `as_dict(x)`

Return dictionary of values, listed by index.

## `build_foreign_keys(resources, prune=True)`

Build foreign keys for each resource.

A resource's `foreign_key_rules` (if present) determines which other resources will be assigned a foreign key (`foreign_keys`) to the reference's primary key:

- `fields` (list\[list\[str\]\]): Sets of field names for which to create a foreign key. These are assumed to match the order of the reference's primary key fields.
- `exclude` (Optional\[list\[str\]\]): Names of resources to exclude.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resources` | `dict[str, dict]` | Resource descriptors by name. | *required* |
| `prune` | `bool` | Whether to prune redundant foreign keys. | `True` |

Returns:

<table>       <thead>         <tr>           <th>Type</th>           <th>Description</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#str">str</a>, <a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#list">list</a>[<a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#dict">dict</a>]]</code>             </td>             <td>               <div class="doc-md-description">                 <p>Foreign keys for each resource (if any), by resource name.</p> <ul> <li><code>fields</code> (list[str]): Field names.</li> <li><code>reference['resource']</code> (str): Reference resource name.</li> <li><code>reference['fields']</code> (list[str]): Reference resource field names.</li> </ul>               </div>             </td>           </tr>       </tbody>     </table>

Examples:

```pycon
>>> resources = {
...     'x': {
...         'schema': {
...             'fields': ['z'],
...             'primary_key': ['z'],
...             'foreign_key_rules': {'fields': [['z']]}
...         }
...     },
...     'y': {
...         'schema': {
...             'fields': ['z', 'yy'],
...             'primary_key': ['z', 'yy'],
...             'foreign_key_rules': {'fields': [['z', 'zz']]}
...         }
...     },
...     'z': {'schema': {'fields': ['z', 'zz']}}
... }
>>> keys = build_foreign_keys(resources)
>>> keys['z']
[{'fields': ['z', 'zz'], 'reference': {'resource': 'y', 'fields': ['z', 'yy']}}]
>>> keys['y']
[{'fields': ['z'], 'reference': {'resource': 'x', 'fields': ['z']}}]
>>> keys = build_foreign_keys(resources, prune=False)
>>> keys['z'][0]
{'fields': ['z'], 'reference': {'resource': 'x', 'fields': ['z']}}
```

## `expand_periodic_column_names(names)`

Add smaller periods to a list of column names.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `names` | `Iterable[str]` | Column names. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[str]` | Column names with additional names for smaller periods. |

Examples:

```pycon
>>> expand_periodic_column_names(['id', 'report_year'])
['id', 'report_year', 'report_quarter', 'report_month', 'report_date']
```

## `format_errors(*errors, title=None, pydantic=False)`

Format multiple errors into a single error.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `errors` | `str` | Error messages. | `()` |
| `title` | `str \| None` | Title for error messages. | `None` |

Examples:

```pycon
>>> e = format_errors('worse', title='bad')
>>> print(e)
bad
* worse
>>> e = format_errors('worse', title='bad', pydantic=True)
>>> print(e)
bad
  * worse
>>> e = format_errors('bad', 'worse')
>>> print(e)
* bad
* worse
>>> e = format_errors('bad', 'worse', pydantic=True)
>>> print(e)
* bad
    * worse
```

## `groupby_aggregate(df, by, aggfuncs, raised=True, error=None)`

Aggregate dataframe and capture errors (using aggregate).

Although faster than [`groupby_apply`](<#pudl.metadata.helpers.groupby_apply>), it has some limitations:

- Raised errors cannot access the group index.
- Aggregation functions must return a scalar (must 'reduce'). This is not a limitation with [`pandas.Series.apply`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.apply.html#pandas.Series.apply>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Dataframe to aggregate. | *required* |
| `by` | `str \| list[str]` | Columns names to use to group rows (see [`pandas.DataFrame.groupby`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.groupby.html#pandas.DataFrame.groupby>)). | *required* |
| `aggfuncs` | `dict[Any, Callable]` | Aggregation functions for columns not in `by`. | *required* |
| `raised` | `bool` | Whether [`AggregationError`](<#pudl.metadata.helpers.AggregationError>) errors are raised or replaced with `np.nan` and returned in an error report. | `True` |
| `error` | `Callable \| None` | A function with signature `f(x, e) -> Any`, where `x` is the original input and `e` is the original error, used when `raised=False`. By default, the original error is returned. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame, dict[Any, Series]]` | Aggregated dataframe with `by` columns set as the index and an error report with (if `raised=False`) a [`pandas.Series`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.html#pandas.Series>) of errors (or the value returned by `error`) for each column where errors occurred. |

Examples:

```pycon
>>> df = pd.DataFrame({
...     'x': [0, 0, 1, 1],
...     'y': pd.Series([2, 2, 2, 3], dtype='Int64')
... })
>>> df.index = [0, 0, 0, 1]
>>> base = dict(df=df, by='x', aggfuncs={'y': unique})
>>> groupby_aggregate(**base)
Traceback (most recent call last):
AggregationError: Could not aggregate y: Not unique.
>>> result, report = groupby_aggregate(**base, raised=False)
>>> result
      y
x
0     2
1  <NA>
>>> report['y']
x
1    Not unique.
Name: y, dtype: object
>>> error = lambda x, e: as_dict(x)
>>> result, report = groupby_aggregate(**base, raised=False, error=error)
>>> report['y']
x
1    {0: [2], 1: [3]}
Name: y, dtype: object
```

## `groupby_apply(df, by, aggfuncs, raised=True, error=None)`

Aggregate dataframe and capture errors (using apply).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Dataframe to aggregate. | *required* |
| `by` | `str \| list[str]` | Columns names to use to group rows (see [`pandas.DataFrame.groupby`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.groupby.html#pandas.DataFrame.groupby>)). | *required* |
| `aggfuncs` | `dict[Any, Callable]` | Aggregation functions for columns not in `by`. | *required* |
| `raised` | `bool` | Whether [`AggregationError`](<#pudl.metadata.helpers.AggregationError>) errors are raised or replaced with `np.nan` and returned in an error report. | `True` |
| `error` | `Callable \| None` | A function with signature `f(x, e) -> Tuple[Any, Any]`, where `x` is the original input and `e` is the original error, used when `raised=False`. The first and second value of the returned tuple are used as the index and values, respectively, of the [`pandas.Series`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.html#pandas.Series>) returned for each column. By default, the first value is `x.name` (the values of columns `by` for that row group), and the second is the original error. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame, dict[Any, Series]]` | Aggregated dataframe with `by` columns set as the index and an error report with (if `raised=False`) a [`pandas.Series`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.html#pandas.Series>) for each column where errors occurred. |

Examples:

```pycon
>>> df = pd.DataFrame({'x': [0, 0, 1, 1], 'y': pd.Series([2, 2, 2, 3], dtype='Int64')})
>>> df.index = [0, 0, 0, 1]
>>> base = dict(df=df, by='x', aggfuncs={'y': unique})
>>> groupby_apply(**base)
Traceback (most recent call last):
AggregationError: Could not aggregate y at x = 1: Not unique.
>>> _, report = groupby_apply(**base, raised=False)
>>> report['y']
x
1    Not unique.
dtype: str
>>> error = lambda x, e: (x.name, as_dict(x))
>>> _, report = groupby_apply(**base, raised=False, error=error)
>>> report['y']
x
1    {0: [2], 1: [3]}
dtype: object
```

## `most_and_more_frequent(x, min_frequency=None)`

Return the most frequent value if more frequent than `min_frequency`.

The minimum frequency ignores null values, so for example, `1` in `[1, 1, 1, nan]` has a frequency of 1.

Raises:

| Type | Description |
| --- | --- |
| `AggregationError` | if no value is more frequent than `min_frequency`. |

## `most_frequent(x)`

Return most frequent value (or error if none exists).

## `split_period(name)`

Split the time period from a column name.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `name` | `str` | Column name. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[str, str \| None]` | Base name and time period, if any. |

Examples:

```pycon
>>> split_period('report_date')
('report', 'date')
>>> split_period('report_day')
('report_day', None)
>>> split_period('date')
('date', None)
```

## `try_aggfunc(func, raised=True, error=None)`

Wrap aggregate function in a try-except for error handling.

Parameters:

<table>       <thead>         <tr>           <th>Name</th>           <th>Type</th>           <th>Description</th>           <th>Default</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                 <code>func</code>             </td>             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable">Callable</a></code>             </td>             <td>               <div class="doc-md-description">                 <p>Aggregate function.</p>               </div>             </td>             <td>                 <em>required</em>             </td>           </tr>           <tr class="doc-section-item">             <td>                 <code>raised</code>             </td>             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/functions.html#bool">bool</a></code>             </td>             <td>               <div class="doc-md-description">                 <p>Whether <a class="autorefs autorefs-internal" href="#pudl.metadata.helpers.AggregationError"><code>AggregationError</code></a> errors are raised or returned.</p>               </div>             </td>             <td>                   <code>True</code>             </td>           </tr>           <tr class="doc-section-item">             <td>                 <code>error</code>             </td>             <td>                   <code><a class="autorefs autorefs-external" href="https://docs.python.org/3/builtins/stdtypes.html#str">str</a> | <a class="autorefs autorefs-external" href="https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable">Callable</a> | None</code>             </td>             <td>               <div class="doc-md-description">                 <p>Error value, whose type and format depends on <code>raise</code>. Below, <code>x</code> is the original input and <code>e</code> is the original error.</p> <ul> <li><code>raised=True</code>: A string with substitutions   (e.g. 'Error at {x.name}: {e}')   that replaces the arguments of the original error.   By default, the original error is raised unchanged.</li> <li><code>raised=False</code>: A function with signature <code>f(x, e)</code>   returning a value that replaces the arguments of the original error.   By default, the original error is returned unchanged.</li> </ul>               </div>             </td>             <td>                   <code>None</code>             </td>           </tr>       </tbody>     </table>

Returns:

| Type | Description |
| --- | --- |
| `Callable` | Aggregate function with custom error handling. |

Examples:

```pycon
>>> x = pd.Series([0, 0, 1, 1], index=['a', 'a', 'a', 'b'])
>>> most_frequent(x)
Traceback (most recent call last):
AggregationError: No value is most frequent.
>>> try_aggfunc(most_frequent, raised=False)(x)
AggregationError('No value is most frequent.')
>>> try_aggfunc(most_frequent, error='Bad dtype {x.dtype}')(x)
Traceback (most recent call last):
AggregationError: Bad dtype int64
>>> error = lambda x, e: as_dict(x)
>>> try_aggfunc(most_frequent, raised=False, error=error)(x)
AggregationError({'a': [0, 0, 1], 'b': [1]})
```

## `unique(x)`

Return single unique value (or error if none exists).

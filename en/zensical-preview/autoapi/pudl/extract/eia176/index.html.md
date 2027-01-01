# `pudl.extract.eia176`

Extract EIA Form 176 data from CSVs.

## `raw_eia176__all_dfs = raw_df_factory(Extractor, name='eia176')`

## `raw_eia176_assets = [raw_eia176_asset_factory(in_page=in_page, out_page=out_page) for in_page, out_page in {'company_list': None, 'continuation_text_lines': None, 'custom': 'numeric_data', 'type_of_operations_and_sector_items': 'operation_types_and_sector_items'}.items()]`

## `Extractor`

Bases: `CsvExtractor`

Extractor for EIA form 176.

### `process_raw(df, page, **partition)`

Append report year to df to distinguish data from other years.

### `source_filename(page, **partition)`

Produce the source file name as it will appear in the ZIP archive.

For this archive in particular, we control the naming of the CSV files because they are created by scraping EIA's natural gas query viewer interface. Rather than creating a file\_map.csv like the other EIA extractors, we handle the one the missing company\_list file in certain years here, returning "-1" since that mirrors the behavior of the other extractors that do rely on file\_map.csv.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `page` | `str` | the name of the "page" within the dataset to extract. For EIA-176 this is the descriptive portion of the name of one of the CSV files in the ZIP archive, e.g. "natural\_gas\_deliveries". | *required* |
| `partition` | `PartitionSelection` | a dictionary uniquely identifying a partition to extract, e.g. `{"year": "2019", "format": "by_report"}` | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `str` | Full name of the CSV file within the ZIP archive as a string. |

## `raw_eia176_asset_factory(in_page, out_page=None)`

Create raw EIA 176 asset for a specific page.

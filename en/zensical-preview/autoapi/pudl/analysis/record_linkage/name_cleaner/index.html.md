# `pudl.analysis.record_linkage.name_cleaner`

This module contains the implementation of CompanyNameCleaner class from OS-Climate's financial-entity-cleaner package.

## `CLEANING_RULES_DICT = {'remove_email': [' ', '\\S*@\\S*\\s?'], 'remove_url': [' ', 'https*\\S+'], 'remove_word_the_from_the_end': ['', '\\s+the$'], 'remove_word_the_from_the_beginning': ['', '^the\\s+'], 'remove_www_address': [' ', 'https?://[.\\w]{3,}|www.[.\\w]{3,}'], 'enforce_single_space_between_words': [' ', '\\s+'], 'replace_ampersand_in_spaces_by_AND': [' and ', '\\s+&\\s+'], 'replace_ampersand_by_AND': [' and ', '\\s*&\\s*'], 'add_space_between_ampersand': [' & ', '&'], 'add_space_before_opening_parentheses': [' (', '\\('], 'add_space_after_closing_parentheses': [') ', '\\)'], 'replace_hyphen_by_space': [' ', '\\s*-\\s*'], 'replace_underscore_by_space': [' ', '\\s*_\\s*'], 'remove_all_punctuation': [' ', '([^\\w\\s])'], 'remove_punctuation_except_dot': [' ', '([^\\w\\s.])'], 'replace_dot_with_nothing': ['', '\\.'], 'remove_mentions': [' ', '@\\S+'], 'remove_hashtags': [' ', '#\\S+'], 'remove_numbers': [' ', '\\w*\\d+\\w*'], 'remove_text_punctuation': ['', '\\;|\\:|\\,|\\.|\\?|\\!|"|\\\''], 'remove_text_punctuation_except_dot': ['', '\\;|\\:|\\,|\\?|\\!|"\\\''], 'remove_math_symbols': [' ', '\\+|\\-|\\*|\\>|\\<|\\=|\\%'], 'remove_math_symbols_except_dash': [' ', '\\+|\\*|\\>|\\<|\\=|\\%'], 'remove_parentheses': ['', '\\(|\\)'], 'remove_brackets': ['', '\\[|\\]'], 'remove_curly_brackets': ['', '\\{|\\}'], 'remove_single_quote_next_character': [' ', "'\\w+"], 'remove_single_quote': [' ', "'"], 'remove_double_quote': [' ', '"'], 'remove_words_in_parentheses': [' ', '\\([^()]*\\)'], 'remove_words_between_slashes': [' ', '/.*?/'], 'repeat_remove_words_in_parentheses': [' ', 'remove_words_in_parentheses']}`

## `DEFAULT_CLEANING_RULES_LIST = ['remove_word_the_from_the_end', 'remove_word_the_from_the_beginning', 'replace_ampersand_by_AND', 'replace_hyphen_by_space', 'replace_underscore_by_space', 'remove_all_punctuation', 'remove_numbers', 'remove_math_symbols', 'remove_words_in_parentheses', 'remove_parentheses', 'remove_brackets', 'remove_curly_brackets', 'enforce_single_space_between_words']`

## `NAME_JSON_ENTRY_LEGAL_TERMS = 'legal_forms'`

## `NAME_LEGAL_TERMS_DICT_FILE = 'us_legal_forms.json'`

## `logger = get_logger(__name__)`

## `CompanyNameCleaner`

Bases: `BaseModel`

Class to normalize/clean up text based company names.

### `cleaning_rules_list = DEFAULT_CLEANING_RULES_LIST`

A list of cleaning rules that the CompanyNameCleaner should apply.

Will be validated to ensure rules comply to allowed cleaning functions.

### `handle_legal_terms = HandleLegalTerms.NORMALIZE`

A flag to indicate how to habndle legal terms.

Options are to remove, normalize, or keep them as is.

### `legal_term_location = LegalTermLocation.AT_THE_END`

Indicates where in the string legal terms are found.

### `legal_terms_dict = Field(default_factory=_get_legal_terms_dict)`

### `output_lettercase = Lettercase.LOWER`

Define the letter case of the cleaning output.

### `place_word_the_at_beginning = False`

A flag to indicate whether to move 'the' to the start of a string.

If True, then if the word 'the' appears at the end of a string, remove it and place 'the' at the beginning of the string.

### `remove_accents = False`

Flag to indicate whether to remove accents from strings.

If True, replace letters with accents with non-accented ones.

### `remove_unicode = False`

Define if unicode characters should be removed from text's name.

This cleaning rule is treated separated from the regex rules because it depends on the language of the text's name. For instance, Russian or Japanese text's may contain unicode characters, while Portuguese and French companies may not.

### `_apply_cleaning_rules(col)`

Apply the cleaning rules from the dictionary of regex rules.

### `_apply_normalization_of_legal_terms(col)`

Apply the normalization of legal terms according to dictionary of regex rules.

### `_apply_regex_rules(col, dict_regex_rules)`

Applies several cleaning rules based on a custom dictionary.

The dictionary must contain cleaning rules written in regex format.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `col` | `Series` | The column that needs to be cleaned. | *required* |
| `dict_regex_rules` | `dict[str, list[str]]` | a dictionary of cleaning rules written in regex with the format \[rule name\] : \['replacement', 'regex rule'\] | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | The modified/cleaned column. |

### `_apply_removal_of_legal_terms(col)`

Remove legal terms from a string.

### `_move_the_to_beginning(col)`

### `_remove_unicode_chars(col)`

Removes unicode characters that are unreadable in ASCII format.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `col` | `Series` | series containing unicode characters. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | the corresponding input series without unicode characters. |

### `_validate_cleaning_rules()`

### `clean_dataframe(df)`

Clean up the text names in each column of a dataframe.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | the input dataframe, whose columns contain the names to be cleaned. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe with the same index and columns, containing the cleaned names. |

### `clean_series(col)`

Clean names and normalize legal terms.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `col` | `Series` | the column that is to be cleaned | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | A the clean version of the column. |

## `HandleLegalTerms`

Bases: `Enum`

Whether to leave, remove, or normalize legal terms.

### `LEAVE_AS_IS = 1`

### `NORMALIZE = 3`

### `REMOVE = 2`

## `LegalTermLocation`

Bases: `Enum`

The location of the legal terms within the name string.

### `ANYWHERE = 2`

### `AT_THE_END = 1`

## `Lettercase`

Bases: `Enum`

Allowed cases for output strings.

### `LOWER = 1`

### `TITLE = 2`

### `UPPER = 3`

## `_get_legal_terms_dict()`

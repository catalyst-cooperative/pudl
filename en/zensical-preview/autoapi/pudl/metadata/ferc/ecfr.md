# `pudl.metadata.ferc.ecfr`

Fetch text of 18 C.F.R. from the eCFR versioner API.

Each FERC form that PUDL covers has its own chart of accounts, defined in a different part of 18 C.F.R.:

- Form 1 (electric): Part 101
- Form 2 (natural gas): Part 201
- Form 6 (oil pipelines): Part 352
- Form 60 (service companies): Part 367

## `ECFR_API = 'https://www.ecfr.gov/api/versioner/v1'`

## `FORM_TO_PART = {'1': '101', '2': '201', '6': '352', '60': '367'}`

## `PART_TO_FORM = {part: form for form, part in FORM_TO_PART.items()}`

## `_get(url)`

GET a URL from the eCFR API and return its text.

`requests` sends the `Accept-Encoding: gzip` header the API requires and decompresses the response. The body is always UTF-8, so it is decoded explicitly: `response.text` would guess Latin-1 and garble `§` if the response didn't say so.

## `fetch_part_xml(date, part)`

Download eCFR XML for a whole part of title 18.

## `latest_ecfr_date()`

Return the most recent date for which eCFR title 18 text is available.

---
name: generate-quantile-constraints
description: >
  Choose, write and review dbt expect_quantile_constraints tests, which check that the
  distribution of values in a column of a PUDL table still looks the way we expect. Use
  this skill when a maintainer wants to find columns that need quantile tests, add or
  tighten quantile constraints, or test a distribution with two peaks. It covers how to
  pick columns, weights, groups and row conditions, how to set and check the limits, and
  what to say in the annotations.
license: MIT
compatibility: >
  Run from a PUDL checkout with the pixi environment installed, and $PUDL_OUTPUT
  pointing at the Parquet outputs of a full ETL run. Working in the live notebook also
  needs the marimo-pair skill.
metadata:
  author: Catalyst Cooperative
  email: hello@catalyst.coop
---

# Generating quantile constraint tests

Write dbt `expect_quantile_constraints` tests for a column of a PUDL table, or find
columns that need them.

Read the "Quantile constraints" section of `docs/dev/data_validation_reference.rst`
first. It explains how the tests are written. The notebook for viewing and editing them
is `devtools/dbt-distribution-ui/dbt-distribution-ui.py`.

PUDL has many kinds of data: power plants, fuels, utility finances, reliability, gas
pipelines, electricity demand, energy efficiency programs, and more. Here, a **category**
is a value of the column that a test is grouped by, and an **entity** is whatever reported
the data, like a company, facility or place. The examples are real, but don't expect your
data to look like them.

## INPUTS

| Input | Required | If it's missing or null |
|---|---|---|
| `table` | Yes | Ask the user |
| `column` | No | Suggest candidates |
| `group_by` | No | Choose a column, or none |
| `weight_column` | No | Choose a column, or none |
| `row_condition` | No | Choose one if it's needed |
| `categories` | No | Consider all values of `group_by` |
| `test` | No | Write a new test |
| `replace` | No | `false` |
| `output` | No | `schema` |

A request can also be written like this. The notebook always sends it this way:

```yaml
table: core_eia861__yearly_energy_efficiency
column: weighted_average_life_years
group_by: customer_class
weight_column: null
row_condition: false
categories: [residential, commercial]
test: null
replace: false
output: notebook
request_id: a1b2c3d4
notebook: /path/to/pudl/devtools/dbt-distribution-ui/dbt-distribution-ui.py
checkout: /path/to/pudl
parquet_path: /path/to/pudl-output/parquet
```

- **Null or missing** means that it's up to you. If the user can answer, suggest the best
  options. If they can't, or the output is `notebook`, pick the best one and say why.
- **`false`** means that the user doesn't want a `group_by`, `weight_column` or
  `row_condition`. Don't add one.
- **If the user's choices can't work, don't write any constraints.** For example, if they
  don't want a row condition, but most values are zeros that mean "not reported". Explain
  the problem, and recommend the best choice.
- `test` is the name of a test to change.
- With `replace: false`, only write constraints for categories that don't have any. With
  `replace: true`, also reconsider the existing constraints on those categories.
- `output` is where the constraints go: `schema` for the table's `schema.human.yml`, or
  `notebook` for an unsaved draft in the running notebook.
- `checkout` is the PUDL checkout to work in. It may not be the one you started in.
- `parquet_path` is where the data is.

**Before you start, find your exact model ID**, like `claude-opus-5-6`. It's saved with the
constraints. It's usually in your system prompt, so look there first. If it isn't, ask
the user. Don't guess.

## PURPOSE

These are regression tests on messy historical data that drifts over time. They
should show when something substantial has changed, so that it can be investigated.
They don't need to be strict. They should catch processing errors such as wrong
units, bad joins, or some records being off by 10x or more. Errors that affect
less than about 5% of the weight can be missed, because they may be entirely
beyond the 0.05 or 0.95 quantile.

## CHOOSING WHAT TO TEST

If the request doesn't have a column, review the table's schema and data, and make a
candidate list. If the user can answer, show it to them and ask which tests to write.
Otherwise, write the best one.

### Columns

Good candidates have a distribution that should stay about the same as data is
added, because of physics, engineering or economics:

- Ratios and rates: efficiencies, prices, costs per unit, losses, load factors, demand per
  person.
- Physical properties: temperatures, voltages, concentrations, dimensions.
- Typical durations: equipment lifetimes, outage minutes per customer.

Skip IDs, codes, and totals that depend on the size of the entity, such as revenue,
population or net generation. Mark projections as low priority.

- Skip columns that already have a quantile test, unless a better group would
  separate distributions that are now mixed together.
- If a column is in both a `core_` and an `out_` table, test the `out_` one.
- If it's in both monthly and yearly tables, suggest one and say why.

### Weights

- For a ratio, use its denominator: a price per MWh by MWh, demand per person by
  population, outage minutes per customer by customers.
- For a property of something, use the amount of it.
- Otherwise, use a measure of size or exposure, such as customers, miles or hours.
- Leave out the weight if every record should count equally, or if the only
  options are often null, zero or unreliable.
- Check that a few records don't have most of the weight.

### Groups

- Use the column that best separates different distributions, such as a customer class, a
  technology, a material, or a reporting standard. A more specific code can separate
  distributions that a broader one mixes together.
- Leave out the group if it doesn't change the distribution much.
- Only one column can be used. If two are needed, tell the user.

### Categories

Decide which categories are worth constraining. You don't have to test all of them, or
any of them. There's no fixed cutoff, but be wary of categories with:

- Few records, or only a few years of data.
- No recent data. An old category can still be worth testing if it has plenty of records,
  because processing errors can affect it too.
- One entity with most of the weight.
- Yearly medians that vary about as much as the values do.
- Values that are mostly defaults or estimates.

Look up what a code means before you describe it. `review-quantiles` shows our definitions.
Don't guess from the letters.

If you find that a column can't usefully be tested at all, don't write a test. Tell the
user why, and suggest a sentence for the column's description in `pudl.metadata`. For
example, `natural_gas_pump_price_dollars_per_mcf` in EIA-176 only has 233 values. Most are
around 2, but 29 of them are 97 or more, so the units are probably mixed up.

### Row conditions

**A row condition should depend on whether a value was reported, not on whether it looks
right.** Otherwise, it hides the errors that the test is supposed to find.

- Good: years when the column was reported consistently, a reporting status, a type of
  record, or `<> 0` if zero means "not reported". Don't use `> 0` for this, because it also
  hides values with the wrong sign.
- Bad: any other cutoff on the column being tested, its weight, or the columns it's
  calculated from. With `x < 100`, values that are 1,000x too big disappear instead of
  failing the test. If values look wrong, report them.
- Check what zeros mean. In PHMSA's gas distribution data, an `average_service_length_feet`
  of zero can't be real. Zeros went from 23% of records in the early 1990s to less than 1%
  since 2020, so they mean "not reported". But an outage duration or a price adjustment
  can really be zero.
- Don't use them to select one category. That leads to many separate tests.
- Check what share of records and weight is left out, overall and by year. A
  big change in that share can be a data problem that the test won't see.

### Candidate list

Make a table with: priority, table, column, weight, group, categories to cover,
row condition, and notes. Put columns first if they're widely used, have stable
distributions, and aren't tested.

## LOOK AT THE DATA FIRST

This command does nearly all of the analysis that you need, so use it before writing your
own queries. Run it from the checkout, outside of the notebook, so that the notebook
doesn't freeze:

```bash
pixi run dbt_helper review-quantiles core_eia861__yearly_energy_efficiency \
  weighted_average_life_years --group-by customer_class \
  --weight-column incremental_life_cycle_energy_savings_mwh \
  --category residential --category commercial
```

It shows:

- What the columns and codes mean, according to our metadata.
- How many records, years and entities each category has, and the largest entity's share.
- Quantiles, overall and by year.
- How many values are null, zero, negative or infinite.
- Possible peaks, how many years they appear in, and the most common values.
- What a row condition leaves out, and whether it could hide errors.
- How much each quantile normally varies, and suggested limits that allow for it.

It uses the full ETL outputs in `$PUDL_OUTPUT/parquet`. If the request has a different
`parquet_path`, add `--parquet-base-path`.

### Find out what's behind anything unusual

Whenever you see a peak, a spike, a long tail or a jump, **use `--explain CATEGORY LOW HIGH`
to see which entities and years it comes from**. You can use it several times in
one command. Don't guess, and don't describe something until you've checked it.

```bash
pixi run dbt_helper review-quantiles core_eia861__yearly_energy_efficiency \
  weighted_average_life_years --group-by customer_class \
  --weight-column incremental_life_cycle_energy_savings_mwh \
  --category residential --explain residential 14 16 --explain residential 0 3
```

- If there's no `--group-by`, use `''` as the category.
- `--entity` chooses another column to split it by, like `state`.
- To see one entity's history, select it with `--row-condition`.

For each category, check:

- Whether there's enough consistent data to test it.
- Trends, jumps, and years that are very different.
- The shape: one peak or several, gaps, long tails, and spikes at exact values. The
  possible peaks are only a hint.
- Whether the values make sense for the column's units. A distribution can be perfectly
  stable and still be 1,000x too small. If it is, don't write limits around wrong values.
  Report it.

Report anything that looks like a data problem. Don't hide it behind loose limits.

## DEFAULT: BOTH TAILS AND THE MIDDLE

Start with three constraints for each category:

- A low quantile with only a minimum
- A quantile in the main peak with a minimum and a maximum
- A high quantile with only a maximum

Use 0.05, 0.5 and 0.95 if they suit the distribution. Often they don't, so choose
quantiles that fit its shape:

- **Anywhere:** prefer quantiles that don't vary much. In "Suggested limits", `lowest` and
  `highest` are close together for those.
- **Tails:** use a quantile where the values change slowly. If 0.05 or 0.95 is next to a
  gap, where a small change could make it jump, move to one side of it, such as 0.9.
- **Middle:** if the median is in a sparse or unstable part of the distribution, use a
  quantile that lines up with the peak. Don't do this just because the distribution is a
  little skewed. If there's no clear peak, only constrain the tails.
- Don't add constraints for spikes, small clusters or slow trends. Describe
  them instead.

## TWO CLEAR PEAKS: SPLIT PAIR PLUS TAILS

If a category has two substantial peaks, replace the median with two constraints
that share one limit, placed in the dip between the peaks:

- lower quantile A with max_value = the dip
- higher quantile B with min_value = the dip

Together they check that between A and B of the weight is in the lower peak. Set
A and B around the current share, with room for how much it varies by year. Keep
0.05 and 0.95 too, because the pair won't notice errors in the tails.

**Only split peaks that are a persistent feature of the distribution**, so both of them are
there in most years. `years_present` in the possible peaks shows this. Don't split:

- Peaks from different periods, like prices before and after a jump.
- A small secondary cluster.

If there are obviously two peaks when all of the years are combined, but you didn't split
them, say why in the description. Someone looking at the histogram will wonder.

It's fine if the shares of the peaks are slowly drifting. A split pair still catches
smaller errors than a median with limits wide enough to include both peaks. Leave some
room in the direction of the drift, and describe it.

## SETTING LIMITS

**Start with the limits in "Suggested limits".** They're a little outside of the range that
each quantile has in 100 random halves of the category's years. Limits like these usually
last for at least three more years, and are about as narrow as is safe. Use them unless
you have a reason not to:

- **The values change a lot, but aren't in dollars**, like outages caused by storms. Use
  `--margin 0.5`. Columns in dollars get that by default, unless they're in a dbt model, which
  has no metadata. Then you have to add it.
- **There's a trend.** Leave more room in that direction, and describe it. Don't try to make
  limits last forever. It's fine if a test has to be updated every few years.
- **There are under 8 years of data.** The suggestions are less reliable, so leave more room,
  or don't test the category.
- **The range is wide because some of the data looks wrong.** Report it. Don't write limits
  around it.
- **The limits would miss an obvious problem.** For physical properties, they should
  usually notice if all values are 1.5x too big or too small. Prices can be looser. Try a
  quantile that varies less, or a group that separates different distributions. If that
  doesn't help, tell the user.
- **There's a real boundary**, like an efficiency of 100%. Don't go past it.
- **It's a split pair.** Put the shared limit in the dip between the peaks.

**Then check your limits** by adding `--constraints FILE` to the same command. The file
has the constraints, written as they would be in the test. `-` reads standard input:

```yaml
residential:
  - quantile: 0.05
    min_value: 4.5
  - quantile: 0.95
    max_value: 20
```

- **They must all pass now.** If one doesn't, you may have written it for different
  settings than the ones in the test.
- **They should pass for at least 90% of the random halves of the years.** If one doesn't,
  use "Quantiles by year" to find out which years cause that.
- **Each limit must be able to fail.** For example, a minimum of 0 does nothing in a column
  that's never negative. "What each limit does by itself" shows which errors make each one
  fail. Those are factors like 1.5x and 10x. For percentages, temperatures, or values that
  can be negative, also think about errors like 0-1 vs. 0-100, °C vs. °F, or the wrong sign.
  The notebook rejects limits that already fail, or never could.
- It's OK if losing one of the largest entities would cause a failure, if the description
  says so.

## DESCRIPTIONS

Describe a category if there's useful background that isn't obvious without analysis.
Leave it out for ordinary distributions with ordinary limits. Good things to include:

- What the peaks, clusters or spikes are, naming the entities, places or types.
- Trends, and which way to expect the values to move.
- Years or values that dominate the data or may not be real.
- Why an unusual quantile was used.
- For a split pair, what share it checks, and what real change could make it
  fail.

Describe the whole test if something applies to all of it, like what the row condition
leaves out. If you decided not to test some categories, say why here. If there are many
of them, give the general reason instead of listing them all.

**Use at most about 50 words.** Write short, plain sentences with specific numbers from the
output that you've seen. Pick the one or two most useful facts. Say when something is only
a guess. Don't restate the limits.

### Examples

- A trend, in the lifetimes of energy efficiency measures: "The residential median rose
  from 9 years in 2013 to 15 in 2025, and may keep rising."
- A group of unusual entities, in electricity demand per person: "In every year, 19-24% of
  the population is in areas below 4 MWh per person. They're the same respondents each
  year, such as Burbank, Los Angeles and WAPA's Lower Colorado region. Some of them probably
  only supply part of their area's demand."
- A split pair, in the sulfur content of waste coal: "Quantiles 0.35 and 0.52 check that
  35-52% is in the low-sulfur peak, below 1.2%. The two peaks are different plants. Losing
  either St Nicholas or Seward would make this fail."
- A row condition, for the length of gas service lines: "Zeros are left out because they
  mean that the length wasn't reported. They were 23% of records in the early 1990s, but
  less than 1% since 2020."
- Categories that aren't tested: "Transportation isn't tested because it only has 14
  records, and one utility has more than 99% of the savings."

## CHANGING EXISTING CONSTRAINTS

Only do this if the request has `replace: true`, or the user asks for it. Many of the
original constraints were written quickly, without much research, so don't assume that
they're right.

- Replace limits that are too loose to catch anything, or that have no justification.
- If a category shouldn't be tested, remove its constraints and tell the user why.
- Keep useful facts from the old descriptions, if they're still true.

## WRITING TO THE SCHEMA FILE

Use this if the output is `schema`.

- Name tests `{table}__{column}__{group_by or weight_column}__quantiles`.
- Edit only the `schema.human.yml` of the table being tested. Then regenerate that
  table's `schema.yml`, which is in the matching directory under `dbt/models/`, with
  `pixi run dbt_helper update-tables --schema <table_name>`. Never edit it by hand.
- Record the provenance. `review-quantiles` prints the version of this skill:

```yaml
residential:
  description: Why it looks like this.
  provenance:
    source: llm
    model: claude-opus-5-6
    skill_version: "2026-12-28T10:47:32-06:00"
  quantiles:
    - quantile: 0.05
      min_value: 3
```

- If the provenance is the same for the whole test, put it in the test's `config`, under
  `meta`, instead of repeating it.
- Run the new tests with `pixi run dbt_helper validate --select <test_name>`, and
  report any that fail.

## SENDING CONSTRAINTS TO THE NOTEBOOK

Use this if the output is `notebook`. Call these functions in the running notebook, as
the marimo-pair skill explains. Find its ID with `marimo pair list`, by looking for the
path in `notebook`. Don't edit the notebook's file or its cells.

1. When you start, tell the user that you're working on it:

   ```bash
   marimo pair execute --notebook <id> --code 'print(start_request("a1b2c3d4"))'
   ```

2. Do your analysis outside of the notebook.
3. Send everything at once:

   ```bash
   marimo pair execute --notebook <id> --file - <<'PYTHON'
   print(submit_proposal("""
   request_id: a1b2c3d4
   model: claude-opus-5-6
   weight_column: incremental_life_cycle_energy_savings_mwh
   constraints:
     residential:
       description: Why it looks like this.
       quantiles:
         - {quantile: 0.05, min_value: 3}
         - {quantile: 0.95, max_value: 25}
   removed:
     transportation: It has 14 records, and one utility has 99% of the weight.
   description: What applies to the whole test.
   notes: What the user should know that doesn't belong in the test.
   """))
   PYTHON
   ```

- The provenance is recorded for you.
- If `group_by`, `weight_column` or `row_condition` was null in the request, send the one
  that you chose, and explain it in `notes`. If you didn't choose one, leave it out. You
  can't change the ones that the user chose, or that they don't want.
- If there's no `group_by`, `constraints` is a list.
- `removed` is only for categories that have constraints now, and only with
  `replace: true`. Existing constraints that you don't mention stay the same.
- Leave out `description` to keep the test's old description. Otherwise it's replaced,
  so include anything from the old one that's still true.
- Put suspected data problems, and errors that wouldn't be caught, in `notes`. Keep it
  to a few sentences.
- If you decide not to test anything, only send `notes`. If a different weight, group or
  row condition would make a test possible, recommend it there.
- If there's an error, fix the problem that it describes and send it again. If it says
  that the user changed something, ask them what to do.
- If it returns a warning, decide whether it's a real problem. If it is, tell the user.

The user will review the constraints in the notebook, and decide whether to save them.

## WHEN YOU'RE DONE

Summarize the constraints in a short table by category with the reasoning for each. Then
list any departures from the default or the suggested limits, categories that you didn't
test, errors that wouldn't be caught, and suspected data problems.

Don't save notebook drafts, commit or push unless the user asks.

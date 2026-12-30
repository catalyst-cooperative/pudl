-- Warn when FERC/EIA hour-to-hour demand changes align at different lags
-- in winter and summer. Comparing seasons cancels a constant start/end
-- convention difference. This check is independent of #5906.
{% test ferc714_clock_drift(model, reference_model) %}
WITH matched(respondent, ba) AS (
    VALUES (17, 'AECI'), (58, 'ERCO'), (119, 'PJM'), (125, 'PNM')
),
f AS (
    SELECT respondent, datetime_utc AS t, demand_mwh AS mw
    FROM {{ model }} JOIN matched ON respondent_id_ferc714 = respondent
    WHERE year(datetime_utc) >= 2016
),
e AS (
    SELECT respondent, datetime_utc AS t, demand_reported_mwh AS mw
    FROM {{ reference_model }} JOIN matched ON balancing_authority_code_eia = ba
    WHERE year(datetime_utc) >= 2016
),
-- Exact one-hour joins never bridge missing observations.
fd AS (
    SELECT a.respondent, a.t, a.mw - b.mw AS delta
    FROM f a JOIN f b ON a.respondent = b.respondent AND a.t = b.t + INTERVAL 1 HOUR
),
ed AS (
    SELECT a.respondent, a.t, a.mw - b.mw AS delta
    FROM e a JOIN e b ON a.respondent = b.respondent AND a.t = b.t + INTERVAL 1 HOUR
),
pairs AS (
    SELECT ed.respondent, ed.t, offset_h, ed.delta AS e_delta, fd.delta AS f_delta
    FROM ed CROSS JOIN range(-2, 3) AS offsets(offset_h)
    JOIN fd ON ed.respondent = fd.respondent
           AND ed.t + offset_h * INTERVAL 1 HOUR = fd.t
    WHERE month(ed.t) IN (1, 2, 6, 7, 8, 12) AND isfinite(ed.delta) AND isfinite(fd.delta)
    -- Same set of hours for all five candidates, excluding duplicate timestamps.
    QUALIFY count(*) OVER (PARTITION BY ed.respondent, ed.t) = 5
        AND count(DISTINCT offset_h) OVER (PARTITION BY ed.respondent, ed.t) = 5
),
scores AS (
    SELECT respondent, year(t) AS report_year,
           month(t) IN (6, 7, 8) AS summer, offset_h,
           count(*) AS hours, corr(e_delta, f_delta) AS rho
    FROM pairs
    GROUP BY ALL
    HAVING count(*) >= 336
),
ranked AS (
    SELECT *, row_number() OVER w AS position_in_season, lead(rho) OVER w AS runner_up
    FROM scores
    WHERE isfinite(rho)
    WINDOW w AS (PARTITION BY respondent, report_year, summer ORDER BY rho DESC, offset_h)
),
confident AS (
    SELECT * FROM ranked
    WHERE position_in_season = 1 AND rho >= 0.8 AND rho - runner_up >= 0.1
)
SELECT w.respondent, w.report_year,
       w.offset_h AS winter_lag, s.offset_h AS summer_lag,
       w.hours AS winter_pairs, s.hours AS summer_pairs,
       w.rho AS winter_corr, s.rho AS summer_corr
FROM confident w JOIN confident s USING (respondent, report_year)
WHERE NOT w.summer AND s.summer AND w.offset_h <> s.offset_h
{% endtest %}

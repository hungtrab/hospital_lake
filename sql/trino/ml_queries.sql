-- 1. Model quality per split (test is the held-out evaluation set).
SELECT split, count(*) AS encounters,
       round(sqrt(avg(power(predicted_length_of_stay_hours - actual_length_of_stay_hours, 2))), 2) AS rmse_hours,
       round(avg(abs(predicted_length_of_stay_hours - actual_length_of_stay_hours)), 2) AS mae_hours
FROM iceberg.gold.length_of_stay_predictions
WHERE split IN ('train', 'test')
GROUP BY split ORDER BY split;

-- 2. Predicted vs actual average length of stay by department (test split).
SELECT department, count(*) AS encounters,
       round(avg(actual_length_of_stay_hours), 1) AS actual_avg_hours,
       round(avg(predicted_length_of_stay_hours), 1) AS predicted_avg_hours
FROM iceberg.gold.length_of_stay_predictions
WHERE split = 'test'
GROUP BY department ORDER BY department;

-- 3. Expected stay for encounters that are still admitted. No GROUP BY, so it
-- returns one row (count 0) even when no encounter is open.
SELECT count(*) AS admitted_encounters,
       round(avg(predicted_length_of_stay_hours), 1) AS predicted_avg_hours,
       max(model_run_id) AS model_run_id
FROM iceberg.gold.length_of_stay_predictions
WHERE split = 'admitted';



--1.ROW NUMBER()
WITH deduped_restaurants AS (
SELECT 
c.city,
r.restaurant_name,
f.rating,
f.votes,
ROW_NUMBER() OVER (
PARTITION BY c.city, r.restaurant_name 
ORDER BY f.votes DESC, f.rating DESC
) AS rn
FROM workspace.zomato_db.fact_zomato_metrics f
INNER JOIN workspace.zomato_db.dim_city c 
ON f.city_id = c.city_id
INNER JOIN workspace.zomato_db.dim_restaurant r 
ON f.restaurant_id = r.restaurant_id
)
SELECT city, restaurant_name, rating, votes
FROM deduped_restaurants
WHERE rn = 1
ORDER BY votes DESC
LIMIT 15;

--USING LAG()

SELECT 
city,
total_restaurants,
LAG(total_restaurants, 1, 0) OVER (ORDER BY total_restaurants DESC) AS prev_city_restaurants,
total_restaurants - LAG(total_restaurants, 1, 0) OVER (ORDER BY total_restaurants DESC) AS diff_from_prev
FROM workspace.zomato_db.gold_city_summary
ORDER BY total_restaurants DESC
LIMIT 10;

--3.AVG_COST_TWO

WITH city_benchmarks AS (
SELECT 
city,
total_restaurants,
ROUND(avg_cost_for_two, 0) AS city_avg_cost,
ROUND(AVG(avg_cost_for_two) OVER (), 0) AS overall_avg_cost
FROM workspace.zomato_db.gold_city_summary
)
SELECT 
city,
total_restaurants,
city_avg_cost,
overall_avg_cost,
city_avg_cost - overall_avg_cost AS premium_above_avg
FROM city_benchmarks
WHERE city_avg_cost > overall_avg_cost
ORDER BY premium_above_avg DESC;
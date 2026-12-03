select * from workspace.zomato_db.gold_city_summary;

--1. DENSE_RANK ()
WITH ranked_restaurants AS (
SELECT 
c.city,
r.restaurant_name,
f.rating,
f.votes,
DENSE_RANK() OVER (
PARTITION BY c.city 
ORDER BY f.rating DESC, f.votes DESC
) AS city_rank
FROM workspace.zomato_db.fact_zomato_metrics f
INNER JOIN workspace.zomato_db.dim_city c 
ON f.city_id = c.city_id
INNER JOIN workspace.zomato_db.dim_restaurant r 
ON f.restaurant_id = r.restaurant_id
)
SELECT city, restaurant_name, rating, votes, city_rank
FROM ranked_restaurants
WHERE city_rank <= 3
ORDER BY city ASC, city_rank ASC;


--2.STAR SCHEMA Top Rated Resrtaurants

SELECT 
c.city,
r.restaurant_name,
f.rating,
f.votes,
f.cost_for_two
FROM workspace.zomato_db.fact_zomato_metrics f
INNER JOIN workspace.zomato_db.dim_city c 
ON f.city_id = c.city_id
INNER JOIN workspace.zomato_db.dim_restaurant r 
ON f.restaurant_id = r.restaurant_id
WHERE f.rating >= 4.5
ORDER BY f.rating DESC, f.votes DESC
LIMIT 20;


--3.CITY MARKET SHARE %(SUM() OVER )


SELECT 
city,
total_restaurants,
avg_rating,
ROUND(total_restaurants * 100.0 / SUM(total_restaurants) OVER (), 2) AS market_share_pct
FROM workspace.zomato_db.gold_city_summary
ORDER BY total_restaurants DESC
LIMIT 10;


--4.PRICE TIER (CASE WHEN )

SELECT 
CASE 
WHEN cost_for_two < 400 THEN 'Budget (< 400)'
WHEN cost_for_two BETWEEN 400 AND 1000 THEN 'Mid-Range (400-1000)'
ELSE 'Premium (> 1000)'
END AS price_tier,
COUNT(*) AS restaurant_count,
ROUND(AVG(rating), 2) AS avg_rating,
SUM(votes) AS total_votes
FROM workspace.zomato_db.fact_zomato_metrics
GROUP BY 1
ORDER BY restaurant_count DESC;
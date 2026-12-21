CREATE OR REFRESH STREAMING TABLE uber.silver.silver_obt
AS 
    
SELECT
    
    stg_rides.*,
    
    map_vehicle_makes.vehicle_make,
    
    map_vehicle_types.vehicle_type, map_vehicle_types.description, map_vehicle_types.base_rate, map_vehicle_types.per_mile, map_vehicle_types.per_minute,
    
    map_payment_methods.payment_method, map_payment_methods.is_card, map_payment_methods.requires_auth
    
FROM
    
    
    STREAM  (uber.silver.stg_rides)
    WATERMARK booking_timestamp DELAY OF INTERVAL 100 SECONDS stg_rides
    
    
    
    LEFT JOIN uber.bronze.map_vehicle_makes map_vehicle_makes ON stg_rides.vehicle_make_id = map_vehicle_makes.vehicle_make_id
    
    
    
    LEFT JOIN uber.bronze.map_vehicle_types map_vehicle_types ON stg_rides.vehicle_type_id = map_vehicle_types.vehicle_type_id
    
    LEFT JOIN uber.bronze.map_payment_methods map_payment_methods ON stg_rides.payment_method_id = map_payment_methods.payment_method_id
    
    
    
    
from pyspark import pipelines as dp

#dim passenger

@dp.view
def dim_passenger_view():
    df = spark.readStream.table('uber.silver.silver_obt')
    df = df.select('passenger_id', 'passenger_name', 'passenger_email', 'passenger_phone')
    df = df.dropDuplicates(subset = ['passenger_id'])
    return df
  



dp.create_streaming_table('uber.gold.dim_passenger')
dp.create_auto_cdc_flow(
    target = 'uber.gold.dim_passenger',
    source = 'dim_passenger_view',
    keys  = ['passenger_id'],
    sequence_by = 'passenger_id',
    stored_as_scd_type = 1,
)



#dim driver
@dp.view
def dim_driver_view():
    df = spark.readStream.table('uber.silver.silver_obt')
    df = df.select('driver_id', 'driver_name', 'driver_rating', 'driver_phone', 'driver_license')
    df = df.dropDuplicates(subset = ['driver_id'])
    return df

dp.create_streaming_table('uber.gold.dim_driver')
dp.create_auto_cdc_flow(
    target = 'uber.gold.dim_driver',
    source = 'dim_driver_view',
    keys  = ['driver_id'],
    sequence_by = 'driver_id',
    stored_as_scd_type = 1,
)




# dim vehcile
@dp.view
def dim_vehcile_view():
    df = spark.readStream.table('uber.silver.silver_obt')
    df = df.select('vehicle_id', 'vehicle_model', 'vehicle_color', 'license_plate', 'vehicle_make', 'vehicle_type')
    df = df.dropDuplicates(subset = ['vehicle_id'])
    return df

dp.create_streaming_table('uber.gold.dim_vehcile')
dp.create_auto_cdc_flow(
    target = 'uber.gold.dim_vehcile',
    source = 'dim_vehcile_view',
    keys  = ['vehicle_id'],
    sequence_by = 'vehicle_id',
    stored_as_scd_type = 1,
)



# dim payments
@dp.view
def dim_payments_view():
    df = spark.readStream.table('uber.silver.silver_obt')
    df = df.select('payment_method_id', 'payment_method', 'is_card', 'requires_auth')
    df = df.dropDuplicates(subset = ['payment_method_id'])
    return df

dp.create_streaming_table('uber.gold.dim_payment')
dp.create_auto_cdc_flow(
    target = 'uber.gold.dim_payment',
    source = 'dim_payments_view',
    keys  = ['payment_method_id'],
    sequence_by = 'payment_method_id',
    stored_as_scd_type = 1,
)



# dim booking
@dp.view
def dim_booking_view():
    df = spark.readStream.table('uber.silver.silver_obt')
    df = df.select(
    'ride_id',
    'confirmation_number',
    'ride_status_id',
    'booking_timestamp',
    'dropoff_timestamp',
    'dropoff_location_id',
    'dropoff_address',
    'dropoff_city_id',
    'cancellation_reason_id'
)
    df = df.dropDuplicates(subset = ['ride_id'])
    return df

dp.create_streaming_table('uber.gold.dim_booking')
dp.create_auto_cdc_flow(
    target = 'uber.gold.dim_booking',
    source = 'dim_booking_view',
    keys  = ['ride_id'],
    sequence_by = 'ride_id',
    stored_as_scd_type = 1,
)



# dim pickup
@dp.view
def dim_pickup_view():
    df = spark.readStream.table('uber.silver.silver_obt')
    df = df.select(
    'pickup_city_id',
    'pickup_location_id',
    'pickup_address',
    'pickup_latitude',
    'pickup_longitude'
)
    df = df.dropDuplicates(subset = ['pickup_city_id'])
    return df

dp.create_streaming_table('uber.gold.dim_pickup')
dp.create_auto_cdc_flow(
    target = 'uber.gold.dim_pickup',
    source = 'dim_pickup_view',
    keys  = ['pickup_city_id'],
    sequence_by = 'pickup_city_id',
    stored_as_scd_type = 1,
)



# dim location
@dp.view
def dim_location_view():
    df = spark.readStream.table('uber.bronze.map_cities')
    df = df.select('city_id', 'city', 'state', 'region', 'updated_at')
    return df

dp.create_streaming_table('uber.gold.dim_location')
dp.create_auto_cdc_flow(
    target = 'uber.gold.dim_location',
    source = 'dim_location_view',
    keys  = ['city_id'],
    sequence_by = 'updated_at',
    stored_as_scd_type = 2,
)



# fact rides (grain: one row per ride_id)
@dp.view
def fact_rides_view():
    df = spark.readStream.table('uber.silver.silver_obt')
    df = df.select(
    # keys
    'ride_id',
    'passenger_id',
    'driver_id',
    'vehicle_id',
    'payment_method_id',
    'ride_status_id',
    'cancellation_reason_id',
    'pickup_city_id',
    'dropoff_city_id',
    'pickup_location_id',
    'dropoff_location_id',
    'vehicle_type_id',
    'vehicle_make_id',
    # time
    'booking_timestamp',
    # measures
    'distance_miles',
    'duration_minutes',
    'base_fare',
    'distance_fare',
    'time_fare',
    'surge_multiplier',
    'subtotal',
    'tip_amount',
    'total_fare',
    'rating'
)
    return df

dp.create_streaming_table('uber.gold.fact_rides')
dp.create_auto_cdc_flow(
    target = 'uber.gold.fact_rides',
    source = 'fact_rides_view',
    keys  = ['ride_id'],
    sequence_by = 'booking_timestamp',
    stored_as_scd_type = 1,
)





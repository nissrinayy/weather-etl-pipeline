from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from airflow.utils.dates import days_ago
import json

# Latitude dan Longitude untuk London
LATITUDE = '51.5074'
LONGITUDE = '-0.1278'

# Default arguments untuk DAG
default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1)
}

# Definisi DAG
with DAG(
    dag_id='weather_etl_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:
    
    @task()
    def extract_weather_data():
        """Extract weather data dari Open-Meteo API"""
        
        # Gunakan HttpHook untuk connect ke API
        http_hook = HttpHook(http_conn_id='open_meteo_api', method='GET')
        
        # Build endpoint dengan parameter
        endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'
        
        # Buat request
        response = http_hook.run(endpoint)
        
        if response.status_code == 200:
            data = response.json()
            return data
        else:
            raise Exception(f'Failed to fetch weather data: {response.status_code}')
    
    @task()
    def transform_weather_data(weather_data):
        """Transform data menjadi format yang sesuai untuk database"""
        
        current_weather = weather_data['current_weather']
        
        transformed_data = {
            'latitude': LATITUDE,
            'longitude': LONGITUDE,
            'temperature': current_weather['temperature'],
            'windspeed': current_weather['windspeed'],
            'winddirection': current_weather['winddirection'],
            'weathercode': current_weather['weathercode']
        }
        
        return transformed_data
    
    @task()
    def load_weather_data(transformed_data):
        """Load data ke PostgreSQL database"""
        
        # Connect ke PostgreSQL
        postgres_hook = PostgresHook(postgres_conn_id='postgres_localhost')
        conn = postgres_hook.get_conn()
        cursor = conn.cursor()
        
        # Buat table jika belum ada
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather_data (
                id SERIAL PRIMARY KEY,
                latitude FLOAT,
                longitude FLOAT,
                temperature FLOAT,
                windspeed FLOAT,
                winddirection FLOAT,
                weathercode INT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        # Insert data
        cursor.execute("""
            INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            transformed_data['latitude'],
            transformed_data['longitude'],
            transformed_data['temperature'],
            transformed_data['windspeed'],
            transformed_data['winddirection'],
            transformed_data['weathercode']
        ))
        
        conn.commit()
        cursor.close()
        conn.close()
        
        print("Data successfully loaded to PostgreSQL!")
    
    # Define task dependencies
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)

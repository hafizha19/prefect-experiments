from prefect import flow, task
import pandas as pd
from pathlib import Path
from datetime import datetime


@task(name="get_vehicle_detail_distance")
def generate_data(num_rows: int = 10):
    """Generate sample vehicle data"""
    data = []
    for _ in range(num_rows):
        row = {
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'collector_id': "673198788faf14c3fd164db4",
            'vehicle_id': "673d4ff77a0d1e3a9dde74f1",
            'fuel_type': 'gasoline',
            'emission_factor': 2310,  # g CO2/liter (gasoline standard)
            'fuel_efficiency': 12,  # km/liter
            'distance': 16.710  # km
        }
        data.append(row)

    return pd.DataFrame(data)


@task(name="calculate_emission_total")
def process_data(df: pd.DataFrame):
    # Step 1: Calculate fuel consumed (liters)
    df['fuel_consumed_liter'] = df['distance'] / df['fuel_efficiency']

    # Step 2: Calculate CO2 emissions (grams)
    # fuel_consumed (L) × emission_factor (g/L) = total CO2 (g)
    df['emission_total_gram'] = df['fuel_consumed_liter'] * df['emission_factor']

    # Optional: Convert to kg
    df['emission_total_kg'] = df['emission_total_gram'] / 1000

    return df


@task(name="save_to_parquet")
def save_to_parquet(df: pd.DataFrame, output_dir: str = "./output"):
    try:
        Path(output_dir).mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filepath = Path(output_dir) / f"data_{timestamp}.parquet"

        df.to_parquet(filepath, index=False, compression='snappy')

        print(f"✓ Saved {len(df)} rows to {filepath}")
        print(f"  Total CO2: {df['emission_total_kg'].sum():.3f} kg")

        return filepath
    except Exception as e:
        print(f"✗ Error saving parquet: {e}")
        raise


@flow(name="emission_calculation_flow")
def main(num_rows: int = 10, output_dir: str = "./output"):
    print(f"Starting workflow: {num_rows} rows → {output_dir}")

    df = generate_data(num_rows)
    print(f"Generated {len(df)} rows")

    df_processed = process_data(df)
    print(f"Processed data:")
    print(f"  Fuel consumed: {df_processed['fuel_consumed_liter'].sum():.3f} L")
    print(f"  Total CO2: {df_processed['emission_total_kg'].sum():.3f} kg")

    filepath = save_to_parquet(df_processed, output_dir)
    return filepath

if __name__ == "__main__":
    print("Running....")
    main()

    # local purpose
    # main.deploy(
    #     name="daily-parquet",
    #     cron="27 06 * * *",  # 6:14 AM daily (UTC)
    #
    #     parameters={"num_rows": 1, "output_dir": "./output"},
    # )
#!/usr/bin/env python3
"""
Route MapReduce results to 4 CSV files based on fixed thresholds.
avg_fare_per_km > 17.0 -> costly.csv, else -> cheap.csv
avg_speed_kmph > 45.0  -> lowtraffic.csv, else -> hightraffic.csv
"""

import os

OUTPUT_DIR = "/home/abhijna/big-data-rides-pipeline/output"
SPEED_FILE = "/tmp/avg_speed_raw.txt"
FARE_FILE = "/tmp/avg_fare_raw.txt"

FARE_THRESHOLD = 17.0
SPEED_THRESHOLD = 45.0

def read_mr_output(filepath):
    """Read MapReduce CSV output: city,value per line (first line is header)"""
    data = {}
    with open(filepath, 'r') as f:
        for i, line in enumerate(f):
            line = line.strip()
            if not line:
                continue
            # Skip header line
            if i == 0 and line.startswith('city'):
                continue
            parts = line.split(',')
            if len(parts) >= 2:
                city = parts[0].strip()
                try:
                    value = float(parts[1].strip())
                    data[city] = value
                except ValueError:
                    pass
    return data

def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    speed_data = read_mr_output(SPEED_FILE)
    fare_data = read_mr_output(FARE_FILE)

    print(f"Speed data: {speed_data}")
    print(f"Fare data: {fare_data}")

    # Route fare data
    costly_rows = []
    cheap_rows = []
    for city, avg_fare in sorted(fare_data.items()):
        row = f"{city},{avg_fare:.6f}"
        if avg_fare > FARE_THRESHOLD:
            costly_rows.append(row)
        else:
            cheap_rows.append(row)

    # Route speed data
    lowtraffic_rows = []
    hightraffic_rows = []
    for city, avg_speed in sorted(speed_data.items()):
        row = f"{city},{avg_speed:.6f}"
        if avg_speed > SPEED_THRESHOLD:
            lowtraffic_rows.append(row)
        else:
            hightraffic_rows.append(row)

    # Write output files with headers
    with open(f"{OUTPUT_DIR}/costly.csv", 'w') as f:
        f.write("city,avg_fare_per_km\n")
        f.write("\n".join(costly_rows))
        if costly_rows:
            f.write("\n")

    with open(f"{OUTPUT_DIR}/cheap.csv", 'w') as f:
        f.write("city,avg_fare_per_km\n")
        f.write("\n".join(cheap_rows))
        if cheap_rows:
            f.write("\n")

    with open(f"{OUTPUT_DIR}/lowtraffic.csv", 'w') as f:
        f.write("city,avg_speed_kmph\n")
        f.write("\n".join(lowtraffic_rows))
        if lowtraffic_rows:
            f.write("\n")

    with open(f"{OUTPUT_DIR}/hightraffic.csv", 'w') as f:
        f.write("city,avg_speed_kmph\n")
        f.write("\n".join(hightraffic_rows))
        if hightraffic_rows:
            f.write("\n")

    print(f"\nRouting complete!")
    print(f"Costly ({len(costly_rows)} cities): {[r.split(',')[0] for r in costly_rows]}")
    print(f"Cheap ({len(cheap_rows)} cities): {[r.split(',')[0] for r in cheap_rows]}")
    print(f"Low traffic ({len(lowtraffic_rows)} cities): {[r.split(',')[0] for r in lowtraffic_rows]}")
    print(f"High traffic ({len(hightraffic_rows)} cities): {[r.split(',')[0] for r in hightraffic_rows]}")

if __name__ == "__main__":
    main()

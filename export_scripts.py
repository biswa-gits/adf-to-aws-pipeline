#!/usr/bin/env python3
"""
Export all converted scripts from Snowflake EXPORT_FILES table to local filesystem.
Run this on any machine with snowflake-connector-python installed.

Usage:
    pip install snowflake-connector-python
    python export_scripts.py --account tyc85103 --user SNOWADF
"""
import argparse
import os
import snowflake.connector

def main():
    parser = argparse.ArgumentParser(description='Export converted scripts from Snowflake')
    parser.add_argument('--account', default='tyc85103')
    parser.add_argument('--user', default='SNOWADF')
    parser.add_argument('--output-dir', default='./exported')
    parser.add_argument('--connection-name', default=None, help='Named connection from connections.toml')
    args = parser.parse_args()

    if args.connection_name:
        conn = snowflake.connector.connect(connection_name=args.connection_name)
    else:
        conn = snowflake.connector.connect(
            account=args.account,
            user=args.user,
            authenticator='externalbrowser',
            database='ADF_GLUE_CONVERSION',
            schema='PUBLIC',
        )

    cur = conn.cursor()
    cur.execute("SELECT FILE_PATH, FILE_CONTENT FROM ADF_GLUE_CONVERSION.PUBLIC.EXPORT_FILES")

    count = 0
    for path, content in cur:
        full_path = os.path.join(args.output_dir, path)
        os.makedirs(os.path.dirname(full_path), exist_ok=True)
        with open(full_path, 'w') as f:
            f.write(content)
        count += 1
        print(f"  {path}")

    print(f"\nExported {count} files to {args.output_dir}/")
    print("\nStructure:")
    print(f"  {args.output_dir}/glue_jobs/etl/     - 36 Glue ETL scripts")
    print(f"  {args.output_dir}/glue_jobs/pyspark/ - 4 Glue PySpark scripts")
    print(f"  {args.output_dir}/astronomer_dags/   - 19 Airflow DAGs")

    conn.close()

if __name__ == '__main__':
    main()

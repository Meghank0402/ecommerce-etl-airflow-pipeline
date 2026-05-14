"""Custom Airflow sensors."""

from plugins.sensors.csv_file_sensor import CSVFileSensor

__all__ = ["CSVFileSensor"]

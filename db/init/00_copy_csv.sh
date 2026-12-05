#!/bin/bash
# LOAD DATA INFILE may only read from secure_file_priv (/var/lib/mysql-files),
# so copy the read-only mounted CSV there before 01_olympic_dataset.sql runs.
cp /csv/athlete_event_results.csv /var/lib/mysql-files/

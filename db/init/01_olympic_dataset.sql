-- Runs once, on the first start of the mysql container (empty data volume).
CREATE DATABASE IF NOT EXISTS olympic_dataset;

CREATE TABLE IF NOT EXISTS olympic_dataset.athlete_event_results (
    edition      VARCHAR(64),
    edition_id   INT,
    country_noc  VARCHAR(16),
    sport        VARCHAR(64),
    event        VARCHAR(255),
    result_id    INT,
    athlete      VARCHAR(255),
    athlete_id   INT,
    pos          VARCHAR(32),
    medal        VARCHAR(16),
    isTeamSport  VARCHAR(8),
    INDEX idx_medal (medal)
) DEFAULT CHARSET = utf8mb4;

LOAD DATA INFILE '/var/lib/mysql-files/athlete_event_results.csv'
INTO TABLE olympic_dataset.athlete_event_results
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY ''
LINES TERMINATED BY '\n'
IGNORE 1 LINES
(edition, @edition_id, country_noc, sport, event, @result_id, athlete, @athlete_id, pos, medal, isTeamSport)
SET edition_id = NULLIF(@edition_id, ''),
    result_id  = NULLIF(@result_id, ''),
    athlete_id = NULLIF(@athlete_id, '');
